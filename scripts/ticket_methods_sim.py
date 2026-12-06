"""券種 × 買い方（単点・ボックス・流し・フォーメーション）を網羅的にシミュレーションする（Issue #515）。

データは #512 のキャッシュ（本番モデル 20260927 の予測・単複オッズ・組み合わせオッズ・払戻）。
確率は本番の校正（比例配分）の複勝率から IPF で1着確率を逆算し、Harville で各券種の的中確率を出す。
列（軸・相手・ボックスの馬）はモデルの複勝率の順位で決める。

期間: search 2026-05-02〜07-30（参考） / holdout 2026-07-31〜11-30（採否はこちら）

usage:
  .venv/bin/python scripts/ticket_methods_sim.py build <out> [<workers>]   # レース × 買い方ごとの集計行
  .venv/bin/python scripts/ticket_methods_sim.py grid <out>                # 絞り込み × 資金配分の全組み合わせ
  .venv/bin/python scripts/ticket_methods_sim.py compare <out>             # 上位案を本番戦略と対応比較
キャッシュの場所は環境変数 SRC（既定 ~/.cache/keiba_prediction/issue512）。
"""

import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.backtest.combo_probability import invert_win_probabilities  # noqa: E402
from src.backtest.ticket_builder import (  # noqa: E402
    box,
    formation,
    hit_mask,
    lookup_prob,
    nagashi,
    prob_tables,
)

SPLIT = "2026-07-31"
SRC = Path(os.environ.get("SRC", str(Path.home() / ".cache/keiba_prediction/issue512")))
BUDGET = 2000.0
MP_FLOOR = 0.1  # 単点（期待値順）の候補馬の確率の下限（頭数補正つき）
EV_TOP = 6      # 単点（期待値順）の候補馬はモデル上位6頭まで


def methods() -> list[tuple[str, str, object]]:
    """(券種, 買い方の名前, 列の決め方)。列の決め方は rank（1始まり）のリストを返す関数か、単点の閾値"""
    m: list[tuple[str, str, object]] = []
    for er in (1.0, 1.2, 1.5, 2.0):
        for bt in ("win", "place", "wide", "umaren", "sanrenpuku"):
            m.append((bt, f"ev{er}", er))
    m += [("win", "top1", ("single", 1)), ("place", "top1", ("single", 1)), ("place", "top2", ("single", 2))]
    for bt in ("wide", "umaren"):
        for n in (2, 3, 4, 5):
            m.append((bt, f"box{n}", ("box", n)))
        for k in (2, 3, 4, 5, 6):
            m.append((bt, f"nagashi1x{k}", ("nagashi", 1, k)))
        for a, b in ((2, 4), (2, 5), (2, 6), (3, 5)):
            m.append((bt, f"form{a}x{b}", ("form", (a, b))))
    for n in (3, 4, 5, 6):
        m.append(("sanrenpuku", f"box{n}", ("box", n)))
    for k in (3, 4, 5, 6, 7):
        m.append(("sanrenpuku", f"nagashi1x{k}", ("nagashi", 1, k)))
    for k in (2, 3, 4, 5, 6):
        m.append(("sanrenpuku", f"nagashi2x{k}", ("nagashi", 2, k)))
    for a, b, c in ((1, 3, 5), (1, 3, 6), (1, 4, 7), (2, 4, 6), (2, 4, 8), (2, 5, 8), (1, 2, 6), (3, 3, 6)):
        m.append(("sanrenpuku", f"form{a}x{b}x{c}", ("form", (a, b, c))))
    return m


def build_tickets(spec, bt: str, order: list[int]) -> list[tuple[int, ...]]:
    """order: モデル順の馬番"""
    kind = spec[0]
    if kind == "single":
        return [(h,) for h in order[:spec[1]]]
    if kind == "box":
        return box(order[:spec[1]], bt) if len(order) >= spec[1] else []
    if kind == "nagashi":
        n_axis, k = spec[1], spec[2]
        if len(order) < n_axis + k:
            return []
        return nagashi(order[:n_axis], order[n_axis:n_axis + k], bt)
    if kind == "form":
        cols = [order[:c] for c in spec[1]]
        return formation(cols, bt)
    raise ValueError(spec)


def _odds_maps(odds: pd.DataFrame, combo: pd.DataFrame, payouts: pd.DataFrame):
    om = {}
    for r in odds.itertuples():
        om[(r.race_id, "win", (int(r.horse_number),))] = float(r.win_odds)
        om[(r.race_id, "place", (int(r.horse_number),))] = float(r.place_odds)
    hcols = ["horse_number_1", "horse_number_2", "horse_number_3"]
    c = combo[combo["bet_type"].isin(["wide", "umaren", "sanrenpuku"])]
    for rid, bt, h1, h2, h3, v in zip(c["race_id"], c["bet_type"], c[hcols[0]], c[hcols[1]], c[hcols[2]],
                                      c["odds_value"]):
        hs = (h1, h2) if bt != "sanrenpuku" else (h1, h2, h3)
        om[(rid, bt, tuple(sorted(int(h) for h in hs)))] = float(v)
    pm = {}
    for rid, bt, h1, h2, h3, amt in zip(payouts["race_id"], payouts["bet_type"], payouts[hcols[0]],
                                        payouts[hcols[1]], payouts[hcols[2]], payouts["payout_amount"]):
        k = {"win": 1, "place": 1, "wide": 2, "umaren": 2, "sanrenpuku": 3}.get(bt)
        if k is None:
            continue
        hs = tuple(sorted(int(h) for h in (h1, h2, h3)[:k]))
        pm[(rid, bt, hs)] = float(amt)
    return om, pm


def race_rows(g: pd.DataFrame, om: dict, pm: dict, mlist) -> list[dict]:
    g = g[g["finish_position"].fillna(0) > 0]
    n = len(g)
    if n < 5:
        return []
    rid = g["race_id"].iloc[0]
    period = "holdout" if pd.Timestamp(g["race_date"].iloc[0]) >= pd.Timestamp(SPLIT) else "search"
    g = g.sort_values("p_prop", ascending=False)
    hn = g["horse_number"].astype(int).tolist()
    p = g["p_prop"].to_numpy(dtype=float)
    q = invert_win_probabilities(np.clip(p * 3.0 / p.sum(), None, 0.99))
    tb = prob_tables(q)
    pos = {h: i for i, h in enumerate(hn)}
    cand = [h for h, pp in zip(hn, p) if pp * n / 18 >= MP_FLOOR][:EV_TOP]
    base = {"race_id": rid, "period": period, "n": n, "p1": p[0], "q1": q[0], "gap": q[0] - q[1]}
    rows = []
    for bt, name, spec in mlist:
        if isinstance(spec, float):
            pool = box(cand, bt) if len(cand) >= {"win": 1, "place": 1, "wide": 2, "umaren": 2,
                                                    "sanrenpuku": 3}[bt] else []
            tickets = [t for t in pool
                       if lookup_prob(tb, t, bt, pos) * om.get((rid, bt, t), 0.0) > spec]
        else:
            tickets = build_tickets(spec, bt, hn)
        if not tickets:
            continue
        o = np.array([om.get((rid, bt, t), np.nan) for t in tickets])
        if np.isnan(o).any() or (o <= 0).any():
            continue  # オッズの欠けた買い目があるレースは、その買い方では評価しない
        pr = np.array([lookup_prob(tb, t, bt, pos) for t in tickets])
        pay = np.array([pm.get((rid, bt, t), 0.0) for t in tickets]) / 100.0
        k = len(tickets)
        w = (1 / o) / (1 / o).sum()
        rows.append({**base, "bet_type": bt, "method": name, "k": k,
                     "ret_eq": pay.sum() / k, "ret_inv": float((w * pay).sum()),
                     "ev_eq": float((pr * o).mean()), "ev_inv": float((w * pr * o).sum()),
                     "p_union": float(tb["p123"][hit_mask(tickets, bt, hn)].sum()),
                     "hit": int((pay > 0).any())})
    return rows


def _work(args):
    races, om, pm = args
    ml = methods()
    out = []
    for g in races:
        out += race_rows(g, om, pm, ml)
    return out


def run_build(out: Path, workers: int = 6) -> None:
    from concurrent.futures import ProcessPoolExecutor

    pred = pd.read_parquet(SRC / "preds.parquet")
    pred["race_id"] = pred["race_id"].astype(str)
    odds = pd.read_parquet(SRC / "place_odds.parquet")
    odds["race_id"] = odds["race_id"].astype(str)
    combo = pd.read_parquet(SRC / "combo_odds.parquet")
    combo["race_id"] = combo["race_id"].astype(str)
    payouts = pd.read_parquet(SRC / "payouts.parquet")
    payouts["race_id"] = payouts["race_id"].astype(str)
    pred = pred[pred["race_id"].isin(set(payouts["race_id"]))]
    groups = [g for _, g in pred.groupby("race_id", sort=False)]
    chunks = [groups[i::workers] for i in range(workers)]
    rows = []
    with ProcessPoolExecutor(max_workers=workers) as ex:
        for part in ex.map(_work, [(c, *_sub_maps(c, odds, combo, payouts)) for c in chunks]):
            rows += part
    df = pd.DataFrame(rows)
    out.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out / "race_methods.parquet", index=False)
    print("rows", len(df), "races", df["race_id"].nunique(), flush=True)


def _sub_maps(chunk, odds, combo, payouts):
    ids = {g["race_id"].iloc[0] for g in chunk}
    return _odds_maps(odds[odds["race_id"].isin(ids)], combo[combo["race_id"].isin(ids)],
                      payouts[payouts["race_id"].isin(ids)])


# ---------------------------------------------------------------------------
# 集計
# ---------------------------------------------------------------------------

FILTERS = {
    "all": lambda d, ev: np.ones(len(d), bool),
    "q1>=0.3": lambda d, ev: d["q1"].to_numpy() >= 0.3,
    "q1>=0.4": lambda d, ev: d["q1"].to_numpy() >= 0.4,
    "gap>=0.1": lambda d, ev: d["gap"].to_numpy() >= 0.1,
    "n<=12": lambda d, ev: d["n"].to_numpy() <= 12,
    "ev>=1.0": lambda d, ev: ev >= 1.0,
    "ev>=1.2": lambda d, ev: ev >= 1.2,
    "ev>=1.5": lambda d, ev: ev >= 1.5,
    "q1>=0.3&ev>=1.2": lambda d, ev: (d["q1"].to_numpy() >= 0.3) & (ev >= 1.2),
}


def metrics(stake: np.ndarray, ret: np.ndarray, tickets: np.ndarray) -> dict:
    """stake / ret はレースごと（日付順）。stake=0 のレースは買っていない"""
    m = stake > 0
    s, r = stake[m], ret[m]
    if s.sum() == 0:
        return {"races": 0}
    pnl = np.cumsum(r - s)
    peak = np.maximum.accumulate(np.concatenate([[0.0], pnl]))[1:]
    dd = float((peak - pnl).max())
    rr = r / s - 1
    return {"races": int(m.sum()), "bets": int(tickets[m].sum()), "roi": float(r.sum() / s.sum() * 100),
            "hit_rate": float((r > 0).mean() * 100), "max_dd_yen": dd,
            "sharpe": float(rr.mean() / rr.std() * np.sqrt(len(rr))) if rr.std() > 0 else np.nan}


def run_grid(out: Path) -> None:
    d = pd.read_parquet(out / "race_methods.parquet")
    order = d[["race_id"]].drop_duplicates()
    rows = []
    for (bt, name, period), g in d.groupby(["bet_type", "method", "period"], sort=False):
        g = g.sort_values("race_id")
        for alloc in ("eq", "inv"):
            ev = g[f"ev_{alloc}"].to_numpy()
            ret = g[f"ret_{alloc}"].to_numpy() * BUDGET
            for fname, f in FILTERS.items():
                m = f(g, ev)
                stake = np.where(m, BUDGET, 0.0)
                rows.append({"bet_type": bt, "method": name, "alloc": alloc, "filter": fname, "period": period,
                             **metrics(stake, np.where(m, ret, 0.0), g["k"].to_numpy()),
                             "p_union": float(g.loc[m, "p_union"].mean()) if m.any() else np.nan})
    r = pd.DataFrame(rows)
    r.to_csv(out / "grid.csv", index=False)
    print("configs", len(r) // 2, len(order), flush=True)


def _prod_race_returns() -> pd.DataFrame:
    """本番戦略（#512 の bets.parquet・本番校正・独立積・本番パラメータ）のレースごとの賭け金と払戻"""
    b = pd.read_parquet(SRC / "bets.parquet")
    b = b[(b["calib"] == "prop") & (b["strategy"] == "prod")]
    out = {}
    for method in ("indep", "harville"):
        x = b[b["method"] == method]
        out[method] = x.groupby("race_id").agg(stake=("bet_amount", "sum"), ret=("return_amount", "sum"),
                                               tickets=("bet_amount", "size"))
    return out


def run_compare(out: Path, top: int = 25, min_bets: int = 300, min_races: int = 100) -> None:
    """探索期間で賭け数・レース数の下限を満たす上位案を、ホールドアウトで本番戦略と対応比較する"""
    g = pd.read_csv(out / "grid.csv")
    s = g[(g["period"] == "search") & (g["bets"] >= min_bets) & (g["races"] >= min_races)]
    s = s.sort_values("roi", ascending=False).head(top)
    keys = ["bet_type", "method", "alloc", "filter"]
    h = g[g["period"] == "holdout"].set_index(keys)
    d = pd.read_parquet(out / "race_methods.parquet")
    d = d[d["period"] == "holdout"]
    races = pd.Index(sorted(d["race_id"].unique()))
    prod = _prod_race_returns()
    rng = np.random.default_rng(0)
    idx = rng.integers(0, len(races), size=(2000, len(races)))
    base = {}
    for method, pr in prod.items():
        p = pr.reindex(races).fillna(0)
        base[method] = (p["stake"].to_numpy(), p["ret"].to_numpy())
    rows = []
    for _, r in s.iterrows():
        x = d[(d["bet_type"] == r["bet_type"]) & (d["method"] == r["method"])].set_index("race_id").reindex(races)
        ev = x[f"ev_{r['alloc']}"].fillna(-1).to_numpy()
        m = FILTERS[r["filter"]](x.fillna({"q1": -1, "gap": -1, "n": 99}), ev) & x["k"].notna().to_numpy()
        stake = np.where(m, BUDGET, 0.0)
        ret = np.where(m, x[f"ret_{r['alloc']}"].fillna(0).to_numpy() * BUDGET, 0.0)
        hk = tuple(r[k] for k in keys)
        hr = h.loc[hk] if hk in h.index else None
        row = {**{k: r[k] for k in keys}, "search_roi": r["roi"], "search_bets": r["bets"],
               "search_races": r["races"],
               "hold_roi": None if hr is None else hr["roi"], "hold_bets": None if hr is None else hr["bets"],
               "hold_races": None if hr is None else hr["races"], "hold_dd": None if hr is None else hr["max_dd_yen"],
               "hold_sharpe": None if hr is None else hr["sharpe"]}
        for method, (bs, br) in base.items():
            with np.errstate(invalid="ignore", divide="ignore"):
                dist = (ret[idx].sum(1) / stake[idx].sum(1) - br[idx].sum(1) / bs[idx].sum(1)) * 100
            dist = dist[np.isfinite(dist)]
            row[f"diff_vs_{method}"] = (ret.sum() / stake.sum() - br.sum() / bs.sum()) * 100
            row[f"lo_vs_{method}"], row[f"hi_vs_{method}"] = np.percentile(dist, [2.5, 97.5])
        rows.append(row)
    c = pd.DataFrame(rows)
    c.to_csv(out / "compare.csv", index=False)
    for method, (bs, br) in base.items():
        print(f"本番（{method}） holdout: roi={br.sum() / bs.sum() * 100:.1f} races={(bs > 0).sum()} "
              f"stake={bs.sum():.0f}", flush=True)
    print(c.round(1).to_string(), flush=True)


def main() -> None:
    cmd, out = sys.argv[1], Path(sys.argv[2])
    if cmd == "build":
        run_build(out, int(sys.argv[3]) if len(sys.argv) > 3 else 6)
    elif cmd == "grid":
        run_grid(out)
    elif cmd == "compare":
        run_compare(out)
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
