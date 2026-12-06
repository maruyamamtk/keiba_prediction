"""人気と過小評価の分類（A〜F）で買い目を組む（Issue #516 フォーメーション / #517 単点・ボックス・流し）。

分類は `src.backtest.strategy.compute_roles`（#514 の主の定義: 複勝オッズ由来の市場複勝率との logit 差 ≥ 0.25 ×
人気帯 1〜3 / 4〜6 / 7〜）。列や軸に入れる馬は、その分類の馬のうちモデルの複勝率の上位 CAP 頭まで。
列に必要な分類の馬がいないレースは見送る。精算・確率・オッズは #515（`ticket_methods_sim.py`）と同じ。

比較相手:
  - 同じ買い方でモデル順位で選ぶ方式（#515 の race_methods.parquet）
  - 今の本番戦略（#512 の買い目・独立積・本番パラメータ）

usage:
  .venv/bin/python scripts/role_tickets_sim.py build <out> [<workers>]
  .venv/bin/python scripts/role_tickets_sim.py grid <out>
  .venv/bin/python scripts/role_tickets_sim.py compare <out> <issue515_out>
"""

import os
import sys
from itertools import combinations
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import ticket_methods_sim as T  # noqa: E402
from src.backtest.combo_probability import invert_win_probabilities  # noqa: E402
from src.backtest.strategy import compute_roles  # noqa: E402
from src.backtest.ticket_builder import (  # noqa: E402
    box,
    formation,
    hit_mask,
    lookup_prob,
    nagashi,
    prob_tables,
)

SRC = Path(os.environ.get("SRC", str(Path.home() / ".cache/keiba_prediction/issue512")))
CAP = 3          # 1つの列（軸・相手）に入れる馬の上限（モデル順位の上位から）
UV_THRESHOLD = 0.25
UV = "ACE"


def methods() -> list[tuple[str, str, str, tuple]]:
    """(issue, 券種, 名前, 仕様)。仕様は ("form", [列の分類…]) / ("single", 分類) / ("pair", 分類1, 分類2)
    / ("box", 分類, n) / ("nagashi", 軸の分類, 相手の分類) / ("racefilt", 条件, 元の買い方)"""
    m = []
    # --- #516 フォーメーション（人手で設計） ---
    two = [("A", "AB"), ("A", "E"), ("A", "CE"), ("AB", "E"), ("AC", "ABCE"), ("A", "ABCD"), ("B", "E"),
           ("A", "C"), ("AB", "CE"), ("A", "AC"), ("AC", "E"), ("ACE", "ACE")]
    for bt in ("wide", "umaren"):
        for c in two:
            m.append(("516", bt, "form_" + "x".join(c), ("form", list(c))))
    three = [("A", "AB", "EF"), ("A", "ABC", "CE"), ("AB", "AB", "E"), ("A", "BC", "CDE"), ("A", "ABCD", "E"),
             ("AC", "ABC", "ABCDEF"), ("A", "AB", "ABCD"), ("A", "ACE", "ACE"), ("AB", "ABCD", "CE"),
             ("A", "B", "E")]
    for c in three:
        m.append(("516", "sanrenpuku", "form_" + "x".join(c), ("form", list(c))))
    # --- #516 フォーメーション（機械的に並べたもの: 2列 = 分類の集合の組） ---
    sets = ["A", "B", "AB", "C", "E", "CE", "ACE"]
    for bt in ("wide", "umaren"):
        for a in sets:
            for b in sets:
                name = f"mform_{a}x{b}"
                if a <= b and ("form", [a, b]) not in [s for *_, s in m]:
                    m.append(("516", bt, name, ("form", [a, b])))
    # --- #517 単点（1頭） ---
    for bt in ("win", "place"):
        for r in ("A", "AE", "CE", "ACE", "E", "B", "C"):
            m.append(("517", bt, f"single_{r}", ("single", r)))
            m.append(("517", bt, f"single_{r}_ev1.0", ("single_ev", r, 1.0)))
    # --- #517 単点（組み合わせ）: 組を作る馬の分類で絞った期待値単点 ---
    for bt in ("wide", "umaren"):
        for a, b in (("A", "E"), ("A", "B"), ("A", "C"), ("A", "A"), ("ACE", "ACE"), ("A", "CE")):
            for er in (1.0, 1.2):
                m.append(("517", bt, f"pair_{a}-{b}_ev{er}", ("pair_ev", a, b, er)))
    # --- #517 ボックス ---
    for bt, ns in (("wide", (2, 3)), ("umaren", (2, 3)), ("sanrenpuku", (3, 4))):
        for r in ("AC", "ACE", "AB"):
            for n in ns:
                m.append(("517", bt, f"box_{r}{n}", ("box", r, n)))
    # --- #517 流し ---
    for bt in ("wide", "umaren", "sanrenpuku"):
        for ax, pt in (("A", "BC"), ("B", "E"), ("A", "E"), ("A", "CE"), ("A", "ABCD"), ("B", "CE")):
            m.append(("517", bt, f"nagashi_{ax}-{pt}", ("nagashi", ax, pt)))
    return m


def _pick(order: list[int], roles: dict[int, str], rs: str, cap: int = CAP) -> list[int]:
    return [h for h in order if roles[h] in rs][:cap]


def build(spec, bt: str, order: list[int], roles: dict[int, str], ev_ok) -> list[tuple[int, ...]]:
    kind = spec[0]
    if kind == "form":
        cols = [_pick(order, roles, c) for c in spec[1]]
        if any(len(c) == 0 for c in cols):
            return []
        return formation(cols, bt)
    if kind == "single":
        return [(h,) for h in _pick(order, roles, spec[1], cap=99)]
    if kind == "single_ev":
        return [t for t in ((h,) for h in _pick(order, roles, spec[1], cap=99)) if ev_ok(t, spec[2])]
    if kind == "pair_ev":
        a, b, er = spec[1], spec[2], spec[3]
        ha, hb = _pick(order, roles, a, cap=99), _pick(order, roles, b, cap=99)
        pairs = {tuple(sorted((x, y))) for x in ha for y in hb if x != y}
        return sorted(t for t in pairs if ev_ok(t, er))
    if kind == "box":
        hs = _pick(order, roles, spec[1], cap=spec[2])
        return box(hs, bt) if len(hs) >= spec[2] else []
    if kind == "nagashi":
        ax = _pick(order, roles, spec[1], cap=1)
        pt = _pick(order, roles, spec[2], cap=6 if bt == "sanrenpuku" else 4)
        if not ax or len(pt) < (2 if bt == "sanrenpuku" else 1):
            return []
        return nagashi(ax, pt, bt)
    raise ValueError(spec)


def race_rows(g: pd.DataFrame, om: dict, pm: dict, mlist) -> list[dict]:
    g = g[(g["finish_position"].fillna(0) > 0)]
    n = len(g)
    if n < 5 or g["place_odds"].isna().any() or (g["place_odds"] <= 0).any():
        return []
    rid = g["race_id"].iloc[0]
    period = "holdout" if pd.Timestamp(g["race_date"].iloc[0]) >= pd.Timestamp(T.SPLIT) else "search"
    g = g.sort_values("p_prop", ascending=False)
    hn = g["horse_number"].astype(int).tolist()
    p = g["p_prop"].to_numpy(dtype=float)
    rd = g.rename(columns={"place_odds": "odds"}).assign(win_place_prob=p)
    r = compute_roles(rd, UV_THRESHOLD)
    ok = p * n / 18 >= T.MP_FLOOR  # 確率の下限 0.1（頭数補正）を満たさない馬は、どの列にも入れない
    roles = {h: (role if o else "-") for h, role, o in zip(r["horse_number"], r["role"], ok)}
    q = invert_win_probabilities(np.clip(p * 3.0 / p.sum(), None, 0.99))
    tb = prob_tables(q)
    pos = {h: i for i, h in enumerate(hn)}
    present = {v for v in roles.values()}
    base = {"race_id": rid, "period": period, "n": n, "p1": p[0], "q1": q[0], "gap": q[0] - q[1],
            "has_A": "A" in present, "only_B_pop_E": ("A" not in present) and ("E" in present)}

    rows = []
    for issue, bt, name, spec in mlist:
        def ev_ok(t, er, bt=bt):
            return lookup_prob(tb, t, bt, pos) * om.get((rid, bt, t), 0.0) > er

        tickets = build(spec, bt, hn, roles, ev_ok)
        if not tickets:
            continue
        o = np.array([om.get((rid, bt, t), np.nan) for t in tickets])
        if np.isnan(o).any() or (o <= 0).any():
            continue
        pr = np.array([lookup_prob(tb, t, bt, pos) for t in tickets])
        pay = np.array([pm.get((rid, bt, t), 0.0) for t in tickets]) / 100.0
        k = len(tickets)
        w = (1 / o) / (1 / o).sum()
        rows.append({**base, "issue": issue, "bet_type": bt, "method": name, "k": k,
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


def run_build(out: Path, workers: int) -> None:
    from concurrent.futures import ProcessPoolExecutor

    pred = pd.read_parquet(SRC / "preds.parquet")
    pred["race_id"] = pred["race_id"].astype(str)
    odds = pd.read_parquet(SRC / "place_odds.parquet")
    odds["race_id"] = odds["race_id"].astype(str)
    combo = pd.read_parquet(SRC / "combo_odds.parquet")
    combo["race_id"] = combo["race_id"].astype(str)
    payouts = pd.read_parquet(SRC / "payouts.parquet")
    payouts["race_id"] = payouts["race_id"].astype(str)
    pred = pred[pred["race_id"].isin(set(payouts["race_id"]))].merge(
        odds[["race_id", "horse_number", "place_odds", "win_odds"]], on=["race_id", "horse_number"], how="left")
    groups = [g for _, g in pred.groupby("race_id", sort=False)]
    chunks = [groups[i::workers] for i in range(workers)]
    rows = []
    with ProcessPoolExecutor(max_workers=workers) as ex:
        for part in ex.map(_work, [(c, *T._sub_maps(c, odds, combo, payouts)) for c in chunks]):
            rows += part
    df = pd.DataFrame(rows)
    out.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out / "race_methods.parquet", index=False)
    print("rows", len(df), "methods", df[["bet_type", "method"]].drop_duplicates().shape[0], flush=True)


FILTERS = {k: T.FILTERS[k] for k in ("all", "ev>=1.0", "ev>=1.2", "q1>=0.3")}
FILTERS["has_A"] = lambda d, ev: d["has_A"].to_numpy(dtype=bool)
FILTERS["onlyB_E"] = lambda d, ev: d["only_B_pop_E"].to_numpy(dtype=bool)


def run_grid(out: Path) -> None:
    d = pd.read_parquet(out / "race_methods.parquet")
    total = {"search": 778, "holdout": 937}  # 払戻データのある評価対象のレース数（見送り率の分母）
    rows = []
    for (issue, bt, name, period), g in d.groupby(["issue", "bet_type", "method", "period"], sort=False):
        g = g.sort_values("race_id")
        for alloc in ("eq", "inv"):
            ev = g[f"ev_{alloc}"].to_numpy()
            ret = g[f"ret_{alloc}"].to_numpy() * T.BUDGET
            for fname, f in FILTERS.items():
                m = f(g, ev)
                stake = np.where(m, T.BUDGET, 0.0)
                met = T.metrics(stake, np.where(m, ret, 0.0), g["k"].to_numpy())
                rows.append({"issue": issue, "bet_type": bt, "method": name, "alloc": alloc, "filter": fname,
                             "period": period, **met,
                             "skip_rate": 1 - met.get("races", 0) / total[period]})
    r = pd.DataFrame(rows)
    r.to_csv(out / "grid.csv", index=False)
    print("configs", len(r) // 2, flush=True)


RANK_EQUIV = {  # #517 の買い方に対応する、モデル順位で選ぶ #515 の買い方
    ("box", 2): "box2", ("box", 3): "box3", ("box", 4): "box4", ("nagashi", "wide"): "nagashi1x4",
    ("nagashi", "umaren"): "nagashi1x4", ("nagashi", "sanrenpuku"): "nagashi1x6",
}


def run_compare(out: Path, out515: Path, min_bets: int = 300, min_races: int = 100, top: int = 30) -> None:
    g = pd.read_csv(out / "grid.csv")
    keys = ["issue", "bet_type", "method", "alloc", "filter"]
    p = g.pivot_table(index=keys, columns="period", values=["roi", "bets", "races", "skip_rate", "max_dd_yen",
                                                           "sharpe", "hit_rate"])
    p.columns = [f"{a}_{b}" for a, b in p.columns]
    p = p.reset_index()
    p.to_csv(out / "by_config.csv", index=False)
    elig = p[(p["bets_search"] >= min_bets) & (p["races_search"] >= min_races)]
    sel = elig.sort_values("roi_search", ascending=False).groupby("issue").head(top)
    d = pd.read_parquet(out / "race_methods.parquet")
    d = d[d["period"] == "holdout"]
    races = pd.Index(sorted(set(d["race_id"])))
    prod = T._prod_race_returns()["indep"].reindex(races).fillna(0)
    bs, br = prod["stake"].to_numpy(), prod["ret"].to_numpy()
    r515 = pd.read_parquet(out515 / "race_methods.parquet")
    r515 = r515[r515["period"] == "holdout"]
    rng = np.random.default_rng(0)
    idx = rng.integers(0, len(races), size=(2000, len(races)))

    def stake_ret(x, alloc, fname):
        x = x.set_index("race_id").reindex(races)
        ev = x[f"ev_{alloc}"].fillna(-1).to_numpy()
        filler = {"q1": -1, "gap": -1, "n": 99, "has_A": False, "only_B_pop_E": False}
        f = FILTERS.get(fname, T.FILTERS.get(fname))
        m = f(x.fillna({k: v for k, v in filler.items() if k in x}), ev) & x["k"].notna().to_numpy()
        return np.where(m, T.BUDGET, 0.0), np.where(m, x[f"ret_{alloc}"].fillna(0).to_numpy() * T.BUDGET, 0.0)

    def ci(s, r, s0, r0):
        with np.errstate(all="ignore"):
            dist = (r[idx].sum(1) / s[idx].sum(1) - r0[idx].sum(1) / s0[idx].sum(1)) * 100
        dist = dist[np.isfinite(dist)]
        return ((r.sum() / s.sum() - r0.sum() / s0.sum()) * 100, *np.percentile(dist, [2.5, 97.5]))

    rows = []
    for _, c in sel.iterrows():
        x = d[(d["bet_type"] == c["bet_type"]) & (d["method"] == c["method"])]
        s, r = stake_ret(x, c["alloc"], c["filter"])
        if s.sum() == 0:
            continue
        row = {**{k: c[k] for k in keys}, "roi_search": c["roi_search"], "bets_search": c["bets_search"],
               "roi_holdout": c["roi_holdout"], "bets_holdout": c["bets_holdout"],
               "races_holdout": c["races_holdout"], "skip_holdout": c["skip_rate_holdout"]}
        row["d_prod"], row["d_prod_lo"], row["d_prod_hi"] = ci(s, r, bs, br)
        spec_kind = c["method"].split("_")[0]
        eq = None
        if spec_kind == "box":
            eq = "box" + c["method"][-1]
        elif spec_kind == "nagashi":
            eq = RANK_EQUIV[("nagashi", c["bet_type"])]
        elif spec_kind in ("form", "mform"):
            eq = "form2x4" if c["bet_type"] != "sanrenpuku" else "form1x3x6"
        elif spec_kind in ("single", "pair"):
            eq = "ev1.0" if "ev" in c["method"] else ("top1" if c["bet_type"] in ("win", "place") else "ev1.0")
        if eq is not None:
            y = r515[(r515["bet_type"] == c["bet_type"]) & (r515["method"] == eq)]
            if len(y):
                s0, r0 = stake_ret(y.assign(has_A=False, only_B_pop_E=False), c["alloc"],
                                   c["filter"] if c["filter"] in T.FILTERS else "all")
                if s0.sum() > 0:
                    row["rank_method"] = eq
                    row["d_rank"], row["d_rank_lo"], row["d_rank_hi"] = ci(s, r, s0, r0)
        rows.append(row)
    cmp_ = pd.DataFrame(rows)
    cmp_.to_csv(out / "compare.csv", index=False)
    pd.set_option("display.width", 250)
    print(f"本番 holdout roi={br.sum() / bs.sum() * 100:.1f}", flush=True)
    print(cmp_.round(1).to_string(), flush=True)


def main() -> None:
    cmd, out = sys.argv[1], Path(sys.argv[2])
    if cmd == "build":
        run_build(out, int(sys.argv[3]) if len(sys.argv) > 3 else 6)
    elif cmd == "grid":
        run_grid(out)
    elif cmd == "compare":
        run_compare(out, Path(sys.argv[3]))
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
