"""市場が過小評価している馬の判定基準を作り、単勝・複勝で検証する（Issue #514）。

データは #512 のキャッシュ（本番モデル 20260927 の予測・単複オッズ・払戻）を使う。
期間: search 2026-05-02〜07-30（校正器のフィット・本番戦略の最適化に使った期間なので参考値）
      holdout 2026-07-31〜11-30（採否はこちらで判断）

usage:
  .venv/bin/python scripts/undervalued_analysis.py fetch <out>     # 人気順の実績率の元データ・JRDB 10時オッズ
  .venv/bin/python scripts/undervalued_analysis.py build <out>     # 馬ごとの表（モデル確率・市場確率3種・払戻）
  .venv/bin/python scripts/undervalued_analysis.py stats <out>     # 判定基準ごとの成績（人気帯別）
  .venv/bin/python scripts/undervalued_analysis.py overlap <out>   # 期待値フィルタとの重なり
  .venv/bin/python scripts/undervalued_analysis.py grid <out>      # (a) 現行 (b) 追加 (c) 置き換え の対応比較
キャッシュの場所は環境変数 SRC（既定 ~/.cache/keiba_prediction/issue512）。
"""

import os
import sys
from pathlib import Path

import db_dtypes  # noqa: F401  BQ の dbdate 型を parquet から読むため
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.backtest.combo_probability import invert_win_probabilities  # noqa: E402
from src.backtest.market_value import (  # noqa: E402
    PopularityRates,
    market_place_prob,
    market_win_prob,
    place_odds_market_prob,
    popularity_band,
    popularity_rank,
    undervalue_score,
)

PROJECT_ID = "keiba-prediction-1768734113"
START, SPLIT, END = "2026-05-02", "2026-07-31", "2026-11-30"
HIST_START = "2016-01-01"
SRC = Path(os.environ.get("SRC", str(Path.home() / ".cache/keiba_prediction/issue512")))
PROD = {"er": 1.8826, "mp": 0.2472}  # 本番の期待値の閾値・確率の下限（strategy_config.yaml）

# 判定基準: (基準の確率, 市場の定義) → 比べる列。thresholds は kind ごと
MARKETS = {
    "win": {"odds": "mk_win_odds", "pop": "mk_win_pop"},
    "place": {"odds": "mk_place_odds", "placeodds": "mk_place_podds", "pop": "mk_place_pop"},
}
MODEL_COL = {"win": "p_win", "place": "p_place"}
THRESHOLDS = {
    "ratio": [1.0, 1.1, 1.25, 1.5, 2.0],
    "diff": {"win": [0.0, 0.02, 0.05, 0.1], "place": [0.0, 0.05, 0.1, 0.15]},
    "logit": [0.0, 0.25, 0.5, 1.0],
}


def _thr(kind: str, basis: str) -> list[float]:
    t = THRESHOLDS[kind]
    return t[basis] if isinstance(t, dict) else t


def criteria() -> list[tuple[str, str, str, float]]:
    """(basis, market, kind, threshold) の全組み合わせ"""
    out = []
    for basis, mk in MARKETS.items():
        for market in mk:
            for kind in ("ratio", "diff", "logit"):
                for t in _thr(kind, basis):
                    out.append((basis, market, kind, t))
    return out


def period_of(dates: pd.Series) -> np.ndarray:
    return np.where(pd.to_datetime(dates) >= pd.Timestamp(SPLIT), "holdout", "search")


# ---------------------------------------------------------------------------
# fetch / build
# ---------------------------------------------------------------------------

def run_fetch(out: Path) -> None:
    from google.cloud import bigquery

    out.mkdir(parents=True, exist_ok=True)
    bq = bigquery.Client(project=PROJECT_ID)
    hist = bq.query(f"""
        SELECT race_id, race_date, horse_number, win_popularity, finish_position
        FROM `{PROJECT_ID}.raw.race_results`
        WHERE race_date BETWEEN '{HIST_START}' AND DATE_SUB('{START}', INTERVAL 1 DAY)
          AND finish_position > 0 AND win_popularity > 0
    """).to_dataframe()
    hist.to_parquet(out / "hist.parquet", index=False)
    j10 = bq.query(f"""
        SELECT race_id, horse_number, odds_10am_win, odds_10am_place, win_odds AS final_win_odds
        FROM `{PROJECT_ID}.raw.race_results`
        WHERE race_date BETWEEN '{START}' AND '{END}'
    """).to_dataframe()
    j10.to_parquet(out / "jrdb10.parquet", index=False)
    print("hist", len(hist), "jrdb10", len(j10), flush=True)


def _race_rows(g: pd.DataFrame, rates: PopularityRates, win_col: str, place_col: str) -> pd.DataFrame:
    g = g.copy()
    n = len(g)
    p = g["p_prop"].to_numpy(dtype=float)
    g["p_place"] = p
    pn = np.clip(p * 3.0 / p.sum(), None, 0.99)
    g["p_win"] = invert_win_probabilities(pn)
    wo = g[win_col].to_numpy(dtype=float)
    g["mk_win_odds"] = market_win_prob(wo)
    g["mk_place_odds"] = market_place_prob(wo)
    g["mk_place_podds"] = place_odds_market_prob(g[place_col].to_numpy(dtype=float))
    rank = popularity_rank(wo) if np.all(wo > 0) else np.full(n, 99)
    g["pop_rank"] = rank
    g["pop_band"] = popularity_band(rank)
    w, pl = rates.lookup(rank, n)
    # 人気順の実績率は合計が1・3（払戻対象の頭数）からずれるので、レース内で正規化する
    g["mk_win_pop"] = w / np.nansum(w) if np.nansum(w) > 0 else np.nan
    g["mk_place_pop"] = np.clip(pl / np.nansum(pl) * 3.0, None, 0.99) if np.nansum(pl) > 0 else np.nan
    g["n_runners"] = n
    return g


def build_table(pred: pd.DataFrame, odds: pd.DataFrame, payouts: pd.DataFrame, rates: PopularityRates,
                win_col: str = "win_odds", place_col: str = "place_odds") -> pd.DataFrame:
    """馬ごとの表。取消・除外（着順0）は除く。オッズの欠けたレースは除く"""
    d = pred.merge(odds, on=["race_id", "horse_number"], how="left")
    d = d[d["finish_position"].fillna(0) > 0]
    pay = payouts[payouts["bet_type"].isin(["win", "place"])].copy()
    pay["horse_number"] = pay["horse_number_1"].astype(int)
    pay = pay.pivot_table(index=["race_id", "horse_number"], columns="bet_type", values="payout_amount",
                          aggfunc="max").reset_index().rename(columns={"win": "pay_win", "place": "pay_place"})
    d = d.merge(pay, on=["race_id", "horse_number"], how="left")
    d[["pay_win", "pay_place"]] = d[["pay_win", "pay_place"]].fillna(0.0)
    # 払戻データのないレース（training_data にはあるが払戻未取得）は精算できないので除く
    has_pay = set(payouts["race_id"].astype(str))
    d = d[d["race_id"].isin(has_pay)]
    rows = []
    for _, g in d.groupby("race_id", sort=False):
        if len(g) < 5 or g[win_col].isna().any() or g[place_col].isna().any():
            continue
        rows.append(_race_rows(g, rates, win_col, place_col))
    t = pd.concat(rows, ignore_index=True)
    t["period"] = period_of(t["race_date"])
    t["y_win"] = (t["finish_position"] == 1).astype(int)
    t["y_place"] = (t["pay_place"] > 0).astype(int)
    return t


def run_build(out: Path) -> None:
    pred = pd.read_parquet(SRC / "preds.parquet")
    pred["race_id"] = pred["race_id"].astype(str)
    odds = pd.read_parquet(SRC / "place_odds.parquet")
    odds["race_id"] = odds["race_id"].astype(str)
    payouts = pd.read_parquet(SRC / "payouts.parquet")
    payouts["race_id"] = payouts["race_id"].astype(str)
    hist = pd.read_parquet(out / "hist.parquet")
    rates = PopularityRates.fit(hist)
    rates.table.to_csv(out / "popularity_rates.csv", index=False)
    t = build_table(pred, odds, payouts, rates)
    t.to_parquet(out / "horses.parquet", index=False)
    # 感度: JRDB の 10 時オッズ
    j = pd.read_parquet(out / "jrdb10.parquet")
    j["race_id"] = j["race_id"].astype(str)
    j = j.rename(columns={"odds_10am_win": "win_odds", "odds_10am_place": "place_odds"})
    j = j[(j["win_odds"] > 0) & (j["place_odds"] > 0)]
    t10 = build_table(pred, j[["race_id", "horse_number", "win_odds", "place_odds"]], payouts, rates)
    t10.to_parquet(out / "horses_jrdb10.parquet", index=False)
    for name, x in (("netkeiba", t), ("jrdb10", t10)):
        print(name, "rows", len(x), "races", x["race_id"].nunique(),
              x.groupby("period")["race_id"].nunique().to_dict(), flush=True)
    # 市場確率のカバー率と分布
    cols = ["p_win", "p_place", "mk_win_odds", "mk_win_pop", "mk_place_odds", "mk_place_podds", "mk_place_pop"]
    desc = t[cols].describe(percentiles=[0.1, 0.5, 0.9]).T
    desc["coverage"] = t[cols].notna().mean()
    desc.to_csv(out / "market_dist.csv")
    print(desc.round(4).to_string(), flush=True)


# ---------------------------------------------------------------------------
# 集計
# ---------------------------------------------------------------------------

def flag(t: pd.DataFrame, basis: str, market: str, kind: str, thr: float) -> np.ndarray:
    s = undervalue_score(t[MODEL_COL[basis]].to_numpy(), t[MARKETS[basis][market]].to_numpy(), kind)
    return s >= thr if kind != "ratio" or thr != 1.0 else s > thr


def _perf(x: pd.DataFrame) -> dict:
    n = len(x)
    if n == 0:
        return {"n": 0}
    return {"n": n, "races": x["race_id"].nunique(), "win_rate": x["y_win"].mean(),
            "place_rate": x["y_place"].mean(), "roi_win": x["pay_win"].sum() / n,
            "roi_place": x["pay_place"].sum() / n, "p_win": x["p_win"].mean(), "p_place": x["p_place"].mean()}


def run_stats(out: Path, name: str = "horses") -> None:
    t = pd.read_parquet(out / f"{name}.parquet")
    floor = (t["p_place"] * t["n_runners"] / 18 >= 0.1).to_numpy()
    rows = []
    base_groups = [("all", np.ones(len(t), bool))] + [(b, (t["pop_band"] == b).to_numpy())
                                                       for b in ("pop", "mid", "long")]
    for period in ("search", "holdout"):
        pm = (t["period"] == period).to_numpy()
        for band, bm in base_groups:
            rows.append({"basis": "-", "market": "-", "kind": "all", "thr": np.nan, "floor": False,
                         "period": period, "band": band, **_perf(t[pm & bm])})
        for basis, market, kind, thr in criteria():
            f = flag(t, basis, market, kind, thr)
            for use_floor in (False, True):
                m = pm & f & (floor if use_floor else True)
                for band, bm in base_groups:
                    rows.append({"basis": basis, "market": market, "kind": kind, "thr": thr, "floor": use_floor,
                                 "period": period, "band": band, **_perf(t[m & bm])})
    s = pd.DataFrame(rows)
    s.to_csv(out / f"stats_{name}.csv", index=False)
    print("saved", len(s), flush=True)


def ev_mask(t: pd.DataFrame, er: float, mp: float, basis: str = "place") -> np.ndarray:
    mpm = (t["p_place"] * t["n_runners"] / 18 >= mp).to_numpy()
    if basis == "place":
        return mpm & (t["p_place"] * t["place_odds"] > er).to_numpy()
    return mpm & (t["p_win"] * t["win_odds"] > er).to_numpy()


SHORTLIST = [  # stats で見て overlap / grid に回す判定（basis, market, kind, 閾値の候補）
    ("win", "odds", "logit", [0.0, 0.25, 0.5]),
    ("win", "odds", "ratio", [1.1, 1.25, 1.5]),
    ("place", "odds", "logit", [0.0, 0.25, 0.5]),
    ("place", "odds", "diff", [0.0, 0.05, 0.1]),
    ("place", "placeodds", "logit", [0.0, 0.25, 0.5]),
    ("place", "pop", "logit", [0.25, 0.5, 1.0]),
    ("win", "pop", "logit", [0.25, 0.5, 1.0]),
]


def run_overlap(out: Path) -> None:
    t = pd.read_parquet(out / "horses.parquet")
    rows = []
    for er, mp in ((PROD["er"], PROD["mp"]), (1.2, 0.1), (1.5, 0.2)):
        ev = ev_mask(t, er, mp)
        for basis, market, kind, thrs in SHORTLIST:
            for thr in thrs:
                uv = flag(t, basis, market, kind, thr) & (t["p_place"] * t["n_runners"] / 18 >= mp).to_numpy()
                for period in ("search", "holdout"):
                    pm = (t["period"] == period).to_numpy()
                    both, only_ev, only_uv = pm & ev & uv, pm & ev & ~uv, pm & ~ev & uv
                    r = {"er": er, "mp": mp, "basis": basis, "market": market, "kind": kind, "thr": thr,
                         "period": period, "n_ev": int((pm & ev).sum()), "n_uv": int((pm & uv).sum()),
                         "n_both": int(both.sum()),
                         "jaccard": both.sum() / max((pm & (ev | uv)).sum(), 1),
                         "ev_covered": both.sum() / max((pm & ev).sum(), 1)}
                    for nm, m in (("both", both), ("only_ev", only_ev), ("only_uv", only_uv)):
                        p = _perf(t[m])
                        r[f"{nm}_roi_place"] = p.get("roi_place", np.nan)
                        r[f"{nm}_roi_win"] = p.get("roi_win", np.nan)
                        r[f"{nm}_place_rate"] = p.get("place_rate", np.nan)
                    rows.append(r)
    o = pd.DataFrame(rows)
    o.to_csv(out / "overlap.csv", index=False)
    print(o[o["period"] == "holdout"].round(3).to_string(), flush=True)


def _boot_diff(a_bet: np.ndarray, a_ret: np.ndarray, b_bet: np.ndarray, b_ret: np.ndarray,
               n_boot: int = 2000, seed: int = 0) -> tuple[float, float]:
    """レース単位のブートストラップで 回収率(b) − 回収率(a) の 95% 区間"""
    rng = np.random.default_rng(seed)
    k = len(a_bet)
    idx = rng.integers(0, k, size=(n_boot, k))
    with np.errstate(invalid="ignore", divide="ignore"):
        ra = a_ret[idx].sum(1) / a_bet[idx].sum(1)
        rb = b_ret[idx].sum(1) / b_bet[idx].sum(1)
    d = (rb - ra) * 100
    d = d[np.isfinite(d)]
    return float(np.percentile(d, 2.5)), float(np.percentile(d, 97.5))


def _race_sums(t: pd.DataFrame, m: np.ndarray, pay_col: str, races: pd.Index) -> tuple[np.ndarray, np.ndarray]:
    x = t[m]
    bet = x.groupby("race_id").size().reindex(races, fill_value=0).to_numpy(dtype=float) * 100
    ret = x.groupby("race_id")[pay_col].sum().reindex(races, fill_value=0).to_numpy(dtype=float)
    return bet, ret


def run_grid(out: Path, name: str = "horses") -> None:
    """単勝・複勝を 1 頭 100 円で買うときの (a) 期待値のみ (b) 期待値＋過小評価 (c) 過小評価＋確率の下限"""
    t = pd.read_parquet(out / f"{name}.parquet")
    rows = []
    for bet in ("place", "win"):
        pay_col = f"pay_{bet}"
        for period in ("search", "holdout"):
            pm = (t["period"] == period).to_numpy()
            races = pd.Index(t.loc[pm, "race_id"].unique())
            for er in (1.0, 1.2, 1.5, 1.9):
                for mp in (0.1, 0.2, 0.3):
                    mpm = (t["p_place"] * t["n_runners"] / 18 >= mp).to_numpy()
                    a = pm & ev_mask(t, er, mp, bet)
                    a_bet, a_ret = _race_sums(t, a, pay_col, races)
                    base = {"bet": bet, "period": period, "er": er, "mp": mp}
                    rows.append({**base, "variant": "a", "crit": "-", "thr": np.nan, **_summ(a_bet, a_ret)})
                    for basis, market, kind, thrs in SHORTLIST:
                        for thr in thrs:
                            uv = flag(t, basis, market, kind, thr)
                            crit = f"{basis}/{market}/{kind}"
                            for variant, m in (("b", a & uv), ("c", pm & mpm & uv)):
                                if variant == "c" and er != 1.0:
                                    continue  # (c) は期待値を使わないので er によらない
                                b_bet, b_ret = _race_sums(t, m, pay_col, races)
                                lo, hi = _boot_diff(a_bet, a_ret, b_bet, b_ret) if b_bet.sum() > 0 else (np.nan,) * 2
                                rows.append({**base, "variant": variant, "crit": crit, "thr": thr,
                                             **_summ(b_bet, b_ret), "diff_lo": lo, "diff_hi": hi,
                                             "roi_a": a_ret.sum() / max(a_bet.sum(), 1) * 100})
    g = pd.DataFrame(rows)
    g.to_csv(out / f"grid_{name}.csv", index=False)
    print("saved", len(g), flush=True)


def _summ(bet: np.ndarray, ret: np.ndarray) -> dict:
    n = bet.sum() / 100
    return {"n_bets": int(n), "n_races": int((bet > 0).sum()),
            "roi": ret.sum() / bet.sum() * 100 if bet.sum() > 0 else np.nan,
            "hit_rate": np.nan if n == 0 else float((ret > 0).sum() / max((bet > 0).sum(), 1))}


def main() -> None:
    cmd, out = sys.argv[1], Path(sys.argv[2])
    out.mkdir(parents=True, exist_ok=True)
    if cmd == "fetch":
        run_fetch(out)
    elif cmd == "build":
        run_build(out)
    elif cmd == "stats":
        run_stats(out, *(sys.argv[3:4] or []))
    elif cmd == "overlap":
        run_overlap(out)
    elif cmd == "grid":
        run_grid(out, *(sys.argv[3:4] or []))
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
