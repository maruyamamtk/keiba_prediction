"""
Issue #550 調査2・3: モデルと市場の差の推移、オッズの時点の影響

調査2（2024-01〜2026-11・月ごと）: #532 の前進型予測（3か月ごとに作り直したモデル・校正済み）を使う。
  - 市場比の NDCG@5（市場＝前日の基準オッズの順 / 確定単勝オッズの順）
  - 期待値の分布: 確率の下限（prob×N/18 ≥ 0.2472）を満たす馬のうち、
      複勝: 前日基準・10時・確定の複勝オッズでの1レースの最大期待値
      ワイド: 前日基準のワイドオッズで、候補上位4頭の組の最大期待値（独立積・本番の計算）
    と、閾値 1.2〜2.0 を超えるレースの1日あたりの数
  オッズの時点を固定して比べるので、取得元の切り替えの影響は入らない。
調査3（オッズの時点）: 同じ予測・同じレースで、複勝の期待値を 前日基準 → 10時 → 確定 で比べる。

入力: ~/.cache/keiba_prediction/issue532/{preds,place_odds,combo_odds}.parquet,
      ~/.cache/keiba_prediction/issue550/market_raw.parquet（analyze_market_efficiency_550.py）
出力: ~/.cache/keiba_prediction/issue550/model_market_monthly.csv
"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from analyze_market_efficiency_550 import ndcg5  # noqa: E402

C = Path.home() / ".cache/keiba_prediction"
OUT = C / "issue550"
MP = 0.2472
TOP_N = 4
THRS = [1.2, 1.4, 1.6, 1.8826, 2.0]


def load() -> pd.DataFrame:
    p = pd.read_parquet(C / "issue532/preds.parquet")
    p["race_id"] = p["race_id"].astype(str)
    jr = pd.read_parquet(C / "issue532/place_odds.parquet").rename(columns={"place_odds": "place_base", "win_odds": "win_base"})
    jr["race_id"] = jr["race_id"].astype(str)
    m = pd.read_parquet(OUT / "market_raw.parquet")[
        ["race_id", "horse_number", "win_odds", "place_odds", "odds_10am_place", "base_odds"]]
    m["race_id"] = m["race_id"].astype(str)
    d = p.merge(jr, on=["race_id", "horse_number"], how="left").merge(m, on=["race_id", "horse_number"], how="left")
    d["race_date"] = pd.to_datetime(d["race_date"])
    d["month"] = d.race_date.dt.to_period("M").astype(str)
    d["n"] = d.groupby("race_id")["horse_number"].transform("size")
    d["ok"] = d.p_prop * d.n / 18 >= MP
    return d


def wide_max_ev(d: pd.DataFrame) -> pd.Series:
    """前日基準のワイドオッズで、候補上位 TOP_N 頭（確率の下限を満たし、複勝の期待値順）の組の最大期待値"""
    c = pd.read_parquet(C / "issue532/combo_odds.parquet")
    c = c[c.bet_type == "wide"][["race_id", "horse_number_1", "horse_number_2", "odds_value"]]
    c["race_id"] = c["race_id"].astype(str)
    cand = d[d.ok].assign(score=lambda x: x.p_prop * x.place_base).sort_values(["race_id", "score"], ascending=[True, False])
    cand = cand.groupby("race_id").head(TOP_N)[["race_id", "horse_number", "p_prop"]]
    pairs = cand.merge(cand, on="race_id", suffixes=("_1", "_2"))
    pairs = pairs[pairs.horse_number_1 < pairs.horse_number_2]
    pairs = pairs.merge(c, on=["race_id", "horse_number_1", "horse_number_2"], how="inner")
    pairs["ev"] = pairs.p_prop_1 * pairs.p_prop_2 * pairs.odds_value
    return pairs.groupby("race_id")["ev"].max()


def monthly(d: pd.DataFrame) -> pd.DataFrame:
    for src, col in (("base", "place_base"), ("10am", "odds_10am_place"), ("final", "place_odds")):
        d[f"ev_{src}"] = np.where(d.ok, d.p_prop * d[col], np.nan)
    race = d.groupby("race_id").agg(month=("month", "first"), race_date=("race_date", "first"),
                                    **{f"max_ev_{s}": (f"ev_{s}", "max") for s in ("base", "10am", "final")})
    race["max_ev_wide_base"] = wide_max_ev(d).reindex(race.index)
    rows = []
    for mth, g in d.groupby("month"):
        races = list(g[g.finish_position.fillna(0) >= 1].groupby("race_id"))  # 取消・除外は除く
        r = race[race.month == mth]
        days = r.race_date.nunique()
        row = {"month": mth, "races": len(r), "days": days,
               "ndcg5_model": np.nanmean([ndcg5(x, "p_prop") for _, x in races]),
               "ndcg5_base_odds": np.nanmean([ndcg5(x.assign(s=-x.base_odds), "s") for _, x in races]),
               "ndcg5_final_odds": np.nanmean([ndcg5(x.assign(s=-x.win_odds), "s") for _, x in races])}
        row["vs_base"] = row["ndcg5_model"] - row["ndcg5_base_odds"]
        row["vs_final"] = row["ndcg5_model"] - row["ndcg5_final_odds"]
        for s in ("base", "10am", "final", "wide_base"):
            row[f"median_max_ev_{s}"] = r[f"max_ev_{s}"].median()
            for t in THRS:
                row[f"perday_{s}_{t}"] = (r[f"max_ev_{s}"] > t).sum() / days
        rows.append(row)
    return pd.DataFrame(rows)


def main() -> None:
    d = load()
    m = monthly(d)
    m.to_csv(OUT / "model_market_monthly.csv", index=False)
    m["half"] = m.month.str[:4] + np.where(m.month.str[5:7].astype(int) <= 6, "H1", "H2")
    cols = ["vs_base", "vs_final", "median_max_ev_base", "median_max_ev_10am", "median_max_ev_final",
            "median_max_ev_wide_base", "perday_wide_base_1.8826", "perday_wide_base_1.4",
            "perday_final_1.8826", "perday_final_1.2", "perday_10am_1.2", "perday_base_1.2"]
    w = m.assign(w=m.races)
    agg = w.groupby("half").apply(lambda g: pd.Series({c: np.average(g[c], weights=g.w) for c in cols}), include_groups=False)
    pd.set_option("display.width", 250)
    print(agg.round(3).to_string())


if __name__ == "__main__":
    main()
