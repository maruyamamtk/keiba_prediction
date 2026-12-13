"""
Issue #550 調査1: 市場の効率の推移（2016〜2026・四半期ごと）

「AI の購入が広まってオッズの歪みが小さくなった」なら、
  - 市場確率（オッズから求めた確率）の Brier・logloss が良くなる、AUC が上がる
  - 人気帯ごとの回収率の差（本命〜大穴のバイアス）が縮む
  - 10時のオッズから確定のオッズへの改善（締切前に入るお金の情報量）が大きくなる
はず。モデルを使わずに、raw.race_results の確定オッズ・10時オッズと raw.payouts の確定払戻だけで調べる。

出力: ~/.cache/keiba_prediction/issue550/market_quarterly.csv / market_bands.csv

usage: .venv/bin/python scripts/analyze_market_efficiency_550.py [--refresh]
"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd
from google.cloud import bigquery
from sklearn.metrics import roc_auc_score

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

PROJECT = "keiba-prediction-1768734113"
OUT = Path.home() / ".cache/keiba_prediction/issue550"
BANDS = [(1, 1, "1番人気"), (2, 3, "2-3番人気"), (4, 6, "4-6番人気"), (7, 9, "7-9番人気"), (10, 99, "10番人気以下")]
EPS = 1e-6


def fetch(refresh: bool) -> pd.DataFrame:
    path = OUT / "market_raw.parquet"
    if path.exists() and not refresh:
        return pd.read_parquet(path)
    q = f"""
    WITH r AS (
      SELECT race_id, race_date, horse_number, finish_position, win_odds, place_odds,
             odds_10am_win, odds_10am_place, win_popularity
      FROM `{PROJECT}.raw.race_results`
      WHERE race_date BETWEEN '2016-01-01' AND '2026-12-06'
    ),
    pw AS (
      SELECT race_id, horse_number_1 AS horse_number,
             MAX(IF(bet_type = 'win', payout_amount, NULL)) AS pay_win,
             MAX(IF(bet_type = 'place', payout_amount, NULL)) AS pay_place
      FROM `{PROJECT}.raw.payouts` WHERE bet_type IN ('win', 'place')
      GROUP BY 1, 2
    ),
    b AS (
      SELECT race_id, horse_number, ANY_VALUE(base_odds) AS base_odds
      FROM `{PROJECT}.features.training_data` GROUP BY 1, 2
    )
    SELECT r.*, pw.pay_win, pw.pay_place, b.base_odds
    FROM r LEFT JOIN pw USING (race_id, horse_number) LEFT JOIN b USING (race_id, horse_number)
    """
    df = bigquery.Client(project=PROJECT).query(q).to_dataframe()
    df["race_date"] = pd.to_datetime(df["race_date"])
    df.to_parquet(path, index=False)
    return df


def prep(df: pd.DataFrame) -> pd.DataFrame:
    d = df[(df.finish_position.fillna(0) >= 1) & (df.win_odds > 0)].copy()  # 出走した馬だけ
    d["n"] = d.groupby("race_id")["horse_number"].transform("size")
    d = d[d.n >= 5]
    d["places"] = np.where(d.n >= 8, 3, 2)  # JRA の複勝は 5〜7頭で2着まで
    d["y_place"] = (d.finish_position <= d.places).astype(float)
    d["y_win"] = (d.finish_position == 1).astype(float)
    d["quarter"] = d.race_date.dt.to_period("Q").astype(str)
    for src, col in (("final", "win_odds"), ("10am", "odds_10am_win"), ("base", "base_odds")):
        inv = 1.0 / d[col].where(d[col] > 0)
        d[f"pw_{src}"] = inv / inv.groupby(d.race_id).transform("sum")
    for src, col in (("final", "place_odds"), ("10am", "odds_10am_place")):
        inv = 1.0 / d[col].where(d[col] > 0)
        p = inv / inv.groupby(d.race_id).transform("sum") * d.places
        d[f"pp_{src}"] = p.clip(upper=1.0)
    return d


def brier(p, y):
    m = ~np.isnan(p)
    return float(np.mean((p[m] - y[m]) ** 2))


def logloss(p, y):
    m = ~np.isnan(p)
    pc = np.clip(p[m], EPS, 1 - EPS)
    return float(-np.mean(y[m] * np.log(pc) + (1 - y[m]) * np.log(1 - pc)))


def auc(p, y):
    m = ~np.isnan(p)
    return float(roc_auc_score(y[m], p[m])) if len(np.unique(y[m])) == 2 else np.nan


def ndcg5(g: pd.DataFrame, col: str) -> float:
    """3着以内を relevance=1 とする NDCG@5（evaluate_predictions と同じ定義）"""
    rel = (g.finish_position <= 3).to_numpy(float)
    order = np.argsort(-g[col].fillna(-1).to_numpy(), kind="stable")
    top = rel[order][:5]
    disc = 1.0 / np.log2(np.arange(2, len(top) + 2))
    idcg = disc[: min(5, int(rel.sum()))].sum()
    return float((top * disc).sum() / idcg) if idcg > 0 else np.nan


def quarterly(d: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for q, g in d.groupby("quarter"):
        yw, yp = g.y_win.to_numpy(), g.y_place.to_numpy()
        row = {"quarter": q, "races": g.race_id.nunique(), "horses": len(g), "field": g.groupby("race_id").size().mean()}
        for src in ("final", "10am", "base"):
            pw = g[f"pw_{src}"].to_numpy(float)
            row[f"win_brier_{src}"] = brier(pw, yw)
            row[f"win_logloss_{src}"] = logloss(pw, yw)
            row[f"win_auc_{src}"] = auc(pw, yw)
        for src in ("final", "10am"):
            pp = g[f"pp_{src}"].to_numpy(float)
            row[f"place_brier_{src}"] = brier(pp, yp)
            row[f"place_auc_{src}"] = auc(pp, yp)
        # 頭数の違いを除くため、一様（1/頭数）の logloss に対する改善率（スキル）でも見る
        pu = 1.0 / g.n.to_numpy(float)
        ll_uniform = logloss(pu, yw)
        for src in ("final", "10am", "base"):
            row[f"win_skill_{src}"] = 1 - row[f"win_logloss_{src}"] / ll_uniform
        races = list(g.groupby("race_id"))
        for src in ("final", "10am", "base"):
            row[f"ndcg5_{src}"] = float(np.nanmean([ndcg5(x, f"pw_{src}") for _, x in races]))
        # 締切前に入るお金の情報量: 10時 → 確定で単勝の logloss がどれだけ良くなったか
        row["late_info_win_logloss"] = row["win_logloss_10am"] - row["win_logloss_final"]
        # 人気帯ごとの回収率
        for lo, hi, name in BANDS:
            b = g[(g.win_popularity >= lo) & (g.win_popularity <= hi)]
            row[f"roi_win_{name}"] = b.pay_win.fillna(0).sum() / (100 * len(b)) * 100 if len(b) else np.nan
            row[f"roi_place_{name}"] = b.pay_place.fillna(0).sum() / (100 * len(b)) * 100 if len(b) else np.nan
        row["fl_spread_place"] = row["roi_place_1番人気"] - row["roi_place_10番人気以下"]
        row["fl_spread_win"] = row["roi_win_1番人気"] - row["roi_win_10番人気以下"]
        rows.append(row)
    return pd.DataFrame(rows)


def yearly_bands(d: pd.DataFrame) -> pd.DataFrame:
    d = d.assign(year=d.race_date.dt.year)
    rows = []
    for (y, (lo, hi, name)), _ in [((y, b), None) for y in sorted(d.year.unique()) for b in BANDS]:
        b = d[(d.year == y) & (d.win_popularity >= lo) & (d.win_popularity <= hi)]
        rows.append({"year": y, "band": name, "n": len(b),
                     "roi_win": b.pay_win.fillna(0).sum() / (100 * len(b)) * 100,
                     "roi_place": b.pay_place.fillna(0).sum() / (100 * len(b)) * 100,
                     "place_rate": b.y_place.mean()})
    return pd.DataFrame(rows)


def trend(qdf: pd.DataFrame, col: str) -> dict:
    """四半期の値に直線を当てた年あたりの傾きと、2016-2019 平均 → 2024-2026 平均"""
    x = np.arange(len(qdf)) / 4.0
    y = qdf[col].to_numpy(float)
    m = ~np.isnan(y)
    slope = float(np.polyfit(x[m], y[m], 1)[0])
    early = qdf[qdf.quarter < "2020"][col].mean()
    late = qdf[qdf.quarter >= "2024"][col].mean()
    return {"metric": col, "slope_per_year": slope, "2016-2019": float(early), "2024-2026": float(late)}


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    d = prep(fetch("--refresh" in sys.argv))
    q = quarterly(d)
    q.to_csv(OUT / "market_quarterly.csv", index=False)
    yearly_bands(d).to_csv(OUT / "market_bands.csv", index=False)
    cols = ["win_skill_final", "win_skill_10am", "win_skill_base", "win_brier_final", "win_logloss_final", "win_auc_final", "place_brier_final", "place_auc_final",
            "ndcg5_final", "ndcg5_10am", "ndcg5_base", "late_info_win_logloss", "fl_spread_place", "fl_spread_win",
            "roi_place_1番人気", "roi_place_10番人気以下", "roi_win_1番人気", "roi_win_10番人気以下", "field"]
    t = pd.DataFrame([trend(q, c) for c in cols])
    t.to_csv(OUT / "market_trend.csv", index=False)
    pd.set_option("display.width", 200)
    print(t.round(4).to_string(index=False))
    print(q[["quarter", "races", "field", "win_logloss_final", "win_auc_final", "place_brier_final", "ndcg5_final",
             "ndcg5_base", "late_info_win_logloss", "fl_spread_place"]].round(4).tail(12).to_string(index=False))


if __name__ == "__main__":
    main()
