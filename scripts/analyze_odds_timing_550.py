"""
Issue #550 調査3: オッズの時点で、閾値を超える買い目がどう変わるか（2026-12-13）

predictions.daily_odds_combo_history（#540）は各レース「朝 8:15」と「発走約5分前（本番の購入時点）」の2時点。
これに前日の基準オッズ（raw.combo_odds・JRDB）を加え、同じ確率（0927・1207・平均）で
候補上位4頭（確率の下限 prob×N/18 ≥ 0.2472・複勝の期待値順）のワイドの期待値を比べる。

usage: .venv/bin/python scripts/analyze_odds_timing_550.py
出力: ~/.cache/keiba_prediction/issue550/odds_timing_1213.csv
"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from google.cloud import bigquery

PROJECT = "keiba-prediction-1768734113"
C = Path.home() / ".cache/keiba_prediction"
OUT = C / "issue550"
DATE = "2026-12-13"
MP, TOP_N = 0.2472, 4
THRS = [1.2, 1.5, 1.8826]


def main() -> None:
    bq = bigquery.Client(project=PROJECT)
    hist = bq.query(f"""
        SELECT race_id, ticket_type, horse_number_1, horse_number_2, odds, scraped_at
        FROM `{PROJECT}.predictions.daily_odds_combo_history`
        WHERE race_date = '{DATE}' AND ticket_type = 'wide'""").to_dataframe()
    first = hist.groupby("race_id").scraped_at.transform("min")
    last = hist.groupby("race_id").scraped_at.transform("max")
    hist = hist[hist.groupby("race_id").scraped_at.transform("nunique") == 2]
    hist["point"] = np.where(hist.scraped_at == first.loc[hist.index], "morning", "pre_post")
    jr = bq.query(f"""
        SELECT race_id, horse_number_1, horse_number_2, odds_value AS odds
        FROM `{PROJECT}.raw.combo_odds`
        WHERE race_id IN UNNEST(@ids) AND bet_type = 'wide'""",
        job_config=bigquery.QueryJobConfig(query_parameters=[
            bigquery.ArrayQueryParameter("ids", "STRING", sorted(hist.race_id.unique()))])).to_dataframe()
    jr["point"] = "jrdb_base"
    place = bq.query(f"""
        SELECT race_id, horse_number, place_odds_min, scraped_at FROM `{PROJECT}.predictions.daily_odds_history`
        WHERE race_date = '{DATE}'""").to_dataframe()

    t = pq.read_table(C / "model_diff_1207/pred_both.parquet",
                      columns=["race_id", "race_date", "horse_number", "p0927_nan", "p1207"])
    p = pd.DataFrame({c: t.column(c).to_pylist() for c in t.schema.names})
    p = p[p.race_date.astype(str) == DATE].rename(columns={"p0927_nan": "p0927"})
    p["p_ens"] = (p.p0927 + p.p1207) / 2
    p = p[p.race_id.isin(set(hist.race_id))]
    p["n"] = p.groupby("race_id").horse_number.transform("size")
    # 候補の並びは複勝の期待値順（本番と同じ）。複勝オッズは購入時点のもの（最新の時点）を使う
    pl = place.sort_values("scraped_at").groupby(["race_id", "horse_number"]).tail(1)[["race_id", "horse_number", "place_odds_min"]]
    p = p.merge(pl, on=["race_id", "horse_number"], how="left")

    combos = pd.concat([hist[["race_id", "horse_number_1", "horse_number_2", "odds", "point"]], jr], ignore_index=True)
    rows = []
    for col in ("p0927", "p1207", "p_ens"):
        cand = p[p[col] * p.n / 18 >= MP].assign(s=lambda x: x[col] * x.place_odds_min)
        cand = cand.sort_values(["race_id", "s"], ascending=[True, False]).groupby("race_id").head(TOP_N)
        pairs = cand[["race_id", "horse_number", col]].merge(cand[["race_id", "horse_number", col]], on="race_id", suffixes=("_1", "_2"))
        pairs = pairs[pairs.horse_number_1 < pairs.horse_number_2]
        pairs = pairs.merge(combos, on=["race_id", "horse_number_1", "horse_number_2"])
        pairs["ev"] = pairs[f"{col}_1"] * pairs[f"{col}_2"] * pairs.odds
        for point, g in pairs.groupby("point"):
            mx = g.groupby("race_id").ev.max().reindex(sorted(hist.race_id.unique()))
            row = {"prob": col, "point": point, "races": int(mx.notna().sum()), "median_max_ev": float(mx.median()),
                   "median_odds": float(g.odds.median())}
            for th in THRS:
                row[f"races_over_{th}"] = int((mx > th).sum())
                row[f"pairs_over_{th}"] = int((g.ev > th).sum())
            rows.append(row)
    out = pd.DataFrame(rows)
    out.to_csv(OUT / "odds_timing_1213.csv", index=False)
    # 同じ組のオッズの変化（前日 → 朝 → 発走前）
    w = combos.pivot_table(index=["race_id", "horse_number_1", "horse_number_2"], columns="point", values="odds").dropna()
    print("同じ組のオッズの比（中央値）: 朝/前日", round((w.morning / w.jrdb_base).median(), 3),
          " 発走前/朝", round((w.pre_post / w.morning).median(), 3), " 組数", len(w))
    print(out.round(3).to_string(index=False))


if __name__ == "__main__":
    main()
