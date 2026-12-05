"""馬の距離帯別・距離別の1着率の事前分布を直す A/B（Issue #502）。

`distance_band_top1_finish_rate` / `distance_top1_finish_rate` は、1着率なのに全体の3着内率 g3（約0.22）に
縮めていた。全体の1着率 g1（約0.07）に縮める案と比べる。

usage:
  # 1. 2列の元になる「前日までの件数・1着数」と g3・g1 を BigQuery から取る（SQL の CTE をそのまま使う）
  .venv/bin/python scripts/top1_prior_ab.py fetch <出力フォルダ> [<project_id>]
  # 2. base（g3 に縮める・いまの定義）と top1（g1 に縮める）の置換列を作り、キャッシュとの一致を確かめる
  .venv/bin/python scripts/top1_prior_ab.py arms <training_data.parquet> <出力フォルダ>
  # 3. A/B（te_audit.py の ab と同じ。base も作り直した値で上書きする）
  MODEL_META=<meta.json> VALID_END=YYYY-MM-DD SEEDS=1,2,3,4,5,6 \
    .venv/bin/python scripts/top1_prior_ab.py ab <training_data.parquet> <出力フォルダ> base top1
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import db_dtypes  # noqa: F401  （BigQuery の dbdate 型を読むため）
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
from te_audit import KEYS, SQL_PATH, extract_cte, race_median_fill, run_ab, summarize_ab  # noqa: E402

M = 10
# 列名 → 窓の partition（馬 × 距離帯 / 馬 × 距離）
COLUMNS = {
    "distance_band_top1_finish_rate": "distance_band",
    "distance_top1_finish_rate": "distance",
}


def fetch_sql(project: str) -> str:
    sql = SQL_PATH.read_text(encoding="utf-8")
    base = extract_cte(sql, "temp_horse_distance_base")
    g = extract_cte(sql, "temp_global_mean_te")
    if "global_top1_rate" not in g:  # 本番 SQL は g3 だけ（#502 は不採用）。A/B 用に全体の1着率を足す
        g = g.replace(
            "as global_top3_rate",
            "as global_top3_rate\n    ,avg(case when finish_position = 1 then 1.0 else 0.0 end) as global_top1_rate", 1)
    win = "order by unix_date(race_date) range between 1826 preceding and 1 preceding"
    cols = ",\n    ".join(
        f"coalesce(count(*) over (partition by horse_id, {k} {win}), 0) as n_{k},\n    "
        f"coalesce(sum(is_top1) over (partition by horse_id, {k} {win}), 0) as s1_{k}"
        for k in COLUMNS.values()
    )
    q = f"""with {base}
,{g}
select race_id, horse_number, {cols}
  , g.global_top3_rate, g.global_top1_rate
from temp_horse_distance_base cross join temp_global_mean_te as g"""
    return q.replace("{project_id}", project)


def run_fetch(out: Path, project: str) -> None:
    from google.cloud import bigquery
    df = bigquery.Client(project=project).query(fetch_sql(project)).to_dataframe()
    df.to_parquet(out / "distance_counts.parquet", index=False)
    print(len(df), df[["global_top3_rate", "global_top1_rate"]].iloc[0].to_dict())


def build(counts: pd.DataFrame, td_keys: pd.DataFrame, prior_col: str) -> pd.DataFrame:
    """SQL と同じ (s + m·prior) / (n + m) を作り、training_data の行に合わせて
    coalesce(x, レース内の中央値, 0) で補完する。"""
    prior = float(counts[prior_col].iloc[0])
    c = counts.drop_duplicates(KEYS)
    out = td_keys[KEYS].copy()
    for col, k in COLUMNS.items():
        v = (c[f"s1_{k}"] + M * prior) / (c[f"n_{k}"] + M)
        s = pd.Series(v.values, index=pd.MultiIndex.from_frame(c[KEYS]))
        x = pd.Series(s.reindex(pd.MultiIndex.from_frame(td_keys[KEYS])).values, index=td_keys.index)
        out[col] = race_median_fill(td_keys["race_id"], x, 0.0).values
    return out


def run_arms(td_path: str, out: Path) -> None:
    counts = pd.read_parquet(out / "distance_counts.parquet")
    counts["horse_number"] = counts["horse_number"].astype(int)
    td = pd.read_parquet(td_path, columns=KEYS + list(COLUMNS))
    td_keys = td[KEYS].copy()
    td_keys["horse_number"] = td_keys["horse_number"].astype(int)
    meta = {"global_top3_rate": float(counts.global_top3_rate.iloc[0]),
            "global_top1_rate": float(counts.global_top1_rate.iloc[0]),
            "dup_keys_in_counts": int(counts.duplicated(KEYS).sum())}
    for arm, prior in (("base", "global_top3_rate"), ("top1", "global_top1_rate")):
        a = build(counts, td_keys, prior)
        a.to_parquet(out / f"arm_{arm}.parquet", index=False)
        for col in COLUMNS:
            meta[f"{arm}:{col}:mean"] = round(float(a[col].mean()), 5)
            if arm == "base":  # 作り直した base がキャッシュと一致するか
                meta[f"base:{col}:match_1e-4"] = round(float((np.abs(a[col] - td[col]) < 1e-4).mean()), 5)
    for col in COLUMNS:
        meta[f"cache:{col}:mean"] = round(float(td[col].mean()), 5)
    json.dump(meta, open(out / "arms_meta.json", "w"), indent=1, ensure_ascii=False)
    print(json.dumps(meta, indent=1, ensure_ascii=False))


def main() -> None:
    cmd = sys.argv[1]
    if cmd == "fetch":
        out = Path(sys.argv[2]); out.mkdir(parents=True, exist_ok=True)
        run_fetch(out, sys.argv[3] if len(sys.argv) > 3 else os.environ["GCP_PROJECT_ID"])
    elif cmd == "arms":
        run_arms(sys.argv[2], Path(sys.argv[3]))
    elif cmd == "ab":
        run_ab(sys.argv[2], Path(sys.argv[3]), sys.argv[4:])
        summarize_ab(Path(sys.argv[3]))
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
