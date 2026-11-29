"""BAA（番組データ）から内外回りコードを取り出し、aptitude.race_inner_outer に保存する（Issue #473）。

raw.race_info には内外回りの列がない（パーサーは読むが保存していない）。
既存のパーサーとテーブルに手を入れずに済むよう、BAA ファイルを直接読んで別テーブルに書き出す。

BAA の固定長レイアウト（jrdb_parser.parse_baa_line と同じ位置）:
    [0:8]   レースキー（= race_id）
    [8:16]  日付 YYYYMMDD
    [20:24] 距離
    [24]    芝ダ障害コード（1:芝 2:ダ 3:障害）
    [26]    内外（1:通常(内) 2:外 3:直ダ 9:他）

使い方:
    .venv/bin/python scripts/aptitude/build_race_inner_outer.py \
        --local-dir ../keiba_prediction/downloaded_files/Baa \
        --gcs-prefix gs://<PROJECT_ID>-keiba-raw-data/Baa/ \
        --project-id <PROJECT_ID>
"""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

import sys

import pandas as pd
from google.cloud import bigquery

sys.path.insert(0, str(Path(__file__).resolve().parent))
from jrdb_files import iter_files  # noqa: E402

logger = logging.getLogger(__name__)

INNER_OUTER_MAP = {"1": "inner", "2": "outer", "3": "straight_dirt", "9": "other"}
TABLE = "aptitude.race_inner_outer"


def parse_baa_text(text: str) -> list[dict]:
    """BAA テキストを1行ずつ読み、race_id と内外コードを返す。"""
    rows = []
    for line in text.splitlines():
        if len(line) < 27:
            continue
        race_id = line[0:8].strip()
        code = line[26:27].strip()
        if not race_id.isdigit():
            continue
        rows.append(
            {
                "race_id": race_id,
                "race_date": pd.to_datetime(line[8:16], format="%Y%m%d", errors="coerce"),
                "inner_outer_code": code or None,
                "inner_outer": INNER_OUTER_MAP.get(code),
            }
        )
    return rows


def _decode(raw: bytes) -> str:
    # 先頭27バイトは ASCII なので、どの符号化で読んでも位置は変わらない
    return raw.decode("cp932", errors="replace")


def collect(local_dir: Path | None, gcs_prefix: str | None) -> pd.DataFrame:
    rows: list[dict] = []
    for _, content in iter_files(local_dir, gcs_prefix, "BAA"):
        rows.extend(parse_baa_text(_decode(content)))
    df = pd.DataFrame(rows)
    # 同じレースが複数ファイルにある場合は後のもの（GCS = 新しい取得）を採用
    df = df.drop_duplicates("race_id", keep="last").reset_index(drop=True)
    df["race_date"] = df["race_date"].dt.date
    return df


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--project-id", required=True)
    p.add_argument("--local-dir", type=Path)
    p.add_argument("--gcs-prefix")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()

    df = collect(args.local_dir, args.gcs_prefix)
    logger.info("races: %d, range %s..%s", len(df), df["race_date"].min(), df["race_date"].max())
    logger.info("inner_outer counts:\n%s", df["inner_outer"].value_counts(dropna=False).to_string())
    if args.dry_run:
        return
    client = bigquery.Client(project=args.project_id)
    job = client.load_table_from_dataframe(
        df,
        f"{args.project_id}.{TABLE}",
        job_config=bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE"),
    )
    job.result()
    logger.info("loaded %d rows into %s", len(df), TABLE)


if __name__ == "__main__":
    main()
