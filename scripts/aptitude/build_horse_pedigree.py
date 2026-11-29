"""UKC（馬基本データ）を読み直し、aptitude.horse_pedigree に保存する（Issue #474）。

raw.horse_master は 2023 年以前の UKC がほとんどロードされておらず、2016〜2023 年の出走の 30〜44% で
父馬・母父馬が取れない（別 Issue）。本番テーブルには触れず、分析用に取得済みファイルから作り直す。
解析は本番と同じ JRDBParser.parse_ukc_line を使う。

使い方:
    .venv/bin/python scripts/aptitude/build_horse_pedigree.py --project-id <PROJECT_ID> \
        --local-dir ../keiba_prediction/downloaded_files/Jrdb \
        --gcs-prefix gs://<PROJECT_ID>-keiba-raw-data/Jrdb/
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

import pandas as pd
from google.cloud import bigquery

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from jrdb_files import iter_files  # noqa: E402
from src.automation.data.jrdb_parser import JRDBParser  # noqa: E402

logger = logging.getLogger(__name__)

TABLE = "aptitude.horse_pedigree"
COLUMNS = [
    "horse_id",
    "horse_name",
    "sex_code",
    "birth_date",
    "sire_name",
    "dam_name",
    "broodmare_sire_name",
    "sire_line_code",
    "broodmare_sire_line_code",
]


def collect(local_dir: Path | None, gcs_prefix: str | None) -> pd.DataFrame:
    latest: dict[str, dict] = {}
    for _, content in iter_files(local_dir, gcs_prefix, "UKC"):
        for rec in JRDBParser.parse_file(content.decode("utf-8", errors="replace"), "UKC"):
            if rec.get("horse_id"):
                latest[rec["horse_id"]] = rec  # ファイル名（日付）順なので後勝ち = 最新
    df = pd.DataFrame(latest.values())
    df = df[[c for c in COLUMNS if c in df.columns]].copy()
    if "birth_date" in df.columns:
        df["birth_date"] = pd.to_datetime(df["birth_date"], errors="coerce").dt.date
    return df


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("src.automation.data.jrdb_parser").setLevel(logging.ERROR)
    p = argparse.ArgumentParser()
    p.add_argument("--project-id", required=True)
    p.add_argument("--local-dir", type=Path)
    p.add_argument("--gcs-prefix")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()

    df = collect(args.local_dir, args.gcs_prefix)
    logger.info("horses: %d / columns: %s", len(df), list(df.columns))
    logger.info("null rate:\n%s", df.isna().mean().round(3).to_string())
    if args.dry_run:
        return
    client = bigquery.Client(project=args.project_id)
    client.load_table_from_dataframe(
        df,
        f"{args.project_id}.{TABLE}",
        job_config=bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE"),
    ).result()
    logger.info("loaded %d rows into %s", len(df), TABLE)


if __name__ == "__main__":
    main()
