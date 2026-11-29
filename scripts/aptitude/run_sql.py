"""aptitude データセットの中間テーブルを作る（Issue #473〜）。

本番テーブル（raw / features / predictions）には書き込まない。出力先は aptitude データセットに限定する。

使い方:
    .venv/bin/python scripts/aptitude/run_sql.py --project-id <PROJECT_ID> course_master race_profile
    .venv/bin/python scripts/aptitude/run_sql.py --project-id <PROJECT_ID> --dry-run race_profile
    .venv/bin/python scripts/aptitude/run_sql.py --project-id <PROJECT_ID> --end-date 2026-04-30 entry_residual
"""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

import pandas as pd
from google.cloud import bigquery

logger = logging.getLogger(__name__)

ROOT = Path(__file__).resolve().parents[2]
SQL_DIR = Path(__file__).resolve().parent / "sql"
DATASET = "aptitude"


def load_course_master(client: bigquery.Client, project_id: str) -> int:
    df = pd.read_csv(ROOT / "config" / "course_master.csv", dtype={"venue_code": str})
    job = client.load_table_from_dataframe(
        df,
        f"{project_id}.{DATASET}.course_master",
        job_config=bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE"),
    )
    job.result()
    return len(df)


def run_sql(client: bigquery.Client, project_id: str, name: str, dry_run: bool, end_date: str) -> None:
    sql = (SQL_DIR / f"{name}.sql").read_text().replace("{project_id}", project_id).replace("{end_date}", end_date)
    dest = f"{project_id}.{DATASET}.{name}"
    config = bigquery.QueryJobConfig(
        destination=None if dry_run else dest,
        write_disposition="WRITE_TRUNCATE",
        dry_run=dry_run,
    )
    job = client.query(sql, job_config=config)
    if dry_run:
        logger.info("%s: dry run OK (%.2f GB)", name, job.total_bytes_processed / 1e9)
        return
    job.result()
    table = client.get_table(dest)
    logger.info("%s: %d rows -> %s", name, table.num_rows, dest)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--project-id", required=True)
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--end-date", default="2026-04-30", help="集計に使う最終日（entry_residual など）")
    p.add_argument("targets", nargs="+", help="course_master または sql/ 以下のファイル名（拡張子なし）")
    args = p.parse_args()

    client = bigquery.Client(project=args.project_id)
    for name in args.targets:
        if name == "course_master":
            if not args.dry_run:
                logger.info("course_master: %d rows", load_course_master(client, args.project_id))
            continue
        run_sql(client, args.project_id, name, args.dry_run, args.end_date)


if __name__ == "__main__":
    main()
