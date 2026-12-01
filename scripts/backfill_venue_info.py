#!/usr/bin/env python3
"""
raw.venue_info（KAA・開催データ）のバックフィルスクリプト（Issue #495）

2016-01〜10・2019-05〜12・2022-04〜07・2025-06〜11 の KAA が raw.load_history に載らないまま
ロードされておらず、馬場差（turf_bias / dirt_bias / straight_bias_* など）がその期間だけ NULL だった。
取得済みの KAA（ローカル downloaded_files/Jrdb・downloaded_files/Kaa と GCS の Kaa/・Jrdb/）を読み直し、
**venue_info に（場, 開催日）が1行もない開催日だけ** INSERT する。

- 既存の行は更新しない（ロード済みの行とローカルの値は一致を確認済み）
- データ区分（data_category）は既存行と同じ前日版（4）だけを入れる。適性TE（#437）で前日版のみ可としたため
- 行は（開催ID, 開催日, データ区分）で区別する。順延（例: 2020-03-29→31 の中山）では開催IDが同じで開催日が違う
  KAA が出るため。順延前の日も race_info に残っていればその日の行として入る（features 側は場・開催日で JOIN する）
- 同じ（開催ID, 開催日, データ区分）でファイルごとに内容が食い違う行は入れずに警告する（取得時期の違う版）
- 通常の再ロード（load_files_batch）は使わない。ファイル数（2,000件超）だけ MERGE が走るため

手順:
  1. KAA をすべて読み、（開催ID, 開催日, データ区分）ごとに1行にまとめる（JRDBParser.parse_file）
  2. データ区分4で、venue_info に（場, 開催日）がない行だけを残す
  3. 初回のみ raw.venue_info をバックアップテーブルへコピー
  4. 一時テーブルへロード（WRITE_TRUNCATE）→ MERGE（WHEN NOT MATCHED THEN INSERT のみ）
  5. 年月別に、race_info の開催日×場のうち venue_info にない数を表示する

使用方法:
    # 追加対象の件数と年月別の欠け（現状）を確認のみ
    .venv/bin/python scripts/backfill_venue_info.py --dry-run

    # 実行
    .venv/bin/python scripts/backfill_venue_info.py

    # ロールバック（テーブルごと復元する）
    bq cp -f <PROJECT_ID>:raw.venue_info_backup_issue495 <PROJECT_ID>:raw.venue_info

環境変数: GCP_PROJECT_ID（.env から読み込み）
"""

import argparse
import logging
import os
import re
import sys
from collections.abc import Iterable, Iterator
from pathlib import Path

from dotenv import load_dotenv
from google.api_core.exceptions import NotFound
from google.cloud import bigquery, storage

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from src.automation.data.jrdb_parser import JRDBParser  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

TABLE = "venue_info"
STAGING_TABLE = "_venue_info_backfill_issue495"
BACKUP_SUFFIX = "_backup_issue495"
DAY_BEFORE_CATEGORY = 4  # KAA のデータ区分 4 = 前日
DEFAULT_LOCAL_DIRS = [PROJECT_ROOT / "downloaded_files" / "Jrdb", PROJECT_ROOT / "downloaded_files" / "Kaa"]
DEFAULT_GCS_SUBDIRS = ["Kaa/", "Jrdb/"]
KAA_NAME = re.compile(r"^KAA\d{6}\.csv$")
VOLATILE_COLUMNS = {"created_at", "updated_at"}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="raw.venue_info にない開催日を取得済み KAA からバックフィルする")
    parser.add_argument("--project-id", default=None, help="GCP プロジェクト ID（省略時は GCP_PROJECT_ID）")
    parser.add_argument(
        "--local-dir",
        action="append",
        default=None,
        help="KAA*.csv を置いたローカルのディレクトリ（複数指定可。省略時は downloaded_files/Jrdb と downloaded_files/Kaa）",
    )
    parser.add_argument(
        "--gcs-prefix",
        action="append",
        default=None,
        help="KAA を置いた GCS のプレフィックス（複数指定可。省略時は gs://<PROJECT_ID>-keiba-raw-data/ の Kaa/ と Jrdb/。'' で GCS を読まない）",
    )
    parser.add_argument("--dry-run", action="store_true", help="追加対象の件数と現状の欠けの表示のみ行う")
    return parser.parse_args(argv)


def iter_kaa_files(local_dirs: Iterable[Path], gcs_prefixes: Iterable[str]) -> Iterator[tuple[str, str]]:
    """(ファイルの場所, 中身) を返す。同じファイル名が複数の場所にあれば、すべて返す（食い違いを検出するため）。"""
    sources: list[tuple[str, object]] = []
    for d in local_dirs:
        if d.is_dir():
            sources += [(str(f), f) for f in sorted(d.rglob("KAA*.csv")) if KAA_NAME.match(f.name)]
    for prefix in gcs_prefixes:
        bucket_name, _, path = prefix.removeprefix("gs://").partition("/")
        for b in storage.Client().list_blobs(bucket_name, prefix=path):
            if KAA_NAME.match(b.name.rsplit("/", 1)[-1]):
                sources.append((f"gs://{bucket_name}/{b.name}", b))
    logger.info(f"KAA ファイル: {len(sources)} 件")
    for loc, src in sources:
        raw = src.read_bytes() if isinstance(src, Path) else src.download_as_bytes()
        yield loc, raw.decode("utf-8", errors="replace")


def collect_records(files: Iterable[tuple[str, str]]) -> tuple[dict[tuple, dict], set[tuple]]:
    """（開催ID, 開催日, データ区分）ごとに1行にまとめる。ファイルごとに内容が食い違うキーは別に返す。"""
    records: dict[tuple, dict] = {}
    conflicts: set[tuple] = set()
    for _, content in files:
        for rec in JRDBParser.parse_file(content, "KAA"):
            if not rec or not rec.get("venue_id") or rec.get("race_date") is None:
                continue
            key = (rec["venue_id"], rec["race_date"], rec["data_category"])
            prev = records.get(key)
            if prev is None:
                records[key] = rec
            elif _content(prev) != _content(rec):
                conflicts.add(key)
    return records, conflicts


def _content(rec: dict) -> dict:
    return {k: v for k, v in rec.items() if k not in VOLATILE_COLUMNS}


def select_missing(
    records: dict[tuple, dict], conflicts: set[tuple], existing_days: set[tuple[str, str]]
) -> list[dict]:
    """前日版のうち、venue_info に（場, 開催日）がない行を開催日・場の順に返す。食い違うキーは除く。"""
    rows = [
        rec
        for key, rec in records.items()
        if key[2] == DAY_BEFORE_CATEGORY
        and key not in conflicts
        and (rec["venue_code"], str(rec["race_date"])) not in existing_days
    ]
    return sorted(rows, key=lambda r: (str(r["race_date"]), r["venue_code"]))


def build_merge_query(table_ref: str, staging_ref: str, columns: list[str]) -> str:
    """既存の行には触れず、（場, 開催日）がない行だけを INSERT する MERGE 文。"""
    cols = ", ".join(columns)
    vals = ", ".join(f"S.{c}" for c in columns)
    return (
        f"MERGE `{table_ref}` T\n"
        f"USING `{staging_ref}` S\n"
        f"ON T.venue_code = S.venue_code AND T.race_date = S.race_date\n"
        f"WHEN NOT MATCHED THEN\n"
        f"  INSERT ({cols}) VALUES ({vals})"
    )


def coverage_query(project_id: str) -> str:
    """年月別に、race_info の開催日×場のうち venue_info にない数を返すクエリ（2016年以降）。"""
    return f"""
    with days as (
      select distinct venue_code, race_date
      from `{project_id}.raw.race_info`
      where race_date >= '2016-01-01'
    ),
    v as (
      select distinct venue_code, race_date from `{project_id}.raw.venue_info`
    )
    select
      format_date('%Y-%m', d.race_date) as ym,
      count(*) as days,
      countif(v.venue_code is null) as missing
    from days d
    left join v using (venue_code, race_date)
    group by ym
    order by ym
    """


def show_coverage(client: bigquery.Client, project_id: str, label: str) -> None:
    rows = list(client.query(coverage_query(project_id)).result())
    total = sum(r.days for r in rows)
    missing = sum(r.missing for r in rows)
    logger.info(f"venue_info の欠け（{label}）: 開催日×場 {total} 件のうち {missing} 件")
    for r in rows:
        if r.missing:
            logger.info(f"  {r.ym}: {r.missing:>3} / {r.days}")


def backup_once(client: bigquery.Client, project_id: str, table: str) -> None:
    src = f"{project_id}.raw.{table}"
    dst = f"{src}{BACKUP_SUFFIX}"
    try:
        client.get_table(dst)
        logger.info(f"バックアップは既にあるため作成しない: {dst}")
    except NotFound:
        client.copy_table(src, dst).result()
        logger.info(f"バックアップ作成: {dst}")


def main(argv: list[str] | None = None) -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    args = parse_args(argv)
    project_id = args.project_id or os.environ.get("GCP_PROJECT_ID")
    if not project_id:
        logger.error("--project-id か GCP_PROJECT_ID を指定してください")
        return 1
    local_dirs = [Path(d) for d in args.local_dir] if args.local_dir else DEFAULT_LOCAL_DIRS
    if args.gcs_prefix is None:
        gcs_prefixes = [f"gs://{project_id}-keiba-raw-data/{s}" for s in DEFAULT_GCS_SUBDIRS]
    else:
        gcs_prefixes = [p for p in args.gcs_prefix if p]
    logging.getLogger("src.automation.data.jrdb_parser").setLevel(logging.ERROR)

    client = bigquery.Client(project=project_id)
    table_ref = f"{project_id}.raw.{TABLE}"
    show_coverage(client, project_id, "実行前")

    records, conflicts = collect_records(iter_kaa_files(local_dirs, gcs_prefixes))
    for key in sorted(conflicts):
        logger.warning(f"ファイルごとに内容が食い違うため入れない: venue_id={key[0]} race_date={key[1]} data_category={key[2]}")
    existing = {
        (r.venue_code, str(r.race_date))
        for r in client.query(f"select distinct venue_code, race_date from `{table_ref}`").result()
    }
    rows = select_missing(records, conflicts, existing)
    logger.info(f"KAA の行: {len(records)} 件 / venue_info の開催日×場: {len(existing)} 件 / 追加対象: {len(rows)} 件")
    if args.dry_run or not rows:
        return 0

    backup_once(client, project_id, TABLE)

    schema = client.get_table(table_ref).schema
    columns = [f.name for f in schema]
    staging_ref = f"{project_id}.raw.{STAGING_TABLE}"
    try:
        client.load_table_from_json(
            [{c: r.get(c) for c in columns} for r in rows],
            staging_ref,
            job_config=bigquery.LoadJobConfig(
                schema=schema,
                source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            ),
        ).result()
        job = client.query(build_merge_query(table_ref, staging_ref, columns))
        job.result()
        logger.info(f"INSERT: {job.num_dml_affected_rows} 行")
    finally:
        client.delete_table(staging_ref, not_found_ok=True)

    show_coverage(client, project_id, "実行後")
    return 0


if __name__ == "__main__":
    sys.exit(main())
