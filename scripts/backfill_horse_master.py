#!/usr/bin/env python3
"""
raw.horse_master のバックフィルスクリプト（Issue #478）

GCS の Jrdb/ には UKC（馬基本データ）が直近分しかなく、raw.load_history の UKC も UKC240106 以降しかない。
2023年以前に引退した馬はその後の UKC に出てこないため、raw.horse_master に入っておらず、
2016〜2023年の出走の 2〜4割で父馬・母父馬が取れなかった。
取得済みの UKC（ローカル downloaded_files/Jrdb と GCS Jrdb/）を読み直し、**horse_master にない馬だけ** INSERT する。

既存の行は更新しない。既存の行は 2024年以降の UKC（＝読み直すファイルより新しいか同じ版）から入っているため。
通常の再ロード（load_files_batch）は使わない。古いファイルから順に MERGE UPSERT すると、
ファイル数（1,000件超）だけ MERGE が走るうえ、ロード途中は既存馬の行が古い版で上書きされた状態になる。

手順:
  1. UKC をファイル名（日付）順に読み、馬ごとに最新ファイルの1行を残す（JRDBParser.parse_ukc_line）
  2. raw.horse_master にない horse_id だけを残す
  3. 初回のみ raw.horse_master / raw.pedigree をバックアップテーブルへコピー
  4. 一時テーブルへロード（WRITE_TRUNCATE）→ MERGE（WHEN NOT MATCHED THEN INSERT のみ）
  5. raw.pedigree を再構築（dam_id を名前で解決し直す）
  6. 出走年別に horse_master にない馬の割合を表示する

使用方法:
    # 追加対象の頭数と出走年別の欠損率（現状）を確認のみ
    .venv/bin/python scripts/backfill_horse_master.py --dry-run

    # 実行
    .venv/bin/python scripts/backfill_horse_master.py

    # ロールバック（テーブルごと復元する）
    bq cp -f <PROJECT_ID>:raw.horse_master_backup_issue478 <PROJECT_ID>:raw.horse_master
    bq cp -f <PROJECT_ID>:raw.pedigree_backup_issue478 <PROJECT_ID>:raw.pedigree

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
from src.automation.pipeline.full_load_pipeline import rebuild_pedigree_table  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

TABLE = "horse_master"
STAGING_TABLE = "_horse_master_backfill_issue478"
BACKUP_SUFFIX = "_backup_issue478"
DEFAULT_LOCAL_DIR = PROJECT_ROOT / "downloaded_files" / "Jrdb"
UKC_NAME = re.compile(r"^UKC(\d{6})\.csv$")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="raw.horse_master にない馬を取得済み UKC からバックフィルする")
    parser.add_argument("--project-id", default=None, help="GCP プロジェクト ID（省略時は GCP_PROJECT_ID）")
    parser.add_argument("--local-dir", default=str(DEFAULT_LOCAL_DIR), help="UKC*.csv を置いたローカルのディレクトリ")
    parser.add_argument(
        "--gcs-prefix",
        default=None,
        help="UKC を置いた GCS のプレフィックス（省略時は gs://<PROJECT_ID>-keiba-raw-data/Jrdb/。'' で GCS を読まない）",
    )
    parser.add_argument("--dry-run", action="store_true", help="追加対象の頭数と現状の欠損率の表示のみ行う")
    return parser.parse_args(argv)


def iter_ukc_files(local_dir: Path | None, gcs_prefix: str | None) -> Iterator[tuple[str, str]]:
    """(ファイル名, 中身) を返す。同じファイル名がローカルと GCS の両方にあれば GCS を使う。"""
    files: dict[str, object] = {}
    if local_dir and local_dir.is_dir():
        for f in local_dir.glob("UKC*.csv"):
            if UKC_NAME.match(f.name):
                files[f.name] = f
    if gcs_prefix:
        bucket_name, _, prefix = gcs_prefix.removeprefix("gs://").partition("/")
        for b in storage.Client().list_blobs(bucket_name, prefix=prefix):
            name = b.name.rsplit("/", 1)[-1]
            if UKC_NAME.match(name):
                files[name] = b
    logger.info(f"UKC ファイル: {len(files)} 件")
    # ファイル名の yymmdd は 2016〜2026 年のみで 2000 年代なので、名前順 = 日付順
    for name in sorted(files):
        src = files[name]
        raw = src.read_bytes() if isinstance(src, Path) else src.download_as_bytes()
        yield name, raw.decode("utf-8", errors="replace")


def collect_latest(files: Iterable[tuple[str, str]]) -> dict[str, dict]:
    """馬ごとに、日付が最も新しいファイルの行を残す（files は名前＝日付の昇順で渡す）。"""
    latest: dict[str, dict] = {}
    for _, content in files:
        for rec in JRDBParser.parse_file(content, "UKC"):
            if rec and rec.get("horse_id"):
                latest[rec["horse_id"]] = rec
    return latest


def select_missing(latest: dict[str, dict], existing_ids: set[str]) -> list[dict]:
    """horse_master にない馬の行だけを horse_id 順に返す。"""
    return [latest[h] for h in sorted(latest) if h not in existing_ids]


def build_merge_query(table_ref: str, staging_ref: str, columns: list[str]) -> str:
    """既存の行には触れず、ない馬だけを INSERT する MERGE 文。"""
    cols = ", ".join(columns)
    vals = ", ".join(f"S.{c}" for c in columns)
    return (
        f"MERGE `{table_ref}` T\n"
        f"USING `{staging_ref}` S\n"
        f"ON T.horse_id = S.horse_id\n"
        f"WHEN NOT MATCHED THEN\n"
        f"  INSERT ({cols}) VALUES ({vals})"
    )


def coverage_query(project_id: str) -> str:
    """出走年別に、horse_master にない馬（出走単位）の割合を返すクエリ。"""
    return f"""
    select
      extract(year from r.race_date) as year,
      count(*) as runs,
      countif(h.horse_id is null) as missing,
      round(countif(h.horse_id is null) / count(*) * 100, 1) as missing_pct,
      countif(h.horse_id is not null and h.sire_name is null) as sire_null
    from `{project_id}.raw.race_results` r
    left join (select horse_id, sire_name from `{project_id}.raw.horse_master`
               qualify row_number() over (partition by horse_id order by data_date desc) = 1) h
      using (horse_id)
    group by year
    order by year
    """


def show_coverage(client: bigquery.Client, project_id: str, label: str) -> None:
    logger.info(f"出走年別の horse_master 欠損率（{label}）")
    for r in client.query(coverage_query(project_id)).result():
        logger.info(
            f"  {r.year}: 出走 {r.runs:>6} / 馬なし {r.missing:>6} ({r.missing_pct:>5}%) / 父馬NULL {r.sire_null}"
        )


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
    gcs_prefix = f"gs://{project_id}-keiba-raw-data/Jrdb/" if args.gcs_prefix is None else args.gcs_prefix
    logging.getLogger("src.automation.data.jrdb_parser").setLevel(logging.ERROR)

    client = bigquery.Client(project=project_id)
    table_ref = f"{project_id}.raw.{TABLE}"
    show_coverage(client, project_id, "実行前")

    latest = collect_latest(iter_ukc_files(Path(args.local_dir), gcs_prefix or None))
    existing = {r.horse_id for r in client.query(f"select distinct horse_id from `{table_ref}`").result()}
    rows = select_missing(latest, existing)
    logger.info(f"UKC の馬: {len(latest)} 頭 / horse_master の馬: {len(existing)} 頭 / 追加対象: {len(rows)} 頭")
    if args.dry_run or not rows:
        return 0

    for t in (TABLE, "pedigree"):
        backup_once(client, project_id, t)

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

    stats = rebuild_pedigree_table(project_id)
    logger.info(f"raw.pedigree 再構築: {stats}")
    show_coverage(client, project_id, "実行後")
    return 0


if __name__ == "__main__":
    sys.exit(main())
