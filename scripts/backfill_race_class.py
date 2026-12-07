#!/usr/bin/env python3
"""
raw.race_info の race_class バックフィルスクリプト（Issue #470）

パーサーがグレードコード 5（特別）を 'Listed' に変換していたため、条件戦の特別競走（1勝〜3勝クラス）の
race_class が 'Listed' になり、クラス情報が消えていた。BAA/BAB/BAC を再パースして
**race_class / grade_code / is_special_race の列だけを UPDATE** する。
あわせて raw.race_results.grade（SEC のグレード。同じ誤変換）を、同じレースのグレードコードから更新する。
通常の再ロード（MERGE UPSERT）は全列を上書きし、raw.load_history の成功済みファイルはスキップされるため使わない。

手順:
  1. 対象期間の開催日・レースを raw.race_info から取得し、各日の BAA/BAB/BAC を GCS（優先）→ ローカルの順に、
     対象レースが揃うまで読む（揃わなかったレースは警告して終了コード1）
  2. (race_id, race_class, grade_code, is_special_race) を一時テーブルへロード（WRITE_TRUNCATE）
  3. 初回のみ raw.race_info / raw.race_results をバックアップテーブルへコピー
  4. raw.race_info に grade_code / is_special_race 列を追加（既にあれば何もしない）
  5. race_info の3列と race_results.grade のみ UPDATE
  6. バックアップと突合し、対象外の列に差分がないこと、race_class が条件コードと一致することを検証

使用方法:
    # 対象と BAA ソースの有無を確認のみ
    .venv/bin/python scripts/backfill_race_class.py --start-date 2025-01-01 --end-date 2025-01-31 --dry-run

    # 1ヶ月分で実行 → 検証、問題なければ全期間
    .venv/bin/python scripts/backfill_race_class.py --start-date 2025-01-01 --end-date 2025-01-31
    .venv/bin/python scripts/backfill_race_class.py --start-date 2016-01-01 --end-date 2026-12-31

    # ロールバック（テーブルごと復元する）
    bq cp -f <PROJECT_ID>:raw.race_info_backup_issue470 <PROJECT_ID>:raw.race_info
    bq cp -f <PROJECT_ID>:raw.race_results_backup_issue470 <PROJECT_ID>:raw.race_results

環境変数: GCP_PROJECT_ID（.env から読み込み）
"""

import argparse
import logging
import sys
from datetime import date
from pathlib import Path

from dotenv import load_dotenv
from google.api_core.exceptions import NotFound
from google.cloud import bigquery

# プロジェクトルートをパスに追加
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from src.automation.data.jrdb_parser import JRDBParser  # noqa: E402
from src.automation.data.load_to_bq import create_loader_from_env  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

RACE_INFO, RACE_RESULTS = "race_info", "race_results"
STAGING_TABLE = "_race_class_backfill_issue470"
BACKUP_SUFFIX = "_backup_issue470"
# 更新する列（突合ではこれ以外の列がバックアップと一致することを確認する）
RACE_INFO_COLUMNS = ("race_class", "grade_code", "is_special_race")
RACE_RESULTS_COLUMNS = ("grade",)
# (GCS/ローカルのフォルダ, データタイプ)。いずれも parse_baa_line で同じ位置にグレード・条件コードを持つ
BA_SOURCES = [("Baa", "BAA"), ("Jrdb", "BAB"), ("Jrdb", "BAC")]
DEFAULT_LOCAL_DIR = PROJECT_ROOT / "downloaded_files"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="raw.race_info の race_class をバックフィルする")
    parser.add_argument("--start-date", required=True, help="対象開始日（YYYY-MM-DD）")
    parser.add_argument("--end-date", required=True, help="対象終了日（YYYY-MM-DD）")
    parser.add_argument("--dry-run", action="store_true", help="対象日と BAA ソースの網羅状況の表示のみ行う")
    parser.add_argument(
        "--local-dir", default=str(DEFAULT_LOCAL_DIR), help="ローカルのダウンロード先ルート（Baa/, Jrdb/ を含む）"
    )
    parser.add_argument(
        "--backup-suffix", default=BACKUP_SUFFIX,
        help=f"バックアップ表の接尾辞（既定 {BACKUP_SUFFIX}）。既存のバックアップを消さずに別名で取り直すときに指定する。"
             "既存のバックアップがあるとそれを使い、作成後に読み込んだ行まで突合の差分になるため",
    )
    args = parser.parse_args(argv)
    try:
        args.start_date = date.fromisoformat(args.start_date)
        args.end_date = date.fromisoformat(args.end_date)
    except ValueError as e:
        parser.error(f"日付形式が不正です（YYYY-MM-DD）: {e}")
    if args.start_date > args.end_date:
        parser.error("--start-date が --end-date より後です")
    return args


def extract_race_class_rows(content: str, data_type: str, race_ids: set[str] | None = None) -> list[dict]:
    """BAA 系ファイル内容から (race_id, race_class, grade_code, is_special_race) を抽出する"""
    rows = []
    for record in JRDBParser.parse_file(content, data_type):
        if race_ids is not None and record["race_id"] not in race_ids:
            continue
        rows.append({"race_id": record["race_id"], **{c: record[c] for c in RACE_INFO_COLUMNS}})
    return rows


def iter_ba_contents(bucket, local_dir: Path, yymmdd: str):
    """開催日の BAA/BAB/BAC 内容を GCS（優先）→ ローカルの順に yield する。要素は (内容, データタイプ, ソース表記)"""
    for folder, data_type in BA_SOURCES:
        blob = bucket.blob(f"{folder}/{data_type}{yymmdd}.csv")
        if blob.exists():
            yield blob.download_as_bytes().decode("utf-8"), data_type, f"gs://{bucket.name}/{blob.name}"
        local_path = local_dir / folder / f"{data_type}{yymmdd}.csv"
        if local_path.exists():
            yield local_path.read_text(encoding="utf-8"), data_type, str(local_path)


def collect_day_rows(sources, race_ids: set[str]) -> tuple[list[dict], set[str]]:
    """対象レースが揃うまでソースを順に読み、(抽出行, どのソースにもなかったレース) を返す"""
    rows: list[dict] = []
    remaining = set(race_ids)
    for content, data_type, source in sources:
        found = extract_race_class_rows(content, data_type, remaining)
        logger.debug(f"{source}: {len(found)}行")
        rows.extend(found)
        remaining -= {r["race_id"] for r in found}
        if not remaining:
            break
    return rows, remaining


def build_add_columns_sql(table: str) -> str:
    """race_info に grade_code / is_special_race 列を追加する DDL（既存なら何もしない）"""
    return f"""
        ALTER TABLE `{table}`
          ADD COLUMN IF NOT EXISTS grade_code STRING,
          ADD COLUMN IF NOT EXISTS is_special_race BOOL
    """


def build_update_race_info_sql(table: str, staging: str) -> str:
    """race_info の race_class / grade_code / is_special_race だけを更新する UPDATE 文"""
    return f"""
        UPDATE `{table}` t
        SET race_class = s.race_class, grade_code = s.grade_code, is_special_race = s.is_special_race
        FROM `{staging}` s
        WHERE t.race_id = s.race_id
    """


def build_update_race_results_sql(table: str, staging: str) -> str:
    """race_results.grade を同じレースのグレードコードから更新する UPDATE 文（parse_sec_line と同じ対応）"""
    cases = " ".join(f"WHEN '{code}' THEN '{label}'" for code, label in JRDBParser.GRADE_LABEL_MAP.items())
    return f"""
        UPDATE `{table}` t
        SET grade = CASE s.grade_code {cases} ELSE NULL END
        FROM `{staging}` s
        WHERE t.race_id = s.race_id
    """


def build_verify_sql(table: str, backup: str, keys: list[str], compare_columns: list[str]) -> str:
    """compare_columns（更新対象外の列）がバックアップと一致しない行数などを数える SELECT 文"""
    key_list = ", ".join(keys)
    cols = ", ".join(compare_columns)
    return f"""
        WITH cur AS (
          SELECT {key_list}, TO_JSON_STRING(STRUCT({cols})) AS row_json FROM `{table}`
        ),
        bak AS (
          SELECT {key_list}, TO_JSON_STRING(STRUCT({cols})) AS row_json FROM `{backup}`
        )
        SELECT
          COUNTIF(cur.{keys[0]} IS NOT NULL AND bak.{keys[0]} IS NOT NULL
                  AND cur.row_json != bak.row_json) AS n_changed,
          COUNTIF(bak.{keys[0]} IS NULL) AS n_only_current,
          COUNTIF(cur.{keys[0]} IS NULL) AS n_only_backup
        FROM cur FULL OUTER JOIN bak USING ({key_list})
    """


def build_consistency_sql(race_info: str, race_results: str) -> str:
    """race_class と条件コード（race_results.race_condition）の不一致レース数を数える SELECT 文"""
    return f"""
        WITH cond AS (
          SELECT race_id, ANY_VALUE(race_condition) AS race_condition
          FROM `{race_results}` WHERE race_condition IS NOT NULL GROUP BY race_id
        )
        SELECT
          COUNTIF(r.race_class = 'Listed' AND c.race_condition != 'OP') AS n_listed_not_open,
          COUNTIF(r.race_class NOT IN ('G1', 'G2', 'G3', 'Listed', 'Open')
                  AND r.race_class != c.race_condition) AS n_class_mismatch,
          COUNTIF(r.grade_code IS NULL AND r.is_special_race IS NULL) AS n_not_backfilled
        FROM `{race_info}` r JOIN cond c USING (race_id)
    """


def ensure_backup(client: bigquery.Client, table: str, backup: str) -> None:
    """初回のみバックアップ（2回目以降の段階実行でも最初の状態と突合できるよう上書きしない）"""
    try:
        client.get_table(backup)
        logger.info(f"バックアップ既存: {backup}")
    except NotFound:
        client.copy_table(table, backup).result()
        logger.info(f"バックアップ作成: {backup}")


def verify_unchanged(client: bigquery.Client, table: str, backup: str, keys: list[str], updated: tuple) -> bool:
    """更新対象外の列がバックアップと一致するかを確認する（バックアップにない新列は比較しない）"""
    compare = [
        f.name for f in client.get_table(backup).schema if f.name not in updated and f.name not in keys
    ]
    v = next(iter(client.query(build_verify_sql(table, backup, keys, compare)).result()))
    logger.info(
        f"突合 {table}（{', '.join(updated)} 以外の {len(compare)}列）: 変化={v.n_changed} / "
        f"現行のみ={v.n_only_current} / バックアップのみ={v.n_only_backup}"
    )
    return not (v.n_changed or v.n_only_backup)


def main(argv: list[str] | None = None) -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    args = parse_args(argv)

    loader = create_loader_from_env()
    if loader is None:
        return 1
    client = loader.bq_client
    dataset = f"{loader.project_id}.{loader.dataset_id}"
    race_info, race_results, staging = (f"{dataset}.{n}" for n in (RACE_INFO, RACE_RESULTS, STAGING_TABLE))
    query_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("start_date", "DATE", args.start_date),
            bigquery.ScalarQueryParameter("end_date", "DATE", args.end_date),
        ]
    )

    races_by_date: dict[date, set[str]] = {}
    for row in client.query(
        f"SELECT DISTINCT race_date, race_id FROM `{race_info}` WHERE race_date BETWEEN @start_date AND @end_date",
        job_config=query_config,
    ).result():
        races_by_date.setdefault(row.race_date, set()).add(row.race_id)
    logger.info(f"対象開催日: {len(races_by_date)}日 ({args.start_date} 〜 {args.end_date})")

    bucket = loader.storage_client.bucket(loader.bucket_name)
    local_dir = Path(args.local_dir)
    rows_by_race: dict[str, dict] = {}
    missing: dict[str, int] = {}
    for race_date in sorted(races_by_date):
        day_rows, missing_races = collect_day_rows(
            iter_ba_contents(bucket, local_dir, race_date.strftime("%y%m%d")), races_by_date[race_date]
        )
        if missing_races:
            missing[race_date.isoformat()] = len(missing_races)
        # UPDATE ... FROM は1行に複数のソース行が一致するとエラーになるため、race_id で一意化する
        for r in day_rows:
            rows_by_race[r["race_id"]] = r

    if missing:
        logger.warning(f"BAA ソースにないレースがある開催日（{{日付: レース数}}、旧値のまま）: {missing}")
    rows = list(rows_by_race.values())
    n_special = sum(r["is_special_race"] for r in rows)
    logger.info(f"抽出レース数: {len(rows)}（特別競走 {n_special}）")
    if args.dry_run or not rows:
        return 1 if missing else 0

    client.load_table_from_json(
        rows,
        staging,
        job_config=bigquery.LoadJobConfig(
            schema=[
                bigquery.SchemaField("race_id", "STRING"),
                bigquery.SchemaField("race_class", "STRING"),
                bigquery.SchemaField("grade_code", "STRING"),
                bigquery.SchemaField("is_special_race", "BOOL"),
            ],
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        ),
    ).result()

    ensure_backup(client, race_info, race_info + args.backup_suffix)
    ensure_backup(client, race_results, race_results + args.backup_suffix)
    client.query(build_add_columns_sql(race_info)).result()

    for sql in (build_update_race_info_sql(race_info, staging), build_update_race_results_sql(race_results, staging)):
        job = client.query(sql)
        job.result()
        logger.info(f"UPDATE 行数: {job.num_dml_affected_rows}")
    client.delete_table(staging, not_found_ok=True)

    ok = verify_unchanged(client, race_info, race_info + args.backup_suffix, ["race_id"], RACE_INFO_COLUMNS)
    ok &= verify_unchanged(
        client, race_results, race_results + args.backup_suffix, ["race_id", "horse_number"], RACE_RESULTS_COLUMNS
    )
    c = next(iter(client.query(build_consistency_sql(race_info, race_results)).result()))
    logger.info(
        f"条件コードとの整合（全期間）: Listed なのに条件がOP以外={c.n_listed_not_open} / "
        f"クラス≠条件コード={c.n_class_mismatch} / 未バックフィル={c.n_not_backfilled}"
    )
    if not ok:
        logger.error("対象外の列に差分があります。バックアップからの復元を検討してください")
        return 1
    return 1 if missing else 0


if __name__ == "__main__":
    sys.exit(main())
