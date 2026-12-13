"""
LightGBM LambdaRank 推論スクリプト（LGBMRankerMulti・再学習版のアンサンブルにも対応 Issue #549）

Usage:
    python src/models/predict.py --project-id <PROJECT_ID> --model-path <MODEL_PATH>
    python src/models/predict.py --project-id <PROJECT_ID> --model-path <MODEL_PATH> --execution-date 2026-02-15
    python src/models/predict.py --project-id <PROJECT_ID> --model-path <MODEL_PATH> --save-to-bq
"""



import argparse
import datetime
import logging
import os
import tempfile
from pathlib import Path


import numpy as np
import pandas as pd
import yaml
from google.cloud import bigquery, storage

from src.ml.features.feature_pipeline import FeaturePipeline
# normalize_win_place_prob / _water_fill は calibration.py に移管（Issue #414）。
# 後方互換のため src.models.predict からも参照できるよう re-export する。
from src.models.calibration import (  # noqa: F401
    _water_fill,
    apply_isotonic_calibration,
    apply_model_calibration,
    normalize_win_place_prob,
)
from src.models.ensemble import load_rankers, predict_ensemble
from src.models.lgbm_ranker_multi import LGBMRankerMulti
from src.models.train import (
    CONFIG_PATH,
    build_feature_matrix,
    compute_week_boundaries,
    load_config,
)

logger = logging.getLogger(__name__)

VENUE_MAP = {
    "01": "札幌", "02": "函館", "03": "福島", "04": "新潟", "05": "東京",
    "06": "中山", "07": "中京", "08": "京都", "09": "阪神", "10": "小倉",
}


_WINDOW_BUFFER_DAYS = 365 * 3  # ウィンドウ関数（finish_time_normalized等）に必要な過去データ期間


def _try_fetch_from_training_data(
    project_id: str,
    target_dates: list[datetime.date],
) -> pd.DataFrame:
    """features.training_data から対象日のデータを読む（高速パス）"""
    client = bigquery.Client(project=project_id)
    dates_str = ", ".join(f"DATE '{d.isoformat()}'" for d in target_dates)
    query = f"""
    SELECT *
    FROM `{project_id}.features.training_data`
    WHERE race_date IN ({dates_str})
    """
    try:
        df = client.query(query).to_dataframe()
        if len(df) > 0:
            df["race_date"] = pd.to_datetime(df["race_date"]).dt.date
            df = df.sort_values(["race_date", "race_id", "horse_number"]).reset_index(drop=True)
        return df
    except Exception as e:
        logger.warning(f"features.training_data からの取得失敗: {e}")
        return pd.DataFrame()


def fetch_prediction_data(
    project_id: str,
    target_dates: list[datetime.date],
    force_sql: bool = False,
) -> pd.DataFrame:
    """
    推論対象データを取得する

    デフォルトでは features.training_data テーブルから直接読み込む（数秒）。
    対象日のデータが存在しない場合（未来日等）のみ、feature_query_raw.sql を
    実行するフォールバックパスを使用する。

    force_sql=True を指定した場合は常にfull SQLを実行する（最新SQL変更を
    features.training_data 再生成前に反映したい場合に使用）。

    NOTE: full SQL実行時は _WINDOW_BUFFER_DAYS 分の過去データを含んで実行し、
    ウィンドウ関数（finish_time_normalized 等）が正しく計算されるようにする。

    Args:
        project_id: GCPプロジェクトID
        target_dates: 推論対象日のリスト
        force_sql: True の場合は training_data を参照せず full SQL を実行する

    Returns:
        推論対象データのDataFrame
    """
    pipeline = FeaturePipeline(project_id)
    client = bigquery.Client(project=project_id)

    if not force_sql:
        # パス1: features.training_data キャッシュ（最速）
        df = _try_fetch_from_training_data(project_id, target_dates)
        if len(df) > 0:
            fetched_dates = set(df["race_date"].unique())
            missing = {d for d in target_dates if d not in fetched_dates}
            if not missing:
                logger.info(f"features.training_data からキャッシュ取得: {len(df)} rows")
                return df
            logger.info(f"training_data に存在しない日付: {missing}")
        else:
            missing = set(target_dates)

        # パス2: entity_te_daily 軽量クエリ（当日予測向け、数分で完了）
        te_dates = [d for d in missing if pipeline.has_entity_te_for_date(d.isoformat())]
        no_te_dates = [d for d in missing if d not in te_dates]

        dfs = [df] if len(df) > 0 else []
        for d in sorted(te_dates):
            logger.info(f"entity_te_daily 軽量クエリ実行: {d}")
            sql = pipeline.generate_predict_query(d.isoformat())
            job = client.query(sql)
            df_day = job.result().to_dataframe()
            if len(df_day) > 0:
                df_day["race_date"] = pd.to_datetime(df_day["race_date"]).dt.date
                df_day = df_day[df_day["race_date"] == d].copy()
                dfs.append(df_day)
                logger.info(f"  → {len(df_day)} rows")

        if not no_te_dates:
            if dfs:
                result = pd.concat(dfs, ignore_index=True)
                result = result.sort_values(["race_date", "race_id", "horse_number"]).reset_index(drop=True)
                logger.info(f"entity_te_daily パス完了: {len(result)} rows")
                return result
            return pd.DataFrame()

        # entity_te_daily が未生成の日付が残っている場合は full SQL にフォールバック
        logger.info(f"entity_te_daily 未生成の日付: {no_te_dates}、full SQL にフォールバック")
        remaining = sorted(no_te_dates)
    else:
        dfs = []
        remaining = sorted(target_dates)

    # パス3: full SQL（最も重い。ウィンドウ関数のため _WINDOW_BUFFER_DAYS 分の過去データを含む）
    end_date = max(remaining).isoformat()
    sql_start_date = (min(remaining) - datetime.timedelta(days=_WINDOW_BUFFER_DAYS)).isoformat()
    sql = pipeline.generate_query(sql_start_date, end_date)

    logger.info(f"Full SQL実行: {remaining} (sql_range: {sql_start_date} to {end_date})")
    job = client.query(sql)
    df_full = job.result().to_dataframe()

    if len(df_full) > 0:
        df_full["race_date"] = pd.to_datetime(df_full["race_date"]).dt.date
        df_full = df_full[df_full["race_date"].isin(set(remaining))].copy()
        df_full = df_full.sort_values(["race_date", "race_id", "horse_number"]).reset_index(drop=True)
        dfs.append(df_full)

    if not dfs:
        return pd.DataFrame()

    result = pd.concat(dfs, ignore_index=True)
    result = result.sort_values(["race_date", "race_id", "horse_number"]).reset_index(drop=True)
    logger.info(f"Fetched {len(result)} rows")
    return result


def fetch_race_results(
    project_id: str,
    target_dates: list[datetime.date],
) -> pd.DataFrame:
    """
    raw.race_results から対象日の着順データを取得する

    レース終了後の実際の着順確認に使用する。
    レースが未実施の場合（未来のレース）は空のDataFrameを返す。

    Args:
        project_id: GCPプロジェクトID
        target_dates: 対象日のリスト

    Returns:
        着順データのDataFrame（race_id, horse_id, finish_position）
    """
    client = bigquery.Client(project=project_id)
    dates_str = ", ".join(f"'{d.isoformat()}'" for d in target_dates)
    query = f"""
    SELECT race_id, horse_id, finish_position
    FROM `{project_id}.raw.race_results`
    WHERE race_date IN ({dates_str})
    """
    logger.info(f"Fetching race results for dates: {target_dates}")
    df = client.query(query).to_dataframe()
    logger.info(f"Fetched {len(df)} race result rows")
    return df


TRACK_CONDITION_FRESHNESS_THRESHOLD = 0.3  # この割合を超えて欠損していたら要通知（Issue #437）


def check_track_condition_freshness(
    project_id: str,
    result_df: pd.DataFrame,
) -> tuple[float, list[str]]:
    """
    予測対象レースの馬場状態予報（KAA由来, raw.venue_info）が読み込まれているかを検証する。

    feature_query_raw.sql の venue_info との結合は LEFT JOIN のため、当日分が
    未ロードでも特徴量生成・予測はエラーにならず、turf_condition_code/
    dirt_condition_code が欠損したまま静かに完走してしまう（Issue #437）。
    この関数はその欠損状況を raw.venue_info に対する直接クエリで検知する
    （training_data の派生特徴量は生コードが除外・NULL補完されており当てに
    できないため、送り出し元テーブルを直接見る）。

    Args:
        project_id: GCPプロジェクトID
        result_df: race_id, race_date, venue_code, course_type を含むDataFrame
                   （predict_pipeline の出力）

    Returns:
        (欠損しているレースの割合, 欠損しているrace_idのリスト)
    """
    required_columns = {"race_id", "race_date", "venue_code", "course_type"}
    if len(result_df) == 0 or not required_columns.issubset(result_df.columns):
        logger.warning(
            "check_track_condition_freshness: 必須カラムが揃っていないためチェックを"
            f"スキップします（columns={list(result_df.columns)}）。"
            "馬場状態予報の欠損監視が機能していません。"
        )
        return 0.0, []

    races = result_df[list(required_columns)].drop_duplicates()
    dates = sorted({d for d in (pd.Timestamp(v).date() for v in races["race_date"]) if pd.notna(d)})
    if not dates:
        return 0.0, []
    dates_sql = ", ".join(f"DATE '{d.isoformat()}'" for d in dates)
    venue_codes_sql = ", ".join(f"'{v}'" for v in sorted(races["venue_code"].unique()))

    # 「最新段階(data_category最大値)を優先」のデデュープロジックは
    # feature_query_raw.sql の venue_info JOIN と揃える必要がある（同ファイル内の
    # 複数箇所と同一パターン）。本体側のロジックを変更した場合はここも追随すること。
    client = bigquery.Client(project=project_id)
    query = f"""
        SELECT
          venue_code,
          race_date,
          turf_condition_code,
          dirt_condition_code
        FROM `{project_id}.raw.venue_info`
        WHERE race_date IN ({dates_sql})
          AND venue_code IN ({venue_codes_sql})
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY venue_code, race_date
            ORDER BY COALESCE(data_category, 0) DESC
        ) = 1
    """
    venue_df = client.query(query).to_dataframe()
    if len(venue_df) > 0:
        venue_df["race_date"] = pd.to_datetime(venue_df["race_date"]).dt.date
    else:
        venue_df = pd.DataFrame(
            columns=["venue_code", "race_date", "turf_condition_code", "dirt_condition_code"]
        )

    merged = races.merge(venue_df, on=["venue_code", "race_date"], how="left")
    # course_type が 'dirt'/'turf' のいずれでもない（NULL・想定外値）行は判定不能として
    # 欠損扱いにする（安全側に倒す。何も分からないより過検知の方が害が少ない）。
    condition_code = np.select(
        [merged["course_type"] == "dirt", merged["course_type"] == "turf"],
        [merged["dirt_condition_code"], merged["turf_condition_code"]],
        default=np.nan,
    )
    missing_mask = pd.isna(condition_code)
    missing_race_ids = merged.loc[missing_mask, "race_id"].tolist()
    missing_ratio = len(missing_race_ids) / len(merged) if len(merged) > 0 else 0.0
    return missing_ratio, missing_race_ids


def _download_model_from_gcs(
    project_id: str,
    gcs_uri: str,
    tmp_dir: str,
) -> str:
    """GCS URI からモデルファイルをローカルにダウンロードし、ローカルパスを返す。"""
    parts = gcs_uri[len("gs://"):].split("/", 1)
    bucket_name, blob_name = parts[0], parts[1]
    client = storage.Client(project=project_id)
    bucket = client.bucket(bucket_name)
    local_model = Path(tmp_dir) / Path(blob_name).name
    bucket.blob(blob_name).download_to_filename(str(local_model))
    logger.info(f"Downloaded {gcs_uri} to {local_model}")
    meta_blob_name = blob_name.rsplit(".", 1)[0] + ".meta.json"
    local_meta = Path(tmp_dir) / Path(meta_blob_name).name
    meta_blob = bucket.blob(meta_blob_name)
    if meta_blob.exists():
        meta_blob.download_to_filename(str(local_meta))
    return str(local_model)


def resolve_model_path(model_path: str, project_id: str) -> str:
    """gs:// のモデルを meta.json（校正器）ごと一時フォルダへダウンロードし、ローカルパスを返す。

    ローカルパスはそのまま返す。meta.json を落とさずに読むと校正なしの確率になる（Issue #525）。
    """
    if not model_path.startswith("gs://"):
        return model_path
    return _download_model_from_gcs(project_id, model_path, tempfile.mkdtemp())


def _load_model(model_cls: type, project_id: str, path: str, tmp_dir: str):
    """ローカルパスまたは GCS URI からモデルをロードする。"""
    model = model_cls()
    if path.startswith("gs://"):
        local_path = _download_model_from_gcs(project_id, path, tmp_dir)
    else:
        local_path = path
    model.load(local_path)
    return model


def predict_pipeline(
    project_id: str,
    execution_date: datetime.date,
    config: dict,
    model_path: str | list[str] | None = None,
    target_dates: list[datetime.date] | None = None,
    force_sql: bool = False,
) -> pd.DataFrame:
    """
    LGBMRankerMulti（1本または再学習版のアンサンブル）による推論パイプラインを実行する。

    Args:
        project_id: GCPプロジェクトID
        execution_date: 実行日（target_dates未指定時に週の土日を算出する基準日）
        config: 設定辞書
        model_path: LGBMRankerMulti モデルファイルパス（ローカルまたは GCS URI）。
            リストを渡すと各モデルの校正後確率を平均する（Issue #549・src/models/ensemble.py）
        target_dates: 推論対象日のリスト。未指定の場合は execution_date の週の土日。
        force_sql: True の場合は training_data を参照せず full feature SQL を実行する

    Returns:
        予測結果のDataFrame
    """
    if model_path is None:
        raise ValueError("model_path を指定してください。")

    model_paths = [model_path] if isinstance(model_path, str) else list(model_path)

    with tempfile.TemporaryDirectory() as tmp_dir:
        rankers = load_rankers(model_paths, project_id, tmp_dir)

        if target_dates is None:
            saturday, sunday = compute_week_boundaries(execution_date)
            target_dates = [saturday, sunday]

        df = fetch_prediction_data(
            project_id=project_id,
            target_dates=target_dates,
            force_sql=force_sql,
        )

        if len(df) == 0:
            logger.warning("推論対象データがありません")
            return pd.DataFrame()

        result_df = df[
            ["race_id", "race_date", "horse_id", "horse_number", "horse_name"]
        ].copy()
        if "venue_code" in df.columns:
            result_df["venue_code"] = df["venue_code"]
        if "race_number" in df.columns:
            result_df["race_number"] = df["race_number"]
        # 馬場状態予報(KAA)の鮮度チェック（check_track_condition_freshness）で使用する
        if "course_type" in df.columns:
            result_df["course_type"] = df["course_type"]

        # 各モデルに校正器（アイソトニック→温度→T=1.0）を適用し、2本以上なら確率を平均する。
        # バックテスト（run_backtest.py）と同一の関数を使い win_place_prob を一致させる（Issue #417・#549）。
        result_df = result_df.join(predict_ensemble(df, rankers, config))

        result_df["pred_rank"] = result_df.groupby("race_id")["pred_score"].rank(
            ascending=False, method="min"
        ).astype(int)

        race_results_df = fetch_race_results(project_id=project_id, target_dates=target_dates)
        if len(race_results_df) > 0:
            result_df = result_df.merge(
                race_results_df[["race_id", "horse_id", "finish_position"]],
                on=["race_id", "horse_id"],
                how="left",
            )
        else:
            result_df["finish_position"] = np.nan

        for odds_col in ["odds_yesterday", "odds_today"]:
            if odds_col in df.columns:
                result_df[odds_col] = df[odds_col]

        result_df = result_df.sort_values(
            ["race_date", "race_id", "pred_rank"]
        ).reset_index(drop=True)

    return result_df


def save_predictions_to_bq(
    result_df: pd.DataFrame,
    project_id: str,
    dataset: str = "predictions",
    table: str = "daily_predictions",
) -> int:
    """
    予測結果をBigQueryのpredictions.daily_predictionsテーブルにUPSERTする

    保存するカラム: race_id, race_date, horse_id, horse_number, horse_name,
                   venue_code, race_number, win_place_prob, pred_score,
                   rank_in_race, place_odds, created_at

    一意キー: (race_id, horse_id) の組み合わせでUPSERT（MERGE）を実行する。

    Args:
        result_df: 予測結果のDataFrame（predict_pipelineの出力）
        project_id: GCPプロジェクトID
        dataset: 保存先データセット名（デフォルト: "predictions"）
        table: 保存先テーブル名（デフォルト: "daily_predictions"）

    Returns:
        保存した行数

    Raises:
        ValueError: 必須カラムが不足している場合
    """
    if len(result_df) == 0:
        logger.warning("保存するデータがありません")
        return 0

    required_columns = ["race_id", "horse_id", "win_place_prob", "pred_score"]
    missing = [c for c in required_columns if c not in result_df.columns]
    if missing:
        raise ValueError(f"必須カラムが不足しています: {missing}")

    # 保存対象カラムを選択（存在するもののみ）
    save_columns = [
        "race_id", "race_date", "horse_id", "horse_number", "horse_name",
        "venue_code", "race_number", "win_place_prob", "pred_score",
    ]
    # place_oddsカラムがあれば含める
    for col in ["place_odds", "odds_yesterday", "odds_today"]:
        if col in result_df.columns:
            save_columns.append(col)
            break

    # 使ったモデルの版（アンサンブルなら 20260927+20261207・Issue #549）
    if "model_version" in result_df.columns:
        save_columns.append("model_version")

    available_columns = [c for c in save_columns if c in result_df.columns]
    save_df = result_df[available_columns].copy()

    # pred_rank を rank_in_race としてBQスキーマに合わせてリネーム
    if "pred_rank" in result_df.columns:
        save_df["rank_in_race"] = result_df["pred_rank"].astype("Int64")

    # created_atを追加
    save_df["created_at"] = pd.Timestamp.now(tz="UTC")

    # 型の整合
    if "horse_number" in save_df.columns:
        save_df["horse_number"] = save_df["horse_number"].astype("Int64")
    if "race_number" in save_df.columns:
        save_df["race_number"] = save_df["race_number"].astype("Int64")

    client = bigquery.Client(project=project_id)
    table_ref = f"{project_id}.{dataset}.{table}"
    temp_table_ref = (
        f"{project_id}.{dataset}._temp_{table}_"
        f"{pd.Timestamp.now(tz='UTC').strftime('%Y%m%d%H%M%S')}"
    )

    logger.info(f"BigQuery保存開始: {table_ref} ({len(save_df)}行)")

    try:
        # 一時テーブルを作成してデータをロード（スキーマはautodetect）
        # 1時間後に自動削除される有効期限を設定し、プロセス強制終了時の残留を防ぐ
        _temp_table_obj = bigquery.Table(temp_table_ref)
        _temp_table_obj.expires = datetime.datetime.utcnow() + datetime.timedelta(hours=1)
        client.create_table(_temp_table_obj)
        logger.debug(f"一時テーブルを作成しました: {temp_table_ref}")

        try:
            job_config = bigquery.LoadJobConfig(
                write_disposition="WRITE_APPEND",
                autodetect=True,
            )
            job = client.load_table_from_dataframe(save_df, temp_table_ref, job_config=job_config)
            job.result()
            logger.debug(f"一時テーブルに {len(save_df)} 行をロードしました")

            # MERGE文を構築（一意キー: race_id + horse_id）
            unique_keys = ["race_id", "horse_id"]
            columns = list(save_df.columns)
            join_conditions = " AND ".join(
                [f"T.{key} = S.{key}" for key in unique_keys]
            )
            update_columns = [col for col in columns if col not in unique_keys]
            update_set = ", ".join([f"T.{col} = S.{col}" for col in update_columns])
            insert_columns = ", ".join(columns)
            insert_values = ", ".join([f"S.{col}" for col in columns])

            merge_query = f"""
            MERGE `{table_ref}` T
            USING `{temp_table_ref}` S
            ON {join_conditions}
            WHEN MATCHED THEN
                UPDATE SET {update_set}
            WHEN NOT MATCHED THEN
                INSERT ({insert_columns})
                VALUES ({insert_values})
            """

            logger.debug("MERGEクエリを実行中...")
            query_job = client.query(merge_query)
            query_job.result()
            logger.info(f"BigQuery保存完了: {len(save_df)}行を {table_ref} にUPSERTしました")

        finally:
            client.delete_table(temp_table_ref, not_found_ok=True)
            logger.debug(f"一時テーブルを削除しました: {temp_table_ref}")

        return len(save_df)

    except Exception as e:
        logger.error(f"BigQuery保存エラー: {e}")
        raise


def save_predictions_to_gcs(
    result_df: pd.DataFrame,
    project_id: str,
    race_date: datetime.date | None = None,
    bucket_suffix: str = "keiba-predictions",
) -> str:
    """
    予測結果をGCSにCSVとして保存する

    保存パス: gs://{project_id}-{bucket_suffix}/{YYYY-MM-DD}/predictions.csv

    Args:
        result_df: 予測結果のDataFrame（predict_pipelineの出力）
        project_id: GCPプロジェクトID
        race_date: 保存先のサブディレクトリに使う日付。
                   未指定時は result_df の race_date の最小値を使用。
        bucket_suffix: バケット名のサフィックス（デフォルト: "keiba-predictions"）

    Returns:
        保存先のGCS URI（例: gs://my-project-keiba-predictions/2026-03-01/predictions.csv）

    Raises:
        ValueError: result_df が空の場合
    """
    if len(result_df) == 0:
        raise ValueError("保存するデータがありません")

    if race_date is None:
        race_date = pd.to_datetime(result_df["race_date"]).min().date()

    date_str = race_date.strftime("%Y-%m-%d")
    bucket_name = f"{project_id}-{bucket_suffix}"
    blob_name = f"{date_str}/predictions.csv"

    client = storage.Client(project=project_id)
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name)

    csv_content = result_df.to_csv(index=False)
    blob.upload_from_string(csv_content, content_type="text/csv")

    gcs_uri = f"gs://{bucket_name}/{blob_name}"
    logger.info(f"予測結果をGCSに保存しました: {gcs_uri} ({len(result_df)}行)")
    return gcs_uri


def format_predictions(result_df: pd.DataFrame) -> str:
    """予測結果を見やすい文字列に整形する"""
    if len(result_df) == 0:
        return "推論対象データがありません"

    lines = []
    for race_id, group in result_df.groupby("race_id", sort=False):
        race_date = group["race_date"].iloc[0]
        venue_code = group.get("venue_code", pd.Series(["?"])).iloc[0]
        venue_name = VENUE_MAP.get(str(venue_code), f"不明({venue_code})")
        race_num = group.get("race_number", pd.Series(["?"])).iloc[0]

        lines.append(f"\n{'='*60}")
        lines.append(f"Race: {venue_name} {race_num}R ({race_date})")
        lines.append(f"{'='*60}")
        lines.append(
            f"{'予測順':>6} {'馬番':>4} {'馬名':<10} {'スコア':>10} {'複勝率':>8} {'着順':>6}"
        )
        lines.append("-" * 55)

        for _, row in group.iterrows():
            finish_raw = row.get("finish_position", None)
            if finish_raw is None or pd.isna(finish_raw):
                finish = "-"
            else:
                pos = int(finish_raw)
                finish = str(pos) if pos > 0 else "-"
            horse_name = str(row.get("horse_name", "") or "")
            lines.append(
                f"{int(row['pred_rank']):>6} "
                f"{int(row['horse_number']):>4} "
                f"{horse_name:<10.10} "
                f"{row['pred_score']:>10.4f} "
                f"{row['win_place_prob']:>7.1%} "
                f"{finish:>6}"
            )

    return "\n".join(lines)


def main():
    """メイン関数（CLIから実行）"""
    from dotenv import load_dotenv
    load_dotenv()

    parser = argparse.ArgumentParser(description="LightGBM LambdaRank 推論スクリプト（LGBMRankerMulti）")
    parser.add_argument(
        "--project-id",
        default=os.environ.get("GCP_PROJECT_ID"),
        help="GCPプロジェクトID",
    )
    parser.add_argument(
        "--model-path",
        nargs="+",
        default=None,
        help="LGBMRankerMulti モデルファイルパス（ローカルまたは GCS URI）。"
             "複数渡すと校正後の複勝率を平均する（Issue #549）",
        required=True,
    )
    parser.add_argument(
        "--execution-date",
        default=datetime.date.today().isoformat(),
        help="実行日 (YYYY-MM-DD, デフォルト: 今日)",
    )
    parser.add_argument(
        "--target-dates",
        nargs="+",
        default=None,
        metavar="YYYY-MM-DD",
        help=(
            "推論対象日 (YYYY-MM-DD 形式, 複数指定可). "
            "指定した場合はその日付のみ対象とする。"
            "未指定の場合は --execution-date の週の土曜・日曜を使用する。"
            " 例: --target-dates 2026-02-14 2026-02-15"
        ),
    )
    parser.add_argument(
        "--config",
        default=None,
        help="設定ファイルパス",
    )
    parser.add_argument(
        "--output-csv",
        default=None,
        help="結果をCSV出力するパス",
    )
    parser.add_argument("--verbose", "-v", action="store_true", help="詳細ログ")
    parser.add_argument(
        "--force-sql",
        action="store_true",
        default=False,
        help=(
            "features.training_data キャッシュを使わず full feature SQL を実行する。"
            "最新のSQL変更をtraining_data再生成前に反映したい場合に使用。"
        ),
    )
    parser.add_argument(
        "--save-to-bq",
        action="store_true",
        default=False,
        help="予測結果をBigQuery（predictions.daily_predictions）に保存する",
    )

    args = parser.parse_args()

    log_level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    project_id = args.project_id
    if not project_id:
        try:
            import google.auth
            _, project_id = google.auth.default()
        except Exception:
            pass
    if not project_id:
        logger.error(
            "GCPプロジェクトIDを特定できません。"
            "--project-id オプションまたは GCP_PROJECT_ID 環境変数を設定してください。"
        )
        return 1
    logger.info(f"使用するGCPプロジェクトID: {project_id}")

    config = load_config(args.config)
    execution_date = datetime.date.fromisoformat(args.execution_date)

    parsed_target_dates = None
    if args.target_dates:
        try:
            parsed_target_dates = [
                datetime.date.fromisoformat(d) for d in args.target_dates
            ]
        except ValueError as e:
            logger.error(f"--target-dates のフォーマットが不正です: {e}")
            return 1

    result_df = predict_pipeline(
        project_id=project_id,
        execution_date=execution_date,
        config=config,
        model_path=args.model_path,
        target_dates=parsed_target_dates,
        force_sql=args.force_sql,
    )

    # 結果表示
    print(format_predictions(result_df))

    # CSV出力
    if args.output_csv and len(result_df) > 0:
        result_df.to_csv(args.output_csv, index=False)
        print(f"\n結果をCSVに保存しました: {args.output_csv}")

    # BigQuery保存
    if args.save_to_bq and len(result_df) > 0:
        saved_rows = save_predictions_to_bq(
            result_df=result_df,
            project_id=project_id,
        )
        print(f"\n{saved_rows}行をBigQuery（predictions.daily_predictions）に保存しました")

    # サマリー
    if len(result_df) > 0:
        print(f"\n合計: {result_df['race_id'].nunique()} レース, "
              f"{len(result_df)} 頭")

    return 0


if __name__ == "__main__":
    exit(main())
