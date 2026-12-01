"""
学習パイプラインのテスト
"""

import datetime
import json
import tempfile
from pathlib import Path
from unittest.mock import patch, MagicMock

import numpy as np
import pandas as pd
import pytest
import yaml

from src.models.train import (
    CONFIG_PATH,
    build_feature_matrix,
    compute_week_boundaries,
    compute_market_metrics,
    evaluate_predictions,
    fetch_training_data_from_sql,
    load_config,
    split_train_valid_predict,
    split_train_valid_test_predict,
    train_pipeline,
)


class TestComputeWeekBoundaries:
    """compute_week_boundariesのテスト"""

    def test_weekday_monday(self):
        """月曜日の場合、同じ週の土曜・日曜を返すこと"""
        date = datetime.date(2026, 2, 9)  # 月曜日
        sat, sun = compute_week_boundaries(date)
        assert sat == datetime.date(2026, 2, 14)
        assert sun == datetime.date(2026, 2, 15)

    def test_weekday_friday(self):
        """金曜日の場合、翌日の土曜・日曜を返すこと"""
        date = datetime.date(2026, 2, 13)  # 金曜日
        sat, sun = compute_week_boundaries(date)
        assert sat == datetime.date(2026, 2, 14)
        assert sun == datetime.date(2026, 2, 15)

    def test_saturday(self):
        """土曜日の場合、当日と翌日を返すこと"""
        date = datetime.date(2026, 2, 14)  # 土曜日
        sat, sun = compute_week_boundaries(date)
        assert sat == datetime.date(2026, 2, 14)
        assert sun == datetime.date(2026, 2, 15)

    def test_sunday(self):
        """日曜日の場合、前日の土曜・当日の日曜を返すこと"""
        date = datetime.date(2026, 2, 15)  # 日曜日
        sat, sun = compute_week_boundaries(date)
        assert sat == datetime.date(2026, 2, 14)
        assert sun == datetime.date(2026, 2, 15)

    def test_wednesday(self):
        """水曜日の場合、同じ週の土曜・日曜を返すこと"""
        date = datetime.date(2026, 2, 11)  # 水曜日
        sat, sun = compute_week_boundaries(date)
        assert sat == datetime.date(2026, 2, 14)
        assert sun == datetime.date(2026, 2, 15)


class TestLoadConfig:
    """load_configのテスト"""

    def test_load_valid_config(self, tmp_path):
        """有効な設定ファイルを読み込めること"""
        config_data = {
            "model": {"params": {"objective": "lambdarank"}},
            "data": {"dataset": "features"},
        }
        config_file = tmp_path / "config.yaml"
        config_file.write_text(yaml.dump(config_data))
        config = load_config(str(config_file))
        assert config["model"]["params"]["objective"] == "lambdarank"

    def test_load_nonexistent_config(self):
        """存在しない設定ファイルでエラーになること"""
        with pytest.raises(FileNotFoundError):
            load_config("/tmp/nonexistent_config.yaml")


class TestSplitTrainValidPredict:
    """split_train_valid_predictのテスト"""

    @pytest.fixture
    def sample_df(self):
        """テスト用のサンプルDataFrame"""
        dates = pd.date_range("2025-01-01", "2026-02-15", freq="D")
        rows = []
        for d in dates:
            for i in range(3):
                rows.append({
                    "race_id": f"race_{d.strftime('%Y%m%d')}_{i}",
                    "race_date": d.date(),
                    "horse_id": f"horse_{i}",
                    "finish_position": i + 1,
                })
        return pd.DataFrame(rows)

    def test_split_basic(self, sample_df):
        """基本的な分割が正しく動作すること"""
        execution_date = datetime.date(2026, 2, 13)  # 金曜日
        train_df, valid_df, predict_df = split_train_valid_predict(
            sample_df, execution_date, validation_months=6
        )

        # 推論対象は2/14, 2/15
        assert set(predict_df["race_date"].unique()) <= {
            datetime.date(2026, 2, 14),
            datetime.date(2026, 2, 15),
        }

        # 学習・検証は推論対象と重複しない
        all_train_dates = set(train_df["race_date"].unique())
        all_valid_dates = set(valid_df["race_date"].unique())
        all_predict_dates = set(predict_df["race_date"].unique())

        assert len(all_train_dates & all_predict_dates) == 0
        assert len(all_valid_dates & all_predict_dates) == 0

        # 学習データは検証データより前
        if len(train_df) > 0 and len(valid_df) > 0:
            assert train_df["race_date"].max() < valid_df["race_date"].min()

    def test_split_train_valid_test_predict_three_way(self, sample_df):
        """split_train_valid_test_predictがtrain/valid/testを重複なく3分割すること（Issue #430）"""
        execution_date = datetime.date(2026, 2, 13)  # 金曜日
        train_df, valid_df, test_df, predict_df = split_train_valid_test_predict(
            sample_df, execution_date, validation_months=6, test_days=30,
        )
        # valid終端は2026-01-14（reserve_days=0時の2026-02-13から30日手前）
        assert valid_df["race_date"].max() <= datetime.date(2026, 1, 14)
        # test期間は1/15〜2/13の30日間
        assert test_df["race_date"].min() >= datetime.date(2026, 1, 15)
        assert test_df["race_date"].max() <= datetime.date(2026, 2, 13)
        # train/valid/testは互いに重複しない
        train_dates = set(train_df["race_date"].unique())
        valid_dates = set(valid_df["race_date"].unique())
        test_dates = set(test_df["race_date"].unique())
        assert not (train_dates & valid_dates)
        assert not (valid_dates & test_dates)
        assert not (train_dates & test_dates)

    def test_split_train_valid_test_predict_requires_positive_test_days(self, sample_df):
        """test_days<=0はエラーになること（split_train_valid_predictを使うべき旨を案内）"""
        with pytest.raises(ValueError):
            split_train_valid_test_predict(
                sample_df, datetime.date(2026, 2, 13), validation_months=6, test_days=0,
            )

    def test_split_no_predict_data(self):
        """推論対象データがない場合でもエラーにならないこと"""
        dates = pd.date_range("2025-01-01", "2025-12-31", freq="D")
        rows = [
            {"race_id": f"race_{d.strftime('%Y%m%d')}", "race_date": d.date(),
             "horse_id": "h1", "finish_position": 1}
            for d in dates
        ]
        df = pd.DataFrame(rows)

        execution_date = datetime.date(2026, 2, 13)
        train_df, valid_df, predict_df = split_train_valid_predict(
            df, execution_date, validation_months=6
        )
        assert len(predict_df) == 0




class TestEvaluatePredictions:
    """evaluate_predictionsのテスト"""

    def test_perfect_prediction(self):
        """完璧な予測の場合、評価指標が最大値になること"""
        # 1レース、5頭
        y_true_positions = np.array([1, 2, 3, 4, 5])
        # 着順通りの予測スコア（1着に最高スコア）
        y_pred = np.array([5.0, 4.0, 3.0, 2.0, 1.0])
        groups = [5]

        metrics = evaluate_predictions(y_true_positions, y_pred, groups)
        assert metrics["ndcg@3"] == pytest.approx(1.0)
        assert metrics["recall@3"] == pytest.approx(1.0)
        assert metrics["auc"] == pytest.approx(1.0)
        assert metrics["num_races"] == 1

    def test_worst_prediction(self):
        """最悪の予測の場合、recall@3が0になること"""
        y_true_positions = np.array([1, 2, 3, 4, 5])
        # 4,5着に最高スコア → top3予測は4,5着の馬
        y_pred = np.array([1.0, 1.5, 2.0, 5.0, 4.0])
        groups = [5]

        metrics = evaluate_predictions(y_true_positions, y_pred, groups)
        # 予測top3: idx3(4着),idx4(5着),idx2(3着) → 3着だけ当たり
        assert metrics["recall@3"] < 1.0

    def test_multiple_races(self):
        """複数レースでの平均が正しく計算されること"""
        # 1レース目(5頭): 完璧な予測, 2レース目(5頭): 逆順の予測
        y_true_positions = np.array([1, 2, 3, 4, 5, 1, 2, 3, 4, 5])
        y_pred = np.array([5.0, 4.0, 3.0, 2.0, 1.0, 1.0, 2.0, 3.0, 4.0, 5.0])
        groups = [5, 5]

        metrics = evaluate_predictions(y_true_positions, y_pred, groups)
        assert metrics["num_races"] == 2
        # 1レース目: 完璧(NDCG=1.0), 2レース目: 逆(NDCG<1.0)
        assert 0.0 < metrics["ndcg@3"] < 1.0
        # AUCは0〜1の範囲
        assert 0.0 <= metrics["auc"] <= 1.0


    def test_scratched_horse_not_counted_as_top3(self):
        """着順0（取消・除外）の馬が3着以内として数えられないこと（Issue #472）"""
        # 6頭立て、うち1頭(idx0)が取消。予測は取消馬が最上位
        y_true_positions = np.array([0, 1, 2, 3, 4, 5])
        y_pred = np.array([9.0, 5.0, 4.0, 3.0, 2.0, 1.0])
        metrics = evaluate_predictions(y_true_positions, y_pred, [6])
        # 取消馬を除けば着順どおりの完璧な予測
        assert metrics["ndcg@3"] == pytest.approx(1.0)
        assert metrics["recall@3"] == pytest.approx(1.0)
        assert metrics["auc"] == pytest.approx(1.0)

    def test_scratched_horse_does_not_inflate_recall(self):
        """取消馬を予測上位に置いても的中扱いにならないこと"""
        # idx0=取消, idx1..3=1〜3着, idx4..5=4,5着。予測top3=取消・4着・5着
        y_true_positions = np.array([0, 1, 2, 3, 4, 5])
        y_pred = np.array([9.0, 1.0, 2.0, 3.0, 8.0, 7.0])
        metrics = evaluate_predictions(y_true_positions, y_pred, [6], ks=(3,))
        # 取消馬を除いた予測top3は 4着・5着・3着 → 1/3
        assert metrics["recall@3"] == pytest.approx(1 / 3)
        assert set(metrics) == {"ndcg@3", "recall@3", "auc", "num_races"}

    def test_k5_metrics(self):
        """@5 指標が出力され、k=5 で範囲が広がること"""
        # 8頭。1〜3着の馬の予測順位が 1位・4位・5位
        y_true_positions = np.array([1, 4, 5, 2, 3, 6, 7, 8])
        y_pred = np.array([8.0, 7.0, 6.0, 5.0, 4.0, 3.0, 2.0, 1.0])
        metrics = evaluate_predictions(y_true_positions, y_pred, [8])
        assert metrics["recall@3"] == pytest.approx(1 / 3)
        assert metrics["recall@5"] == pytest.approx(1.0)
        disc = 1 / np.log2(np.arange(2, 7))
        assert metrics["ndcg@5"] == pytest.approx(
            (disc[0] + disc[3] + disc[4]) / disc[:3].sum()
        )
        assert metrics["ndcg@3"] == pytest.approx(disc[0] / disc[:3].sum())

    def test_race_with_fewer_horses_than_k(self):
        """頭数が k より少ないレースでも計算できること"""
        y_true_positions = np.array([2, 1, 3, 4])
        y_pred = np.array([4.0, 3.0, 2.0, 1.0])
        metrics = evaluate_predictions(y_true_positions, y_pred, [4])
        assert metrics["ndcg@5"] == pytest.approx(1.0)
        assert metrics["recall@5"] == pytest.approx(1.0)


class TestComputeMarketMetrics:
    """compute_market_metricsのテスト（Issue #481）"""

    def test_lower_odds_ranked_higher(self):
        """基準オッズが低い馬ほど上位とみなして評価されること"""
        df = pd.DataFrame({
            "finish_position": [1, 2, 3, 4, 5, 0],
            "base_odds": [1.5, 3.0, 5.0, 10.0, 20.0, 2.0],  # 着順0（取消）は評価対象外
        })
        m = compute_market_metrics(df, [6])
        assert m["ndcg@5"] == pytest.approx(1.0)
        assert m["recall@3"] == pytest.approx(1.0)

    def test_missing_odds_ranked_last(self):
        """オッズ欠損の馬は最下位扱いになること"""
        df = pd.DataFrame({
            "finish_position": [1, 2, 3, 4],
            "base_odds": [None, 2.0, 3.0, 4.0],
        })
        m = compute_market_metrics(df, [4])
        # 1着馬が欠損で4番手 → top3 に入るのは2・3着の2頭
        assert m["recall@3"] == pytest.approx(2 / 3)

    def test_no_odds_column_returns_none(self):
        df = pd.DataFrame({"finish_position": [1, 2, 3]})
        assert compute_market_metrics(df, [3]) is None


class TestTrainPipeline:
    """train_pipelineのテスト（BigQueryをモック）"""

    @pytest.fixture
    def mock_config(self):
        return {
            "model": {
                "params": {
                    "objective": "lambdarank",
                    "metric": "ndcg",
                    "ndcg_eval_at": [3],
                    "boosting_type": "gbdt",
                    "num_leaves": 31,
                    "learning_rate": 0.05,
                    "feature_fraction": 0.8,
                    "bagging_fraction": 0.8,
                    "bagging_freq": 5,
                    "verbose": -1,
                    "seed": 42,
                },
                "training": {
                    "num_boost_round": 10,
                    "early_stopping_rounds": 5,
                    "log_evaluation": 0,
                    "validation_months": 6,
                },
            },
            "data": {
                "dataset": "features",
                "table": "training_data",
                "label_column": "finish_position",
                "group_column": "race_id",
                "date_column": "race_date",
                "exclude_columns": [
                    "race_id", "horse_id", "race_date",
                    "target_place", "finish_position",
                    "venue_code", "jockey_id", "trainer_id",
                    "created_at", "race_number",
                ],
                "categorical_columns": ["course_type", "track_condition"],
            },
            "gcs": {
                "bucket_suffix": "keiba-models",
                "model_prefix": "lgbm_ranker_multi",
            },
        }

    @pytest.fixture
    def mock_training_df(self):
        """BigQueryからの返却を模擬するDataFrame"""
        np.random.seed(42)
        rows = []
        # 学習期間: 2025-01-01 ~ 2025-07-31
        for month in range(1, 8):
            for day in [1, 15]:
                for race_num in range(3):
                    race_date = datetime.date(2025, month, day)
                    race_id = f"race_{race_date.strftime('%Y%m%d')}_{race_num}"
                    for horse_num in range(1, 9):
                        rows.append({
                            "race_id": race_id,
                            "horse_id": f"horse_{horse_num}",
                            "race_date": race_date,
                            "target_place": horse_num <= 3,
                            "finish_position": horse_num,
                            "venue_code": "01",
                            "race_number": race_num + 1,
                            "course_type": "turf" if horse_num % 2 == 0 else "dirt",
                            "track_condition": "good",
                            "distance": 1600,
                            "num_horses": 8,
                            "bracket_number": (horse_num - 1) // 2 + 1,
                            "horse_number": horse_num,
                            "weight": 55.0 + np.random.randn(),
                            "jockey_id": f"j{horse_num}",
                            "trainer_id": f"t{horse_num}",
                            "created_at": None,
                            "feature_a": np.random.randn(),
                            "feature_b": np.random.randn(),
                            "feature_c": np.random.randn(),
                        })
        # 検証期間: 2025-08-01 ~ 2026-02-13
        for month in range(8, 13):
            for day in [1, 15]:
                for race_num in range(2):
                    race_date = datetime.date(2025, month, day)
                    race_id = f"race_{race_date.strftime('%Y%m%d')}_{race_num}"
                    for horse_num in range(1, 9):
                        rows.append({
                            "race_id": race_id,
                            "horse_id": f"horse_{horse_num}",
                            "race_date": race_date,
                            "target_place": horse_num <= 3,
                            "finish_position": horse_num,
                            "venue_code": "01",
                            "race_number": race_num + 1,
                            "course_type": "turf" if horse_num % 2 == 0 else "dirt",
                            "track_condition": "good",
                            "distance": 1600,
                            "num_horses": 8,
                            "bracket_number": (horse_num - 1) // 2 + 1,
                            "horse_number": horse_num,
                            "weight": 55.0 + np.random.randn(),
                            "jockey_id": f"j{horse_num}",
                            "trainer_id": f"t{horse_num}",
                            "created_at": None,
                            "feature_a": np.random.randn(),
                            "feature_b": np.random.randn(),
                            "feature_c": np.random.randn(),
                        })
        # 推論対象: 2026-02-14 (土), 2026-02-15 (日)
        for day in [14, 15]:
            for race_num in range(2):
                race_date = datetime.date(2026, 2, day)
                race_id = f"race_{race_date.strftime('%Y%m%d')}_{race_num}"
                for horse_num in range(1, 9):
                    rows.append({
                        "race_id": race_id,
                        "horse_id": f"horse_{horse_num}",
                        "race_date": race_date,
                        "target_place": horse_num <= 3,
                        "finish_position": horse_num,
                        "venue_code": "01",
                        "race_number": race_num + 1,
                        "course_type": "turf" if horse_num % 2 == 0 else "dirt",
                        "track_condition": "good",
                        "distance": 1600,
                        "num_horses": 8,
                        "bracket_number": (horse_num - 1) // 2 + 1,
                        "horse_number": horse_num,
                        "weight": 55.0 + np.random.randn(),
                        "jockey_id": f"j{horse_num}",
                        "trainer_id": f"t{horse_num}",
                        "created_at": None,
                        "feature_a": np.random.randn(),
                        "feature_b": np.random.randn(),
                        "feature_c": np.random.randn(),
                    })
        return pd.DataFrame(rows)

    @patch("src.models.train.fetch_training_data")
    def test_train_pipeline_end_to_end(self, mock_fetch, mock_config, mock_training_df):
        """学習パイプラインがエンドツーエンドで動作すること"""
        mock_fetch.return_value = mock_training_df

        with tempfile.TemporaryDirectory() as tmpdir:
            result = train_pipeline(
                project_id="test-project",
                execution_date=datetime.date(2026, 2, 13),
                config=mock_config,
                output_dir=tmpdir,
                skip_gcs_upload=True,
            )

            assert "metrics" in result
            assert "ndcg@3" in result["metrics"]
            assert "recall@3" in result["metrics"]
            assert "auc" in result["metrics"]
            assert result["metrics"]["num_races"] > 0
            assert 0.0 <= result["metrics"]["ndcg@3"] <= 1.0
            assert 0.0 <= result["metrics"]["recall@3"] <= 1.0
            assert 0.0 <= result["metrics"]["auc"] <= 1.0
            assert result["train_rows"] > 0
            assert result["valid_rows"] > 0
            assert result["predict_rows"] > 0
            assert result["num_features"] > 0
            assert Path(result["model_path"]).exists()
            assert "training_period" in result
            assert "valid_from" in result["training_period"]
            assert "valid_to" in result["training_period"]
            # test_days未指定（デフォルト0）時はtest期間フィールドが無いこと
            assert "test_from" not in result["training_period"]

            # 過学習チェック用のtrain_metrics/overfit_gap（test_days=0時はtrain vs valid）
            assert "train_metrics" in result
            for key in ("ndcg@3", "recall@3", "auc"):
                assert 0.0 <= result["train_metrics"][key] <= 1.0
            assert "overfit_gap" in result
            assert set(result["overfit_gap"].keys()) == {"ndcg@5", "recall@5", "ndcg@3", "recall@3", "auc"}
            for key in ("ndcg@3", "recall@3", "auc"):
                expected_gap = round(result["train_metrics"][key] - result["metrics"][key], 4)
                assert result["overfit_gap"][key] == expected_gap

            meta = json.loads(Path(result["model_path"]).with_suffix(".meta.json").read_text())
            assert meta["metrics"]["eval_source"] == "valid"
            assert meta["metrics"]["eval"]["ndcg@3"] == result["metrics"]["ndcg@3"]
            assert meta["metrics"]["train"]["ndcg@3"] == result["train_metrics"]["ndcg@3"]
            assert meta["metrics"]["overfit_gap"] == result["overfit_gap"]
            # モックデータには base_odds 列がないため市場ベースラインは None（Issue #481）
            assert result["market_metrics"] is None
            assert meta["metrics"]["market"] is None

    @patch("src.models.train.fetch_training_data")
    def test_train_pipeline_test_days_three_way_split(self, mock_fetch, mock_config, mock_training_df):
        """test_days指定時、training_periodにtest期間が含まれ、リフィット後の
        モデルがtestで評価されること（Issue #430）"""
        # test期間(2026-01-15〜2026-02-13)にもデータが必要なため、
        # mock_training_dfに数レースぶん追加する
        extra_rows = []
        np.random.seed(43)
        for d in [15, 22, 29]:
            race_date = datetime.date(2026, 1, d)
            for race_num in range(2):
                race_id = f"race_{race_date.strftime('%Y%m%d')}_{race_num}"
                for horse_num in range(1, 9):
                    extra_rows.append({
                        "race_id": race_id,
                        "horse_id": f"horse_{horse_num}",
                        "race_date": race_date,
                        "target_place": horse_num <= 3,
                        "finish_position": horse_num,
                        "venue_code": "01",
                        "race_number": race_num + 1,
                        "course_type": "turf" if horse_num % 2 == 0 else "dirt",
                        "track_condition": "good",
                        "distance": 1600,
                        "num_horses": 8,
                        "bracket_number": (horse_num - 1) // 2 + 1,
                        "horse_number": horse_num,
                        "weight": 55.0 + np.random.randn(),
                        "jockey_id": f"j{horse_num}",
                        "trainer_id": f"t{horse_num}",
                        "created_at": None,
                        "feature_a": np.random.randn(),
                        "feature_b": np.random.randn(),
                        "feature_c": np.random.randn(),
                    })
        df_with_test = pd.concat([mock_training_df, pd.DataFrame(extra_rows)], ignore_index=True)
        mock_fetch.return_value = df_with_test

        with tempfile.TemporaryDirectory() as tmpdir:
            result = train_pipeline(
                project_id="test-project",
                execution_date=datetime.date(2026, 2, 13),
                config=mock_config,
                output_dir=tmpdir,
                skip_gcs_upload=True,
                test_days=30,
            )
            period = result["training_period"]
            assert "test_from" in period
            assert "test_to" in period
            test_from = datetime.date.fromisoformat(period["test_from"])
            test_to = datetime.date.fromisoformat(period["test_to"])
            valid_to = datetime.date.fromisoformat(period["valid_to"])
            assert test_from > valid_to
            assert test_to >= test_from
            # リフィットモデルはEarly Stoppingを使わず、初回学習で決まった
            # best_iteration固定のラウンド数で学習される（num_trees()で取得）
            assert 1 <= result["best_iteration"] <= mock_config["model"]["training"]["num_boost_round"]
            # 品質指標はtest期間で評価されている
            assert 0.0 <= result["metrics"]["ndcg@3"] <= 1.0

            # 過学習チェック: test_days>0時はtrain+valid(リフィット学習データ) vs test
            assert "train_metrics" in result
            assert "overfit_gap" in result
            for key in ("ndcg@3", "recall@3", "auc"):
                expected_gap = round(result["train_metrics"][key] - result["metrics"][key], 4)
                assert result["overfit_gap"][key] == expected_gap
            meta = json.loads(Path(result["model_path"]).with_suffix(".meta.json").read_text())
            assert meta["metrics"]["eval_source"] == "test"

    @patch("src.models.train.fit_calibration_temperature")
    @patch("src.models.train.fit_calibration_isotonic")
    @patch("src.models.train.fetch_training_data")
    def test_train_pipeline_calibration_days_restricts_range(
        self, mock_fetch, mock_iso, mock_temp, mock_config, mock_training_df
    ):
        """calibration_days指定時、キャリブレーションのフィットに使われるデータが
        test期間の先頭calibration_days日分のみに絞られ、末尾（ホールドアウト想定）の
        レースは一切混入しないこと（Issue #430追加修正: キャリブレーション経由の
        一段深いモデル選択リークの防止）"""
        mock_iso.return_value = {
            "method": "isotonic", "x_thresholds": [0.1, 0.5, 0.9], "y_thresholds": [0.1, 0.5, 0.9],
        }
        mock_temp.return_value = 1.0

        extra_rows = []
        np.random.seed(44)
        for d in [15, 22, 29]:
            race_date = datetime.date(2026, 1, d)
            for race_num in range(2):
                race_id = f"race_{race_date.strftime('%Y%m%d')}_{race_num}"
                for horse_num in range(1, 9):
                    extra_rows.append({
                        "race_id": race_id,
                        "horse_id": f"horse_{horse_num}",
                        "race_date": race_date,
                        "target_place": horse_num <= 3,
                        "finish_position": horse_num,
                        "venue_code": "01",
                        "race_number": race_num + 1,
                        "course_type": "turf" if horse_num % 2 == 0 else "dirt",
                        "track_condition": "good",
                        "distance": 1600,
                        "num_horses": 8,
                        "bracket_number": (horse_num - 1) // 2 + 1,
                        "horse_number": horse_num,
                        "weight": 55.0 + np.random.randn(),
                        "jockey_id": f"j{horse_num}",
                        "trainer_id": f"t{horse_num}",
                        "created_at": None,
                        "feature_a": np.random.randn(),
                        "feature_b": np.random.randn(),
                        "feature_c": np.random.randn(),
                    })
        df_with_test = pd.concat([mock_training_df, pd.DataFrame(extra_rows)], ignore_index=True)
        mock_fetch.return_value = df_with_test

        with tempfile.TemporaryDirectory() as tmpdir:
            # test期間は2026-01-15〜2026-02-13（test_days=30）。calibration_days=7を
            # 指定すると、フィットに使えるのは先頭7日分＝2026-01-15の1レース日だけになり、
            # 01-22・01-29のレース（ホールドアウト想定）はキャリブレーションに一切使われない。
            train_pipeline(
                project_id="test-project",
                execution_date=datetime.date(2026, 2, 13),
                config=mock_config,
                output_dir=tmpdir,
                skip_gcs_upload=True,
                test_days=30,
                calibration_days=7,
            )

        assert mock_iso.called
        calib_df_arg = mock_iso.call_args.args[0]
        race_dates = {rid.split("_")[1] for rid in calib_df_arg["race_id"].unique()}
        assert race_dates == {"20260115"}
        assert "20260122" not in race_dates
        assert "20260129" not in race_dates

    @patch("src.models.train.fetch_training_data")
    def test_train_pipeline_calibration_days_validation_errors(
        self, mock_fetch, mock_config, mock_training_df
    ):
        """calibration_daysの引数バリデーション（Issue #430追加修正）"""
        mock_fetch.return_value = mock_training_df

        with tempfile.TemporaryDirectory() as tmpdir:
            # test_days=0の場合にcalibration_daysを指定するのは無効な組み合わせ
            with pytest.raises(ValueError, match="test_days>0"):
                train_pipeline(
                    project_id="test-project",
                    execution_date=datetime.date(2026, 2, 13),
                    config=mock_config,
                    output_dir=tmpdir,
                    skip_gcs_upload=True,
                    calibration_days=7,
                )
            # calibration_days が test_days を超えるのも無効
            with pytest.raises(ValueError, match="test_days 以下"):
                train_pipeline(
                    project_id="test-project",
                    execution_date=datetime.date(2026, 2, 13),
                    config=mock_config,
                    output_dir=tmpdir,
                    skip_gcs_upload=True,
                    test_days=30,
                    calibration_days=31,
                )

    @patch("src.models.train.fetch_training_data_from_sql")
    def test_train_pipeline_use_feature_sql(self, mock_fetch_sql, mock_config, mock_training_df):
        """use_feature_sql=True の場合、fetch_training_data_from_sql が呼ばれること（Issue #328）"""
        mock_fetch_sql.return_value = mock_training_df

        with tempfile.TemporaryDirectory() as tmpdir:
            result = train_pipeline(
                project_id="test-project",
                execution_date=datetime.date(2026, 2, 13),
                config=mock_config,
                output_dir=tmpdir,
                skip_gcs_upload=True,
                use_feature_sql=True,
                start_date="2025-01-01",
                end_date="2026-02-13",
            )

        mock_fetch_sql.assert_called_once_with(
            project_id="test-project",
            start_date="2025-01-01",
            end_date="2026-02-13",
        )
        assert "metrics" in result

    @patch("src.models.train.fetch_training_data_from_sql")
    def test_train_pipeline_use_feature_sql_default_dates(
        self, mock_fetch_sql, mock_config, mock_training_df
    ):
        """use_feature_sql=True かつ start_date/end_date 省略時にデフォルト日付が使われること"""
        mock_fetch_sql.return_value = mock_training_df

        execution_date = datetime.date(2026, 2, 13)
        with tempfile.TemporaryDirectory() as tmpdir:
            train_pipeline(
                project_id="test-project",
                execution_date=execution_date,
                config=mock_config,
                output_dir=tmpdir,
                skip_gcs_upload=True,
                use_feature_sql=True,
            )

        mock_fetch_sql.assert_called_once_with(
            project_id="test-project",
            start_date="2016-01-01",
            end_date=execution_date.isoformat(),
        )

    @patch("src.models.train.fetch_training_data")
    def test_train_pipeline_default_uses_bq_table(self, mock_fetch, mock_config, mock_training_df):
        """use_feature_sql=False（デフォルト）の場合は fetch_training_data が呼ばれること"""
        mock_fetch.return_value = mock_training_df

        with tempfile.TemporaryDirectory() as tmpdir:
            train_pipeline(
                project_id="test-project",
                execution_date=datetime.date(2026, 2, 13),
                config=mock_config,
                output_dir=tmpdir,
                skip_gcs_upload=True,
            )

        mock_fetch.assert_called_once()

    @patch("src.models.train.fetch_training_data")
    def test_train_pipeline_with_tuning(self, mock_fetch, mock_config, mock_training_df):
        """チューニングモードで学習パイプラインが動作すること"""
        mock_fetch.return_value = mock_training_df

        # tuning設定を追加
        mock_config["tuning"] = {
            "n_trials": 2,
            "timeout": 60,
            "search_space": {
                "feature_fraction": {
                    "type": "float",
                    "low": 0.5,
                    "high": 1.0,
                },
            },
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            result = train_pipeline(
                project_id="test-project",
                execution_date=datetime.date(2026, 2, 13),
                config=mock_config,
                output_dir=tmpdir,
                skip_gcs_upload=True,
                tune=True,
                n_trials=2,
            )

            assert "metrics" in result
            assert "tuning" in result
            assert result["tuning"]["n_trials"] == 2
            assert 0.0 <= result["tuning"]["best_value"] <= 1.0
            assert "best_params" in result["tuning"]
            assert Path(result["model_path"]).exists()
            # best_params JSONファイルも保存されていること
            date_str = datetime.date(2026, 2, 13).strftime("%Y%m%d")
            params_path = Path(tmpdir) / f"best_params_ranker_multi_{date_str}.json"
            assert params_path.exists()


class TestFinishTimeLeakExcluded:
    """finish_time（当該レース走破タイム）の学習リーク除外テスト（Issue #402）

    finish_time はレース後にのみ確定する情報であり、説明変数に含めると
    リーク（学習時に効くが推論時は全馬NaN）となる。本番設定および
    build_feature_matrix の両方で説明変数から除外されることを保証する。
    """

    def test_finish_time_in_production_exclude_columns(self):
        """本番 model_config.yaml の exclude_columns に finish_time が含まれる"""
        config = load_config(str(CONFIG_PATH))
        exclude = config["data"]["exclude_columns"]
        assert "finish_time" in exclude, (
            "finish_time が exclude_columns に無い。リーク特徴量として混入する（Issue #402）"
        )
        # ラベルも引き続き除外されていること
        assert "finish_position" in exclude

    def test_build_feature_matrix_drops_finish_time(self):
        """build_feature_matrix が finish_time を特徴量行列から除外する"""
        df = pd.DataFrame(
            {
                "race_id": ["r1", "r1"],
                "horse_number": [1, 2],
                "finish_position": [1, 2],
                "finish_time": [70.5, 71.2],
                "idm": [50.0, 48.0],
                "course_type": ["turf", "turf"],
            }
        )
        exclude_columns = ["race_id", "finish_position", "finish_time"]
        categorical_columns = ["course_type"]

        X = build_feature_matrix(df, exclude_columns, categorical_columns)

        assert "finish_time" not in X.columns
        assert "finish_position" not in X.columns
        # 正当な特徴量は残る
        assert "idm" in X.columns
        assert "course_type" in X.columns




class TestInferenceConstantColumnsExcluded:
    """推論パスで常に定数になるウィンドウ列の除外テスト（Issue #496）

    前日までの行を参照するウィンドウ列は、本番の推論パス（単日の軽量クエリ）では
    前日までの行がなく補完の定数になり、学習データと値の分布がずれる。
    本番設定で説明変数から外れていることを保証する。
    """

    INFERENCE_CONSTANT_COLUMNS = [
        "finish_time_normalized",
        "last_3f_normalized",
        "course_pace_score",
        "gate_style_advantage_score",
        "gate_style_advantage_flag",
        "gate_style_course_te",
    ]

    def test_columns_in_production_exclude_columns(self):
        """本番 model_config.yaml の exclude_columns に6列すべてが含まれる"""
        exclude = load_config(str(CONFIG_PATH))["data"]["exclude_columns"]
        missing = [c for c in self.INFERENCE_CONSTANT_COLUMNS if c not in exclude]
        assert not missing, f"exclude_columns に無い列: {missing}（Issue #496）"

    def test_build_feature_matrix_drops_columns_with_production_config(self):
        """本番設定で build_feature_matrix が6列を特徴量行列から外し、他の列は残す"""
        data_config = load_config(str(CONFIG_PATH))["data"]
        df = pd.DataFrame({c: [0.0, 1.0] for c in self.INFERENCE_CONSTANT_COLUMNS} | {"idm": [50.0, 48.0]})

        X = build_feature_matrix(
            df, data_config["exclude_columns"], data_config.get("categorical_columns", [])
        )

        assert list(X.columns) == ["idm"]
