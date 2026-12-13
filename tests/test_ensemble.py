"""再学習版モデルの複勝率アンサンブル（Issue #549）のテスト"""

from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

from src.models.calibration import apply_model_calibration
from src.models.ensemble import (
    EnsembleSettings,
    cli_model_paths,
    ensemble_label,
    load_ensemble_settings,
    load_rankers,
    model_version,
    predict_ensemble,
    resolve_production_model_paths,
    select_ensemble_paths,
)
from src.models.lgbm_ranker_multi import JRA_PRIZE_WEIGHTS, LGBMRankerMulti, LGBMRankerMultiConfig
from src.models.train import build_feature_matrix

BUCKET = "gs://p-keiba-models/lgbm_ranker_multi"


def _uri(v: str) -> str:
    return f"{BUCKET}/{v}/lgbm_ranker_multi_{v}.txt"


CANDIDATES = [_uri(v) for v in ["20260615", "20260908", "20260927", "20261207", "20270104", "20270201"]]

CONFIG = {
    "data": {
        "exclude_columns": ["race_id", "horse_id", "race_date", "finish_position", "finish_time_normalized"],
        "categorical_columns": [],
    },
}


class TestSelectEnsemblePaths:
    def test_disabled_returns_latest_only(self):
        assert select_ensemble_paths(CANDIDATES, EnsembleSettings(enabled=False)) == [_uri("20270201")]

    def test_enabled_uses_recent_models_since_min_version(self):
        got = select_ensemble_paths(CANDIDATES, EnsembleSettings(enabled=True, max_models=3))
        assert got == [_uri("20261207"), _uri("20270104"), _uri("20270201")]

    def test_min_version_excludes_older_models(self):
        got = select_ensemble_paths(CANDIDATES[:4], EnsembleSettings(enabled=True, max_models=5))
        assert got == [_uri("20260927"), _uri("20261207")]

    def test_exclude_list(self):
        settings = EnsembleSettings(enabled=True, max_models=2, exclude=["20270201"])
        assert select_ensemble_paths(CANDIDATES, settings) == [_uri("20261207"), _uri("20270104")]

    def test_explicit_models_override(self):
        settings = EnsembleSettings(enabled=True, models=["20261207", "20260908"])
        assert select_ensemble_paths(CANDIDATES, settings) == [_uri("20260908"), _uri("20261207")]

    def test_explicit_model_missing_raises(self):
        with pytest.raises(FileNotFoundError):
            select_ensemble_paths(CANDIDATES, EnsembleSettings(enabled=True, models=["20250101"]))

    def test_no_eligible_model_raises(self):
        with pytest.raises(FileNotFoundError):
            select_ensemble_paths(CANDIDATES[:2], EnsembleSettings(enabled=True))


class TestSettingsAndLabels:
    def test_missing_section_is_disabled(self):
        s = load_ensemble_settings({})
        assert s.enabled is False and s.min_version == "20260927" and s.max_models == 3

    def test_load_section(self):
        s = load_ensemble_settings({"ensemble": {"enabled": True, "max_models": 2, "models": [], "exclude": [20261207]}})
        assert s.enabled and s.max_models == 2 and s.models is None and s.exclude == ["20261207"]

    def test_model_version(self):
        assert model_version(_uri("20261207")) == "20261207"
        assert model_version("models/lgbm_ranker_multi_20270104.txt") == "20270104"
        assert model_version("/tmp/x/model.txt") == "model"

    def test_ensemble_label_sorted(self):
        assert ensemble_label([_uri("20261207"), _uri("20260927")]) == "20260927+20261207"


class TestResolvePaths:
    @patch("src.models.ensemble.list_model_uris", return_value=CANDIDATES[:4])
    def test_local_candidate_is_added(self, _mock):
        config = {"ensemble": {"enabled": True, "max_models": 3}}
        got = resolve_production_model_paths("p", config, extra_paths=["models/lgbm_ranker_multi_20270104.txt"])
        assert got == [_uri("20260927"), _uri("20261207"), "models/lgbm_ranker_multi_20270104.txt"]

    @patch("src.models.ensemble.list_model_uris", return_value=CANDIDATES[:4])
    def test_cli_ensemble_forces_enabled(self, _mock):
        config = {"ensemble": {"enabled": False}}
        assert cli_model_paths(None, True, "p", config) == [_uri("20260927"), _uri("20261207")]

    def test_cli_plain_paths(self):
        assert cli_model_paths(["a.txt", "b.txt"], False, "p", {}) == ["a.txt", "b.txt"]
        with pytest.raises(ValueError):
            cli_model_paths(None, False, "p", {})


def _train_model(tmp_path, name: str, seed: int, extra_feature: bool = False) -> str:
    rng = np.random.default_rng(seed)
    n_races, n_horses = 30, 10
    n = n_races * n_horses
    X = pd.DataFrame({
        "feature_a": rng.normal(size=n),
        "feature_b": rng.normal(size=n),
        "feature_c": rng.normal(size=n),
    })
    if extra_feature:
        X["finish_time_normalized"] = rng.normal(size=n)
    positions = np.concatenate([rng.permutation(n_horses) + 1 for _ in range(n_races)])
    y = np.array([JRA_PRIZE_WEIGHTS.get(int(p), 0) for p in positions])
    groups = [n_horses] * n_races
    cfg = LGBMRankerMultiConfig(num_boost_round=15, early_stopping_rounds=5, log_evaluation=0)
    cfg.params = {**cfg.params, "seed": seed, "min_data_in_leaf": 5}
    ranker = LGBMRankerMulti(config=cfg)
    ranker.train(X, y, groups)
    path = str(tmp_path / f"lgbm_ranker_multi_{name}.txt")
    ranker.save(path)
    return path


@pytest.fixture
def features_df():
    rng = np.random.default_rng(0)
    rows = []
    for r, n_horses in enumerate([12, 8, 5, 2]):
        for h in range(n_horses):
            rows.append({
                "race_id": f"R{r}", "horse_id": f"H{r}_{h}", "race_date": "2026-12-12",
                "feature_a": rng.normal(), "feature_b": rng.normal(), "feature_c": rng.normal(),
                "finish_time_normalized": rng.normal(),
            })
    return pd.DataFrame(rows)


class TestPredictEnsemble:
    def test_single_model_matches_current_path(self, tmp_path, features_df):
        """モデルが1本なら、今の単体推論（build_feature_matrix → predict → apply_model_calibration）と一致する"""
        path = _train_model(tmp_path, "20261207", seed=1)
        rankers = load_rankers([path], project_id="", tmp_dir="")
        got = predict_ensemble(features_df, rankers, CONFIG)

        ranker = rankers[0][1]
        X = build_feature_matrix(features_df, CONFIG["data"]["exclude_columns"], [])
        expected = features_df[["race_id"]].copy()
        expected["pred_score"] = ranker.predict(X)
        expected = apply_model_calibration(expected, ranker)

        np.testing.assert_array_equal(got["pred_score"].to_numpy(), expected["pred_score"].to_numpy())
        np.testing.assert_array_equal(got["win_place_prob"].to_numpy(), expected["win_place_prob"].to_numpy())
        assert got["model_version"].unique().tolist() == ["20261207"]
        assert not [c for c in got.columns if c.startswith("prob_")]

    def test_two_models_average_keeps_race_sum_and_cap(self, tmp_path, features_df):
        paths = [_train_model(tmp_path, "20260927", seed=1), _train_model(tmp_path, "20261207", seed=2)]
        got = predict_ensemble(features_df, load_rankers(paths, "", ""), CONFIG)

        mean = (got["prob_20260927"] + got["prob_20261207"]) / 2
        np.testing.assert_allclose(got["win_place_prob"], mean)
        np.testing.assert_allclose(got["pred_score"], got["win_place_prob"])
        sums = got.groupby(features_df["race_id"])["win_place_prob"].sum()
        sizes = features_df.groupby("race_id").size()
        np.testing.assert_allclose(sums.sort_index(), np.minimum(3, sizes).sort_index().astype(float), atol=1e-9)
        assert (got["win_place_prob"] <= 1 + 1e-12).all()
        assert got["model_version"].unique().tolist() == ["20260927+20261207"]

    def test_excluded_column_is_nan_even_if_model_used_it(self, tmp_path, features_df):
        """#496 の6列（ここでは finish_time_normalized）は、学習に使ったモデルにも NaN で渡す"""
        path = _train_model(tmp_path, "20260927", seed=3, extra_feature=True)
        rankers = load_rankers([path], "", "")
        got = predict_ensemble(features_df, rankers, CONFIG)

        ranker = rankers[0][1]
        X_nan = features_df[["feature_a", "feature_b", "feature_c"]].copy()
        X_nan["finish_time_normalized"] = np.nan
        np.testing.assert_array_equal(got["pred_score"].to_numpy(), ranker.predict(X_nan))

    def test_index_is_preserved(self, tmp_path, features_df):
        path = _train_model(tmp_path, "20261207", seed=1)
        shuffled = features_df.sample(frac=1.0, random_state=0)
        got = predict_ensemble(shuffled, load_rankers([path], "", ""), CONFIG)
        assert got.index.equals(shuffled.index)
