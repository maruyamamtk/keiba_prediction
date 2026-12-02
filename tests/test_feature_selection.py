"""scripts/feature_selection.py（Issue #490）と ab_drop_features.py の @ファイル指定のテスト。"""
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd

_root = Path(__file__).resolve().parents[1] / "scripts"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, _root / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


fs = _load("feature_selection")
ab = _load("ab_drop_features")


def test_shuffle_within_groups_keeps_each_race_multiset():
    y = np.array([120, 90, 70, 0, 0, 120, 90, 70, 15, 10, 0])
    groups = [5, 6]
    out = fs.shuffle_within_groups(y, groups, np.random.default_rng(0))
    assert sorted(out[:5]) == sorted(y[:5])
    assert sorted(out[5:]) == sorted(y[5:])
    # 何回か混ぜれば元と違う並びになる
    outs = [fs.shuffle_within_groups(y, groups, np.random.default_rng(s)) for s in range(5)]
    assert any(not np.array_equal(o, y) for o in outs)


def test_corr_pairs_and_groups():
    rng = np.random.default_rng(0)
    a = rng.normal(size=500)
    df = pd.DataFrame({
        "a": a, "a2": a * 2 + 1e-3 * rng.normal(size=500), "a3": -a,
        "b": rng.normal(size=500), "c": rng.normal(size=500),
    })
    df["c2"] = df["c"] + 1e-3 * rng.normal(size=500)
    pairs = fs.corr_pairs(df.corr())
    got = {frozenset(p) for p in zip(pairs["col_a"], pairs["col_b"])}
    assert got == {frozenset(p) for p in [("a", "a2"), ("a", "a3"), ("a2", "a3"), ("c", "c2")]}
    assert (pairs["r"].abs() > 0.95).all()
    assert fs.corr_groups(pairs) == [["a", "a2", "a3"], ["c", "c2"]]


def test_corr_pairs_ignores_nan():
    corr = pd.DataFrame([[1.0, np.nan], [np.nan, 1.0]], index=["x", "y"], columns=["x", "y"])
    assert fs.corr_pairs(corr).empty


def test_null_stats_frac_and_missing_columns():
    real = pd.Series({"f1": 100.0, "f2": 5.0, "f3": 0.0})
    # f3 は Null で一度も使われていない（列がない）→ 0 として扱う
    null = pd.DataFrame({"f1": [1.0, 2.0, 3.0, 4.0], "f2": [4.0, 5.0, 6.0, 7.0]})
    s = fs.null_stats(real, null)
    assert s.loc["f1", "null_frac_ge"] == 0.0
    assert s.loc["f2", "null_frac_ge"] == 0.75  # 5,6,7 が 5 以上
    assert s.loc["f3", "null_frac_ge"] == 1.0   # 0 >= 0
    assert s.loc["f1", "null_score"] > s.loc["f2", "null_score"] > s.loc["f3", "null_score"]


def test_drop_lists_thresholds_and_corr():
    imp = pd.DataFrame({
        "gain":            [100.0, 10.0, 5.0, 0.0, 50.0],
        "null_frac_ge":    [0.0, 0.6, 1.0, 1.0, 0.2],
        "perm_ndcg5_drop": [0.01, 0.0, 0.0003, -0.001, 0.0005],
        "perm_ndcg5_sd":   [0.001, 0.0, 0.0002, 0.0001, 0.0001],
    }, index=["a", "b", "c", "d", "e"])
    d = fs.drop_lists(imp, [["a", "e"], ["b", "c", "x_not_feature"]])
    assert d["unused"] == ["d"]
    assert d["perm_le0"] == ["b", "d"]
    assert d["null_min"] == ["c", "d"]
    assert d["perm_le2sd"] == ["b", "c", "d"]
    assert d["null_p50"] == ["b", "c", "d"]
    # グループごとに gain 最大（a / b）を残す。特徴量にない列は無視
    assert d["corr95"] == ["e", "c"]
    assert "corr95" not in fs.drop_lists(imp)


def test_ab_parse_drop_columns(tmp_path):
    f = tmp_path / "arm.txt"
    f.write_text("x\n\n y \nz\n")
    assert ab.parse_drop_columns("arm", f"@{f}") == ["x", "y", "z"]
    assert ab.parse_drop_columns("arm", "x,y,") == ["x", "y"]
    assert ab.parse_drop_columns("base", "x,y") == []


class _DummyModel:
    """x の値をそのままスコアにする。カテゴリ列の dtype が変わったら失敗する。"""

    def __init__(self, cat_dtype):
        self.cat_dtype = cat_dtype

    def predict(self, X):
        assert X["c"].dtype == self.cat_dtype
        return X["x"].to_numpy(dtype=float)


def test_permutation_restores_columns_and_keeps_dtype():
    from src.models.train import evaluate_predictions

    X = pd.DataFrame({
        "x": [3.0, 2.0, 1.0, 3.0, 2.0, 1.0],
        "c": pd.Categorical(["a", "b", "a", "b", "a", "b"]),
    }, index=[10, 11, 12, 13, 14, 15])
    fp = np.array([1, 2, 3, 1, 2, 3])
    groups = [3, 3]
    orig = X.copy()
    model = _DummyModel(X["c"].dtype)
    base = evaluate_predictions(fp, model.predict(X), groups)
    res = fs._permutation(model, X, fp, groups, base, ["x", "c", ["x", "c"]], 3, np.random.default_rng(0))
    pd.testing.assert_frame_equal(X, orig)
    # スコアに使わない c を混ぜても低下は 0。x を混ぜると下がる（完全な予測なので低下 >= 0）
    assert res.loc[1, "perm_ndcg5_drop"] == 0.0
    assert res.loc[0, "perm_ndcg5_drop"] >= 0.0
    assert len(res) == 3


def test_model_with_fewer_columns_predicts_from_full_matrix():
    """列を減らして学習したモデルに、推論パスの全列の行列を渡しても同じ予測になる（predict は列名で reindex）。"""
    from src.models.lgbm_ranker_multi import LGBMRankerMulti, LGBMRankerMultiConfig

    rng = np.random.default_rng(0)
    n_races, size = 40, 8
    X = pd.DataFrame({"a": rng.normal(size=n_races * size), "b": rng.normal(size=n_races * size),
                      "dropped": rng.normal(size=n_races * size)})
    y = np.tile(np.array([120, 90, 70, 15, 10, 0, 0, 0]), n_races)
    groups = [size] * n_races
    r = LGBMRankerMulti(LGBMRankerMultiConfig(
        params={**LGBMRankerMultiConfig().params, "verbose": -1, "min_data_in_leaf": 5},
        num_boost_round=5, log_evaluation=0))
    r.train(X[["a", "b"]], y, groups)
    np.testing.assert_allclose(r.predict(X), r.predict(X[["a", "b"]]))
    np.testing.assert_allclose(r.predict(X[["dropped", "b", "a"]]), r.predict(X[["a", "b"]]))
