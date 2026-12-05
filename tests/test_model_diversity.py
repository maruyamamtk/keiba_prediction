"""scripts/model_diversity.py のテスト（Issue #493）"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from scipy.stats import spearmanr

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import model_diversity as md  # noqa: E402


def test_race_codes_keeps_order():
    assert md.race_codes(pd.Series(["B", "B", "A", "C", "C"])).tolist() == [0, 0, 1, 2, 2]


def test_race_z_within_race_and_constant():
    codes = np.array([0, 0, 0, 1, 1])
    z = md.race_z(codes, np.array([1.0, 2.0, 3.0, 5.0, 5.0]))
    np.testing.assert_allclose(z[:3], [-np.sqrt(1.5), 0.0, np.sqrt(1.5)])
    assert z[3:].tolist() == [0.0, 0.0]  # 分散 0 のレースは 0


def test_race_z_frame_nan_and_clip():
    codes = np.array([0, 0, 0, 1, 1, 1])
    X = pd.DataFrame({"a": [1.0, np.nan, 3.0, 0.0, 0.0, 0.0], "b": [0, 0, 0, 0, 0, 100.0]})
    z = md.race_z_frame(codes, X)
    assert z.dtype == np.float32
    np.testing.assert_allclose(z[:3, 0], [-1.0, 0.0, 1.0])  # 欠損は 0（レース平均）
    assert z[3:, 0].tolist() == [0.0, 0.0, 0.0]
    assert np.abs(z).max() <= md.Z_CLIP


def test_race_spearman_matches_scipy():
    rng = np.random.default_rng(0)
    codes = np.repeat(np.arange(30), 8)
    a = rng.normal(size=len(codes))
    b = a + rng.normal(size=len(codes))
    expect = np.mean([spearmanr(a[codes == r], b[codes == r])[0] for r in range(30)])
    assert md.race_spearman(codes, a, b) == pytest.approx(expect)
    assert md.race_spearman(codes, a, a) == pytest.approx(1.0)
    assert md.race_spearman(codes, a, -a) == pytest.approx(-1.0)


def test_race_spearman_skips_small_races():
    codes = np.array([0, 0, 1, 1, 1])
    a = np.array([1.0, 2.0, 1.0, 2.0, 3.0])
    assert md.race_spearman(codes, a, -a) == pytest.approx(-1.0)  # 2頭のレースは除く


def test_ndcg5_ignores_scratched():
    # レース A の取消馬（着順0）はスコアが最高でも結果に影響しない
    pos = np.array([1, 2, 3, 0, 1, 2])
    codes = np.array([0, 0, 0, 0, 1, 1])
    perfect = np.array([3.0, 2.0, 1.0, 9.0, 2.0, 1.0])
    assert md.ndcg5(pos, codes, perfect) == pytest.approx(1.0)
    assert md.ndcg5(pos, codes, -perfect) < 1.0


def test_simplex_grid():
    g = md.simplex_grid(3, step=0.5, first_min=0.5)
    assert all(abs(w.sum() - 1) < 1e-9 for w in g)
    assert all(w[0] >= 0.5 for w in g)
    assert sorted(map(tuple, g)) == [(0.5, 0.0, 0.5), (0.5, 0.5, 0.0), (1.0, 0.0, 0.0)]


def test_best_weights_picks_informative_model():
    rng = np.random.default_rng(1)
    codes = np.repeat(np.arange(200), 10)
    truth = rng.normal(size=len(codes))
    pos = pd.Series(-truth).groupby(codes).rank().astype(int).values  # truth が大きいほど上位
    Z = np.column_stack([rng.normal(size=len(codes)), truth])  # 1列目は雑音、2列目が正解
    grid = [np.array([1 - x, x]) for x in (0.0, 0.5, 1.0)]
    assert md.best_weights(Z, pos, codes, grid).tolist() == [0.0, 1.0]


def test_crossfit_weights_use_other_half():
    """前半の重みは後半のデータだけで決まる（前半のデータを変えても後半の重みは同じ）"""
    rng = np.random.default_rng(2)
    codes = np.repeat(np.arange(100), 10)
    half = (codes >= 50).astype(int)
    truth = rng.normal(size=len(codes))
    pos = pd.Series(-truth).groupby(codes).rank().astype(int).values
    Z = np.column_stack([truth, rng.normal(size=len(codes))])
    grid = [np.array([1 - x, x]) for x in (0.0, 1.0)]
    _, info = md.crossfit_scores(Z, pos, codes, half, "weights", grid)
    Z2 = Z.copy()
    Z2[half == 0, 0] = -Z2[half == 0, 0]  # 前半だけ1列目を壊す → 後半に使う重み（info[1]）が変わる
    _, info2 = md.crossfit_scores(Z2, pos, codes, half, "weights", grid)
    assert info[0] == info2[0]  # 前半に使う重みは後半から決まる
    assert info[1] != info2[1]


def test_stack_features_shape():
    codes = np.array([0, 0, 1, 1, 1])
    Z = np.array([[1.0, 0.0], [-1.0, 0.0], [1.0, 2.0], [0.0, 1.0], [-1.0, 0.0]])
    F = md.stack_features(Z, codes)
    assert F.shape == (5, 5)
    np.testing.assert_allclose(F[:, 2], [0.5, 1.0, 1 / 3, 2 / 3, 1.0])  # 順位の割合（1位 = 1/頭数）
    assert F[:, 4].tolist() == [2, 2, 3, 3, 3]


def test_crossfit_iteration_selects_on_other_half():
    """前半に使う木の数は後半で決まる。後半でだけ良い段（k=20）は前半に使われる"""
    days = pd.to_datetime(["2026-01-01"] * 6 + ["2026-02-01"] * 6)
    meta = pd.DataFrame({"race_id": np.repeat(["A", "B", "C", "D"], 3), "race_date": days,
                         "finish_position": [1, 2, 3] * 4})
    good = np.array([3.0, 2.0, 1.0] * 4)
    bad = -good
    stages = {10: np.where(np.arange(12) < 6, good, bad), 20: np.where(np.arange(12) < 6, bad, good)}
    score, chosen = md.crossfit_iteration(stages, meta)
    assert chosen == [20, 10]  # 前半(0)には後半で良い 20、後半(1)には前半で良い 10
    np.testing.assert_allclose(score, bad)  # 交差させると両方の半分で悪い段を使う


def test_stage_points():
    assert md.stage_points(25) == [10, 20, 25]
    assert md.stage_points(20) == [10, 20]
