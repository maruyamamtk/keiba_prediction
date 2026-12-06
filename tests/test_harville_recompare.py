"""scripts/harville_recompare.py の Harville 行列計算（Issue #512）"""
import sys
from itertools import permutations
from pathlib import Path

import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from harville_recompare import pair_tables, strategy_grid  # noqa: E402

from src.backtest.combo_probability import harville_place_probs, pair_joint_probability  # noqa: E402


def _brute_umaren(q: np.ndarray, gamma: float, i: int, j: int) -> float:
    w = q ** gamma / (q ** gamma).sum()
    total = 0.0
    for a, b in permutations((i, j)):
        total += w[a] * w[b] / (1 - w[a])
    return total


@pytest.mark.parametrize("gamma", [1.0, 0.9, 0.8])
def test_pair_tables_matches_reference(gamma):
    q = np.random.default_rng(1).dirichlet(np.ones(9))
    win, wide, umaren = pair_tables(q, gamma)
    w = q ** gamma / (q ** gamma).sum()
    np.testing.assert_allclose(win, w)
    for i in range(9):
        for j in range(i + 1, 9):
            assert wide[i, j] == pytest.approx(pair_joint_probability(q, i, j, gamma=gamma), abs=1e-12)
            assert umaren[i, j] == pytest.approx(_brute_umaren(q, gamma, i, j), abs=1e-12)


def test_pair_tables_sums():
    """ワイドの全ペア合計は3、馬連は1、ワイドの行和は各馬の複勝率の2倍"""
    q = np.random.default_rng(2).dirichlet(np.ones(12))
    _, wide, umaren = pair_tables(q, 1.0)
    assert np.triu(wide, 1).sum() == pytest.approx(3.0)
    assert np.triu(umaren, 1).sum() == pytest.approx(1.0)
    np.testing.assert_allclose(wide.sum(axis=1), 2 * harville_place_probs(q))


def test_strategy_grid_contains_prod():
    cfg = {"expected_return_threshold": 1.88, "min_prob_threshold": 0.25, "top_n": 4}
    grid = strategy_grid(cfg)
    assert grid[0] == {"name": "prod", "er": 1.88, "mp": 0.25, "top_n": 4}
    assert len(grid) == 18
    assert len({g["name"] for g in grid}) == 18


@pytest.mark.parametrize("gamma", [0.9, 0.8])
def test_gamma_has_no_effect_when_inverted_from_place_probs(gamma):
    """複勝率から1着確率を逆算すると、Henery の γ はワイドの確率に効かない（Issue #512）

    Henery モデルは q^γ を正規化した値しか使わないので、どの γ でも逆算は同じ q^γ に行き着く。
    """
    from src.backtest.combo_probability import invert_win_probabilities

    p = np.random.default_rng(3).dirichlet(np.ones(14)) * 3
    p = np.clip(p, None, 0.95)
    p = p * 3 / p.sum()
    q1 = invert_win_probabilities(p, gamma=1.0)
    qg = invert_win_probabilities(p, gamma=gamma)
    _, wide1, _ = pair_tables(q1, 1.0)
    _, wideg, _ = pair_tables(qg, gamma)
    np.testing.assert_allclose(wideg, wide1, atol=1e-8)
