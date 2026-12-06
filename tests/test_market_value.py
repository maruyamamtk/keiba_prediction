import numpy as np
import pandas as pd
import pytest

from src.backtest.market_value import (
    PopularityRates,
    classify_roles,
    market_place_prob,
    market_win_prob,
    place_odds_market_prob,
    place_slots,
    popularity_band,
    popularity_rank,
    undervalue_score,
)


def test_market_win_prob_removes_takeout():
    p = market_win_prob(np.array([2.0, 4.0, 4.0]))  # 逆数の合計 1.0 → そのまま
    assert p == pytest.approx([0.5, 0.25, 0.25])
    q = market_win_prob(np.array([1.6, 3.2, 3.2]))  # 控除込みで逆数の合計 1.25 → 正規化
    assert q.sum() == pytest.approx(1.0)
    assert q == pytest.approx([0.5, 0.25, 0.25])


def test_market_win_prob_nan_when_odds_missing():
    assert np.isnan(market_win_prob(np.array([2.0, np.nan, 3.0]))).all()
    assert np.isnan(market_win_prob(np.array([2.0, 0.0, 3.0]))).all()


def test_market_place_prob_sums_to_three():
    p = market_place_prob(np.array([2.5, 4.0, 6.0, 9.0, 15.0, 30.0, 50.0, 80.0]))
    assert p.sum() == pytest.approx(3.0)
    assert np.all(np.diff(p) < 0)  # 人気順に下がる


def test_place_odds_market_prob_uses_place_slots():
    assert place_slots(8) == 3 and place_slots(7) == 2
    p8 = place_odds_market_prob(np.full(8, 2.0))
    assert p8.sum() == pytest.approx(3.0)
    p6 = place_odds_market_prob(np.full(6, 2.0))
    assert p6.sum() == pytest.approx(2.0)


def test_popularity_rank_and_band():
    r = popularity_rank(np.array([5.0, 1.5, 30.0, 5.0, 12.0, 80.0, 9.0, 40.0]))
    assert list(r) == [2, 1, 6, 2, 5, 8, 4, 7]
    assert list(popularity_band(r)) == ["pop", "pop", "mid", "pop", "mid", "long", "mid", "long"]


def test_popularity_rates_fit_and_lookup():
    rows = []
    for race in range(4):
        for pop in range(1, 11):
            rows.append({"race_id": f"r{race}", "win_popularity": pop,
                         "finish_position": pop if race < 3 else 11 - pop})
    rates = PopularityRates.fit(pd.DataFrame(rows))
    w, pl = rates.lookup(np.array([1, 2, 10]), 10)  # 10頭 → 頭数帯 m
    assert w[0] == pytest.approx(0.75) and pl[0] == pytest.approx(0.75)
    assert w[2] == pytest.approx(0.25)
    w9, _ = rates.lookup(np.array([1]), 9)  # 頭数帯 s は集計にないので NaN
    assert np.isnan(w9[0])


def test_undervalue_score_kinds():
    m, k = np.array([0.3]), np.array([0.2])
    assert undervalue_score(m, k, "ratio")[0] == pytest.approx(1.5)
    assert undervalue_score(m, k, "diff")[0] == pytest.approx(0.1)
    assert undervalue_score(m, k, "logit")[0] == pytest.approx(np.log(0.3 / 0.7) - np.log(0.2 / 0.8))
    with pytest.raises(ValueError):
        undervalue_score(m, k, "x")


def test_classify_roles():
    roles = classify_roles(np.array([1, 3, 4, 6, 7, 12]), np.array([True, False, True, False, True, False]))
    assert list(roles) == ["A", "B", "C", "D", "E", "F"]
