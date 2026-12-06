from math import comb

import numpy as np
import pytest

from src.backtest.combo_probability import harville_place_probs, pair_joint_probability
from src.backtest.ticket_builder import (
    box,
    formation,
    hit_mask,
    nagashi,
    outcome_tensor,
    ticket_probs,
    union_hit_prob,
)


@pytest.mark.parametrize("n,bet_type,k", [(4, "wide", 2), (5, "umaren", 2), (5, "sanrenpuku", 3), (3, "win", 1)])
def test_box_counts(n, bet_type, k):
    t = box(list(range(1, n + 1)), bet_type)
    assert len(t) == comb(n, k)
    assert len(set(t)) == len(t)


def test_nagashi_counts():
    # 軸1頭 → 相手5頭: ワイド5点・三連複 C(5,2)=10点
    assert len(nagashi([3], [1, 2, 4, 5, 6], "wide")) == 5
    assert len(nagashi([3], [1, 2, 4, 5, 6], "sanrenpuku")) == 10
    # 軸2頭 → 相手4頭: 三連複4点。相手に軸が混ざっても数えない
    t = nagashi([3, 7], [1, 2, 3, 4, 5], "sanrenpuku")
    assert len(t) == 4 and all(3 in x and 7 in x for x in t)
    with pytest.raises(ValueError):
        nagashi([1, 2], [3, 4], "wide")


def test_formation_counts_by_hand():
    # 馬連 1列目{1,2} × 2列目{1,2,3,4}: 1-2,1-3,1-4,2-3,2-4 の5点（1-1 は除き 1-2 と 2-1 は同じ）
    assert formation([[1, 2], [1, 2, 3, 4]], "umaren") == [(1, 2), (1, 3), (1, 4), (2, 3), (2, 4)]
    # 三連複 {1} × {2,3} × {2,3,4,5}: 1-2-3,1-2-4,1-2-5,1-3-4,1-3-5 の5点
    assert len(formation([[1], [2, 3], [2, 3, 4, 5]], "sanrenpuku")) == 5
    with pytest.raises(ValueError):
        formation([[1], [2]], "sanrenpuku")


@pytest.fixture
def race():
    q = np.array([0.35, 0.25, 0.15, 0.1, 0.08, 0.07])
    return q, [2, 4, 5, 7, 9, 11], outcome_tensor(q)


def test_outcome_tensor_sums_to_one(race):
    q, _, p = race
    assert p.sum() == pytest.approx(1.0)
    assert p.sum(axis=(1, 2)) == pytest.approx(q)


def test_ticket_probs_match_closed_forms(race):
    q, hn, p = race
    place = ticket_probs([(h,) for h in hn], "place", hn, p)
    assert place == pytest.approx(harville_place_probs(q))
    assert ticket_probs([(h,) for h in hn], "win", hn, p) == pytest.approx(q)
    w = ticket_probs([(2, 4)], "wide", hn, p)[0]
    assert w == pytest.approx(pair_joint_probability(q, 0, 1))
    um = ticket_probs([(2, 4)], "umaren", hn, p)[0]
    assert um == pytest.approx(q[0] * q[1] / (1 - q[0]) + q[1] * q[0] / (1 - q[1]))


def test_union_prob_handles_simultaneous_hits(race):
    _, hn, p = race
    # ワイドのボックス: 和集合の確率は点ごとの和より小さい（同時に当たる着順がある）
    t = box(hn[:3], "wide")
    assert union_hit_prob(t, "wide", hn, p) < ticket_probs(t, "wide", hn, p).sum()
    # 全頭の三連複ボックスは必ず当たる。馬連の全組も同じ
    assert union_hit_prob(box(hn, "sanrenpuku"), "sanrenpuku", hn, p) == pytest.approx(1.0)
    assert union_hit_prob(box(hn, "umaren"), "umaren", hn, p) == pytest.approx(1.0)
    # 馬連・三連複・単勝は点どうしが排反なので、和集合 = 点ごとの和
    t = box(hn[:4], "umaren")
    assert union_hit_prob(t, "umaren", hn, p) == pytest.approx(ticket_probs(t, "umaren", hn, p).sum())


def test_hit_mask_empty():
    assert not hit_mask([], "wide", [1, 2, 3]).any()


def test_prob_tables_match_ticket_probs(race):
    from src.backtest.ticket_builder import lookup_prob, prob_tables

    q, hn, p = race
    tb = prob_tables(q)
    pos = {h: i for i, h in enumerate(hn)}
    for bt in ("win", "place", "wide", "umaren", "sanrenpuku"):
        t = box(hn, bt)
        assert [lookup_prob(tb, x, bt, pos) for x in t] == pytest.approx(list(ticket_probs(t, bt, hn, p)))
