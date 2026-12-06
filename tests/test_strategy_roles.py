"""Issue #518: 人気と過小評価の分類オプション。既定値では今の買い目と完全に一致すること"""

from itertools import combinations

import numpy as np
import pandas as pd
import pytest

from src.backtest.strategy import DEFAULT_ROLE_OPTIONS, compute_roles, select_base_bets, select_bets_for_race


def _race(seed: int, n: int = 12):
    rng = np.random.default_rng(seed)
    p = np.sort(rng.dirichlet(np.ones(n) * 0.7) * 3.0)[::-1].clip(0.01, 0.9)
    # 市場は確率を少し崩したオッズを付ける（過小評価・過大評価の馬が混ざる）
    noise = np.exp(rng.normal(0, 0.5, n))
    win_odds = np.round(0.8 / (p / 3 * noise / (p / 3 * noise).sum()), 1)
    place_odds = np.round(np.clip(0.8 / (p * noise.clip(0.5, 2)), 1.1, None), 1)
    df = pd.DataFrame({"horse_id": [f"h{i}" for i in range(n)], "horse_number": np.arange(1, n + 1),
                       "win_place_prob": p, "odds": place_odds, "win_odds": win_odds})
    rows = []
    for bt, k, pay in (("wide", 2, 0.775), ("umaren", 2, 0.775), ("sanrenpuku", 3, 0.75)):
        for c in combinations(range(n), k):
            prob = np.prod(p[list(c)]) / (3 if k == 2 else 9)
            odds = round(pay / prob * float(rng.uniform(0.6, 1.6)), 1)
            rows.append({"bet_type": bt, "horse_number_1": c[0] + 1, "horse_number_2": c[1] + 1,
                         "horse_number_3": c[2] + 1 if k == 3 else None, "odds_value": odds})
    return df, pd.DataFrame(rows)


KW = dict(budget_per_race=2000, expected_return_threshold=1.2, min_prob_threshold=0.1, top_n=5,
          enabled_bet_types=["place", "wide", "umaren"])


def _keys(bets):
    return sorted((b["bet_type"], tuple(b["horse_numbers"]), b["bet_amount"]) for b in bets)


@pytest.mark.parametrize("seed", range(8))
@pytest.mark.parametrize("use_harville", [False, True])
def test_default_options_match_current_bets(seed, use_harville):
    race, combo = _race(seed)
    base = select_bets_for_race(race, combo, use_harville=use_harville, **KW)
    assert _keys(select_bets_for_race(race, combo, use_harville=use_harville, role_options=None, **KW)) == _keys(base)
    # 全オプションが中立の値なら、分類を計算しても買い目は変わらない
    assert _keys(select_bets_for_race(race, combo, use_harville=use_harville,
                                      role_options=dict(DEFAULT_ROLE_OPTIONS), **KW)) == _keys(base)


def test_compute_roles():
    race, _ = _race(0)
    r = compute_roles(race, 0.25)
    assert set(r["role"]) <= set("ABCDEF")
    assert (r.loc[r["pop_rank"] <= 3, "role"].isin(["A", "B"])).all()
    assert (r["uv"] == r["role"].isin(["A", "C", "E"])).all()


def _uv(race):
    r = compute_roles(race, DEFAULT_ROLE_OPTIONS["uv_threshold"])
    return set(r.loc[r["uv"], "horse_number"]), r


@pytest.mark.parametrize("seed", range(8))
def test_filter_options_keep_only_uv(seed):
    race, combo = _race(seed)
    uv, _ = _uv(race)
    kw = {**KW, "expected_return_threshold": 1.0}
    base = _keys(select_bets_for_race(race, combo, **kw))
    any_ = select_bets_for_race(race, combo, role_options={"combo_require_uv": "any", "place_require_uv": True},
                                **kw)
    assert all(set(b["horse_numbers"]) & uv for b in any_)
    all_ = select_bets_for_race(race, combo, role_options={"combo_require_uv": "all", "place_require_uv": True},
                                **kw)
    assert all(set(b["horse_numbers"]) <= uv for b in all_)
    # 追加フィルタは今の候補（配分前）の部分集合。配分は予算内で点数を絞るので配分前で比べる
    bkw = dict(expected_return_threshold=1.0, min_prob_threshold=0.1, top_n=5,
               enabled_bet_types=["place", "wide", "umaren"])
    cand = {(b["bet_type"], tuple(b["horse_numbers"])) for b in select_base_bets(race, combo, **bkw)}
    filt = select_base_bets(race, combo, role_options={"combo_require_uv": "any", "place_require_uv": True}, **bkw)
    assert {(b["bet_type"], tuple(b["horse_numbers"])) for b in filt} <= cand
    assert base is not None


@pytest.mark.parametrize("seed", range(8))
def test_race_filter(seed):
    race, combo = _race(seed)
    _, r = _uv(race)
    bets = select_bets_for_race(race, combo, role_options={"race_filter": "need_A"}, **KW)
    if "A" not in set(r["role"]):
        assert bets == []
    else:
        assert _keys(bets) == _keys(select_bets_for_race(race, combo, **KW))


def test_threshold_multiplier_changes_bets():
    race, combo = _race(3)
    kw = {**KW, "expected_return_threshold": 1.0}
    bkw = dict(expected_return_threshold=1.0, min_prob_threshold=0.1, top_n=5,
               enabled_bet_types=["place", "wide", "umaren"])
    loose = select_base_bets(race, combo, role_options={"er_mult_uv": 0.8, "er_mult_non_uv": 1.0}, **bkw)
    strict = select_bets_for_race(race, combo, role_options={"er_mult_uv": 1.0, "er_mult_non_uv": 100.0}, **kw)
    uv, _ = _uv(race)
    assert len(loose) >= len(select_base_bets(race, combo, **bkw))
    assert all(set(b["horse_numbers"]) & uv for b in strict)


def test_prioritize_uv_changes_candidates():
    race, combo = _race(5)
    uv, _ = _uv(race)
    kw = {**KW, "expected_return_threshold": 0.5, "top_n": 3}
    bets = select_bets_for_race(race, combo, role_options={"prioritize_uv": True}, **kw)
    horses = {h for b in bets if b["bet_type"] == "wide" for h in b["horse_numbers"]}
    cand = race[race["win_place_prob"] * len(race) / 18 >= kw["min_prob_threshold"]]
    n_uv = len(set(cand["horse_number"]) & uv)
    if n_uv >= 3:
        assert horses <= uv
