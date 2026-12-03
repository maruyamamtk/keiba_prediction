"""scripts/label_objective_ab.py のテスト（Issue #492）"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import label_objective_ab as lo  # noqa: E402


@pytest.fixture
def race_df():
    # レース A: 4頭（1頭取消）、レース B: 3頭
    return pd.DataFrame({
        "race_id": ["A", "A", "A", "A", "B", "B", "B"],
        "finish_position": [1, 2, 3, 0, 2, 1, 3],
        "finish_time": [100.0, 100.5, 101.0, np.nan, 90.2, 90.0, 91.0],
        "result_idm": [60.0, 50.0, 40.0, np.nan, 45.0, 55.0, np.nan],
    })


def test_weight_label_jra_and_flat(race_df):
    pos = lo.finish_positions(race_df)
    assert lo.weight_label(pos, lo.JRA_PRIZE_WEIGHTS).tolist() == [120, 90, 70, 0, 90, 120, 70]
    assert lo.weight_label(pos, lo.TOP3_FLAT_WEIGHTS).tolist() == [120, 120, 120, 0, 120, 120, 120]
    # 4着以下は現行と同じ
    assert lo.TOP3_FLAT_WEIGHTS[4] == lo.JRA_PRIZE_WEIGHTS[4]


def test_time_behind_and_label(race_df):
    tb = lo.time_behind(race_df)
    np.testing.assert_allclose(tb[[0, 1, 2, 4, 5, 6]], [0.0, 0.5, 1.0, 0.2, 0.0, 1.0])
    assert np.isnan(tb[3])
    lab = lo.time_label(race_df)
    assert lab[0] == 120 and lab[5] == 120
    assert lab[1] == round(120 * np.exp(-1))
    assert lab[3] == 0  # 取消


def test_percentile_target(race_df):
    y, w = lo.percentile_target(race_df)
    # A は出走3頭: 1着=1, 2着=0.5, 3着=0、取消は重み0
    np.testing.assert_allclose(y[:3], [1.0, 0.5, 0.0])
    assert w.tolist() == [1, 1, 1, 0, 1, 1, 1]
    np.testing.assert_allclose(y[4:], [0.5, 1.0, 0.0])


def test_idm_target_centers_within_race(race_df):
    y, w = lo.idm_target(race_df)
    np.testing.assert_allclose(y[:3], [10.0, 0.0, -10.0])
    np.testing.assert_allclose(y[4:6], [-5.0, 5.0])
    assert w.tolist() == [1, 1, 1, 0, 1, 1, 0]


def test_make_target_top3_binary(race_df):
    y, w = lo.make_target(race_df, "top3")
    assert y.tolist() == [1, 1, 1, 0, 1, 1, 1]
    assert w is None
    with pytest.raises(ValueError):
        lo.make_target(race_df, "unknown")


def test_combine_two_stage():
    p = lo.combine_two_stage(np.array([0.5, 0.0, 1.0]), np.array([0.4, 0.3, 0.9]))
    np.testing.assert_allclose(p, [0.7, 0.3, 1.0])


def test_arm_params_keeps_eval_and_switches_objective():
    base = {"objective": "lambdarank", "metric": "ndcg", "num_leaves": 22}
    for kind, obj in [("rank", "lambdarank"), ("binary", "binary"), ("two_stage", "binary"),
                      ("regression", "regression")]:
        p = lo.arm_params(base, kind)
        assert p["objective"] == obj
        # ランキングは LightGBM の ndcg、それ以外は NdcgAt（feval）で同じ値を見る
        assert p["metric"] == ("ndcg" if kind == "rank" else "None") and p["ndcg_eval_at"] == [5]
        assert len(p["label_gain"]) == 121 and p["num_leaves"] == 22


def test_all_arms_have_known_labels(race_df):
    for name, arm in lo.ARMS.items():
        if arm.kind != "two_stage":
            lo.make_target(race_df, arm.label)
    assert lo.ARMS["base"].label == "jra" and lo.ARMS["base"].kind == "rank"


def test_crossfit_halves_split_by_day():
    d = pd.Series(pd.to_datetime(["2025-01-01", "2025-01-01", "2025-01-02", "2025-01-03", "2025-01-04"]))
    h = lo.crossfit_halves(d)
    assert h.tolist() == [0, 0, 0, 1, 1]
    # 同じ日は同じ側
    assert len(set(h[d == d.iloc[0]])) == 1


def _toy_preds(n_days=20, seed=0):
    rng = np.random.default_rng(seed)
    rows = []
    for day in range(n_days):
        for r in range(3):
            n = 10
            score = rng.normal(size=n)
            order = np.argsort(-(score + rng.normal(scale=1.0, size=n)))
            pos = np.empty(n, dtype=int)
            pos[order] = np.arange(1, n + 1)
            for i in range(n):
                rows.append({"race_id": f"{day}_{r}", "race_date": pd.Timestamp("2025-01-01") + pd.Timedelta(days=day),
                             "horse_number": i + 1, "finish_position": pos[i], "score": score[i],
                             "prob_direct": 1 / (1 + np.exp(-score[i]))})
    return pd.DataFrame(rows)


@pytest.mark.parametrize("direct", [False, True])
def test_calibrate_crossfit_sums_to_three_and_keeps_order(direct):
    p = _toy_preds()
    prob = lo.calibrate_crossfit(p, "prob_direct" if direct else "score", direct=direct)
    assert np.all((prob >= 0) & (prob <= 1))
    sums = pd.Series(prob).groupby(p["race_id"].values).sum()
    np.testing.assert_allclose(sums.values, 3.0, atol=1e-6)
    # 単調な校正なのでレース内の順位は（同点を除き）逆転しない
    for _, g in p.assign(prob=prob).groupby("race_id"):
        s = g.sort_values("score")
        assert (np.diff(s["prob"].values) >= -1e-9).all()


def test_prob_scores_ignores_scratched():
    s = lo.prob_scores(np.array([1.0, 0.0, 0.5]), np.array([1, 5, 0]))
    assert s["brier"] == pytest.approx(0.0, abs=1e-9)


def test_strategy_grid_includes_production():
    cfg = {"expected_return_threshold": 1.88, "min_prob_threshold": 0.25, "top_n": 4}
    g = lo.strategy_grid(cfg)
    assert g[0]["name"] == "prod" and g[0]["expected_return_threshold"] == 1.88
    assert len(g) == 10 and all(x["top_n"] == 4 for x in g)


def test_ndcg_at_matches_lightgbm():
    """NdcgAt は LightGBM の ndcg@5（label_gain=恒等）と同じ値になる（早期終了の基準をそろえるため）"""
    import lightgbm as lgb

    rng = np.random.default_rng(1)
    groups = [8, 10, 12, 9] * 10
    n = sum(groups)
    X = pd.DataFrame({"a": rng.normal(size=n), "b": rng.normal(size=n)})
    pos = np.concatenate([rng.permutation(g) + 1 for g in groups])
    y = lo.weight_label(pos, lo.JRA_PRIZE_WEIGHTS)
    params = {**lo.arm_params({"verbose": -1, "num_leaves": 4, "min_child_samples": 5}, "rank"),
              "objective": "lambdarank"}
    ev = {}
    lgb.train(params, lgb.Dataset(X, label=y, group=groups), 5,
              valid_sets=[lgb.Dataset(X, label=y, group=groups)], valid_names=["v"],
              callbacks=[lgb.record_evaluation(ev)])
    b = lgb.train(params, lgb.Dataset(X, label=y, group=groups), 5)
    assert lo.NdcgAt(y, groups, 5).value(b.predict(X)) == pytest.approx(ev["v"]["ndcg@5"][-1], abs=1e-12)


def test_ndcg_at_ties_and_no_relevant_race():
    # 同点は元の並び順・正解のないレースは 1
    nd = lo.NdcgAt(np.array([0, 120, 0, 0]), [2, 2], 5)
    assert nd.value(np.array([1.0, 1.0, 0.0, 0.0])) == pytest.approx((1 / np.log2(3) + 1.0) / 2)


def test_load_market_filters_bet_types(tmp_path):
    pd.DataFrame({"race_id": ["1"], "horse_number": [1], "place_odds": [1.5]}).to_parquet(tmp_path / "place_odds.parquet")
    pd.DataFrame({"race_id": ["1", "1"], "bet_type": ["wide", "sanrenpuku"], "odds_value": [3.0, 9.0]}).to_parquet(
        tmp_path / "combo_odds.parquet")
    pd.DataFrame({"race_id": ["1"], "bet_type": ["place"], "payout_amount": [150]}).to_parquet(tmp_path / "payouts.parquet")
    m = lo.load_market(tmp_path, ["place", "wide"])
    assert m["combo"]["bet_type"].tolist() == ["wide"]
    assert (m["combo"]["race_id"] == "1").all()


def test_summarize_backtest_pairs_with_base():
    rows = []
    for arm, rr in [("base", 100.0), ("binary", 110.0)]:
        for seed in (1, 2):
            for strat in ("prod", "er1.2_mp0.1"):
                rows.append({"valid_end": "2026-11-29", "arm": arm, "seed": seed, "calib": "prod", "strategy": strat,
                             "brier": 0.13, "logloss": 0.4, "recovery_rate": rr + seed, "total_bets": 10,
                             "bet_amount": 1000.0, "payout": 10 * (rr + seed)})
    s = lo.summarize_backtest(pd.DataFrame(rows)).set_index("arm")
    assert s.loc["base", "d_grid_vs_base"] == 0
    assert s.loc["binary", "d_grid_vs_base"] == pytest.approx(10.0)
    assert s.loc["binary", "rr_prod"] == pytest.approx(111.5)
