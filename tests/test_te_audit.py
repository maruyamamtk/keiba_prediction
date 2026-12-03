"""scripts/te_audit.py（Issue #491: 既存 TE の点検）のテスト。"""
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd

_root = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("te_audit", _root / "scripts" / "te_audit.py")
ta = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ta)

SQL = (_root / "src/ml/features/feature_query_raw.sql").read_text(encoding="utf-8")


# ---------------------------------------------------------------- SQL の解析
def test_parse_te_definitions_reads_keys_m_frame_and_mask():
    d = ta.parse_te_definitions(SQL).drop_duplicates("name").set_index("name")
    j = d.loc["jockey_course_type_distance_venue_te"]
    assert j["keys"] == "jockey_code,course_type,distance,venue_code"
    assert (j.m, j.frame, j.frame_end) == (10.0, "1826", "1 preceding")
    assert (j.mask_count, j.mask_min) == ("jockey_count", 3)
    assert d.loc["jockey_te", "mask_min"] == 20
    assert d.loc["mare_te", "frame"] == "unbounded"
    assert d.loc["jockey_horse_combo_te_raw", "m"] == 5.0


def test_all_parsed_te_windows_end_before_the_race_day():
    d = ta.parse_te_definitions(SQL)
    assert len(d) > 60
    assert (d.frame_end == "1 preceding").all()


def test_family_specs_puts_the_whole_entity_te_first():
    specs = ta.family_specs(ta.parse_te_definitions(SQL))
    assert [len(specs[f]) for f in ta.FAMILIES] == [9, 9, 9, 9, 13]
    for fam, sps in specs.items():
        assert sps[0]["name"] == f"{fam}_te" and sps[0]["suffix"] == ""
        assert all(sp["suffix"] in ta.PARENT for sp in sps[1:])
    assert specs["mare"][0]["window"] is None
    assert specs["horse"][-1]["keys"] == ["horse_id", "weight_carried_change_type"]


def test_extract_cte_returns_balanced_body():
    body = ta.extract_cte(SQL, "temp_te_history_base")
    assert body.startswith("temp_te_history_base as (")
    assert body.count("(") == body.count(")")
    assert "from temp_te_history_raw" in body


# ---------------------------------------------------------------- as-of 集計
def _naive(gid, day, y, window, include_today=False):
    n, s = np.zeros(len(gid)), np.zeros(len(gid))
    for i in range(len(gid)):
        lo = -np.inf if window is None else day[i] - window
        hi = day[i] if include_today else day[i] - 1
        m = (gid == gid[i]) & (day >= lo) & (day <= hi)
        n[i], s[i] = m.sum(), y[m].sum()
    return n, s


def test_asof_sums_matches_naive_window_and_excludes_same_day():
    rng = np.random.default_rng(0)
    gid = rng.integers(0, 4, 300)
    day = rng.integers(16000, 16060, 300)  # 同じ日に同じグループの行が複数ある
    y = rng.integers(0, 2, 300).astype(float)
    for window in (7, 30, None):
        for today in (False, True):
            n, s = ta.asof_sums(gid, day, y, window, include_today=today)
            n0, s0 = _naive(gid, day, y, window, today)
            np.testing.assert_array_equal(n, n0)
            np.testing.assert_array_equal(s, s0)


def test_smooth_shrinks_toward_prior():
    assert ta.smooth(np.array([0.0]), np.array([0.0]), 10, 0.2)[0] == 0.2
    v = ta.smooth(np.array([10.0]), np.array([10.0]), 10, 0.2)[0]
    assert v == (10 + 2) / 20


# ---------------------------------------------------------------- 派生列（SQL と同じ規則）
def test_race_rank_desc_puts_nulls_last_with_shared_rank():
    race = pd.Series(["a", "a", "a", "a", "b"])
    x = pd.Series([0.3, np.nan, 0.5, 0.3, np.nan])
    assert ta.race_rank_desc(race, x).tolist() == [2.0, 4.0, 1.0, 2.0, 1.0]


def test_race_median_fill_uses_race_median_then_default():
    race = pd.Series(["a", "a", "a", "b"])
    x = pd.Series([0.1, np.nan, 0.3, np.nan])
    assert ta.race_median_fill(race, x, 0.22).tolist() == [0.1, 0.2, 0.3, 0.22]


def test_prior_mean_excl_averages_only_earlier_non_null_rows():
    horse = pd.Series(["h", "h", "h", "h", "k"], index=[10, 11, 12, 13, 14])
    date = pd.Series(pd.to_datetime(["2020-01-03", "2020-01-01", "2020-01-02", "2020-01-04", "2020-01-01"]),
                     index=horse.index)
    x = pd.Series([3.0, 1.0, np.nan, 5.0, 9.0], index=horse.index)
    out = ta.prior_mean_excl(horse, date, x)
    # 日付順: 11(1.0) → 12(NaN) → 10(3.0) → 13(5.0)
    assert np.isnan(out[11]) and out[12] == 1.0 and out[10] == 1.0 and out[13] == 2.0
    assert np.isnan(out[14])


# ---------------------------------------------------------------- 経験ベイズ
def test_eb_m_recovers_beta_binomial_prior_strength():
    rng = np.random.default_rng(1)
    p, m_true = 0.2, 25.0
    rates = rng.beta(p * m_true, (1 - p) * m_true, 20000)
    n = rng.integers(20, 200, 20000)
    s = rng.binomial(n, rates).astype(float)
    tau2, m = ta.eb_m(n.astype(float), s, np.full(len(n), p))
    assert abs(m - (m_true + 1)) / (m_true + 1) < 0.15  # 積率法の m* = p(1-p)/τ² は m+1 に当たる


def test_eb_m_is_infinite_when_levels_do_not_differ():
    rng = np.random.default_rng(2)
    n = rng.integers(20, 200, 5000)
    s = rng.binomial(n, 0.2).astype(float)
    _, m = ta.eb_m(n.astype(float), s, np.full(len(n), 0.2))
    assert m > 500


# ---------------------------------------------------------------- 案の計算
def _toy_history():
    rows = []
    for d in range(30):
        for horse, ct in (("h1", "turf"), ("h2", "dirt")):
            rows.append({"race_id": f"r{d}{horse}", "horse_number": 1, "horse_id": horse,
                         "race_date": pd.Timestamp("2020-01-01") + pd.Timedelta(days=d),
                         "jockey_code": "j1", "course_type": ct if d % 3 else "turf",
                         "is_top3": int(d % 2 == 0)})
    h = pd.DataFrame(rows)
    h["day"] = (h.race_date - pd.Timestamp("1970-01-01")).dt.days
    return h


def _toy_specs():
    return [
        {"name": "jockey_te", "suffix": "", "keys": ["jockey_code"], "m": 10.0, "window": 1826,
         "mask_count": "jockey_count", "mask_min": 20},
        {"name": "jockey_course_type_te", "suffix": "course_type", "keys": ["jockey_code", "course_type"],
         "m": 10.0, "window": 1826, "mask_count": "jockey_count", "mask_min": 20},
    ]


def test_compute_family_base_masks_by_entity_count():
    h = _toy_history()
    v = ta.compute_family(h, _toy_specs(), 0.2)
    n = v["n_jockey_te"].values
    assert np.isnan(v["jockey_te"].values[n < 20]).all()
    assert not np.isnan(v["jockey_te"].values[n >= 20]).any()


def test_compute_family_merge_and_hier_fall_back_to_parent():
    h = _toy_history()
    specs = _toy_specs()
    base = ta.compute_family(h, specs, 0.2)
    merged = ta.compute_family(h, specs, 0.2, arm="merge")
    small = (base["n_jockey_course_type_te"].values < ta.MERGE_MIN) & ~np.isnan(base["jockey_te"].values)
    np.testing.assert_allclose(merged["jockey_course_type_te"].values[small], base["jockey_te"].values[small])
    big = (base["n_jockey_course_type_te"].values >= ta.MERGE_MIN) & ~np.isnan(base["jockey_te"].values)
    np.testing.assert_allclose(merged["jockey_course_type_te"].values[big],
                               base["jockey_course_type_te"].values[big])
    m_star = {"jockey_te": {"m_global": 10.0, "m_parent": 1e9},
              "jockey_course_type_te": {"m_global": 10.0, "m_parent": 1e9}}
    hier = ta.compute_family(h, specs, 0.2, arm="hier", m_star=m_star)
    ok = ~np.isnan(hier["jockey_te"].values)
    np.testing.assert_allclose(hier["jockey_course_type_te"].values[ok], hier["jockey_te"].values[ok], atol=1e-6)


def test_build_final_columns_follows_sql_rules():
    h = pd.DataFrame({"race_id": ["r1", "r1", "r1"], "horse_number": [1, 2, 3], "horse_id": ["a", "b", "c"],
                      "race_date": pd.to_datetime(["2020-01-01"] * 3)})
    vals = {"jockey": {"jockey_te": pd.Series([0.3, 0.2, np.nan]),
                       "jockey_course_type_te": pd.Series([0.4, np.nan, np.nan])}}
    specs = {"jockey": _toy_specs()}
    # training_data には h にない行（取消など）もある
    td = pd.DataFrame({"race_id": ["r1", "r1", "r1", "r1"], "horse_number": [3, 1, 2, 9]})
    cols = {"jockey_te", "jockey_te_rank", "jockey_course_type_te", "jockey_course_type_te_diff",
            "jockey_course_type_te_diff_rank"}
    out = ta.build_final_columns(h, vals, specs, td, cols)
    assert out.index.equals(td.index)
    assert out["jockey_te"].tolist() == [0.25, 0.3, 0.2, 0.25]           # 欠損はレースの中央値
    assert out["jockey_te_rank"].tolist() == [2.0, 1.0, 4.0, 2.0]        # 補完後の値で順位
    assert out["jockey_course_type_te"].tolist() == [0.4, 0.4, 0.4, 0.4]
    np.testing.assert_allclose(out["jockey_course_type_te_diff"], [0.1, 0.1, 0.1, 0.1])  # 生値の差、欠損は中央値
