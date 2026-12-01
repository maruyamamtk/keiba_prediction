"""scripts/learning_curve.py の学習データ選択（Issue #489）のテスト。"""
import importlib.util
from pathlib import Path

import pandas as pd

_spec = importlib.util.spec_from_file_location(
    "learning_curve", Path(__file__).resolve().parents[1] / "scripts" / "learning_curve.py")
lc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(lc)


def _races() -> pd.DataFrame:
    # 2016-01-01 から 30 日おきに 1 レース（約 9 年分）
    dates = pd.date_range("2016-01-01", "2025-05-27", freq="30D")
    rows = pd.DataFrame({"race_id": [f"r{i}" for i in range(len(dates))], "race_date": dates})
    # 1レース2頭の行データにして race_table が重複を除くことも確かめる
    return pd.concat([rows, rows]).sort_values("race_date", kind="stable")


def test_race_table_dedupes_and_keeps_order():
    rows = _races()
    t = lc.race_table(rows["race_id"], rows["race_date"])
    assert t["race_id"].is_unique
    assert len(t) == rows["race_id"].nunique()
    assert t["race_date"].is_monotonic_increasing


def test_recent_races_window():
    rows = _races()
    t = lc.race_table(rows["race_id"], rows["race_date"])
    end = t["race_date"].max()
    one = lc.recent_races(t, 1)
    dates = t.set_index("race_id").loc[sorted(one), "race_date"]
    assert dates.min() > end - pd.DateOffset(years=1)
    assert len(one) in (12, 13)
    assert lc.recent_races(t, None) == set(t["race_id"])
    assert one < lc.recent_races(t, 2) < lc.recent_races(t, 4)


def test_thin_races_same_count_full_span_and_seeded():
    rows = _races()
    t = lc.race_table(rows["race_id"], rows["race_date"])
    a = lc.thin_races(t, 20, seed=1)
    assert len(a) == 20
    assert a == lc.thin_races(t, 20, seed=1)
    assert a != lc.thin_races(t, 20, seed=2)
    # 期間の始まりを固定して間引くので、古い年のレースも含まれる
    dates = t.set_index("race_id").loc[sorted(a), "race_date"]
    assert dates.min() < pd.Timestamp("2019-01-01")
    assert lc.thin_races(t, 10_000, seed=1) == set(t["race_id"])


def test_size_arms_thin_matches_recent_count():
    rows = _races()
    t = lc.race_table(rows["race_id"], rows["race_date"])
    arms = dict(lc.size_arms(t, seed=3))
    assert list(arms) == ["recent_1y", "recent_2y", "recent_4y", "all", "thin_1y", "thin_2y", "thin_4y"]
    for y in lc.YEAR_WINDOWS:
        assert len(arms[f"thin_{y}y"]) == len(arms[f"recent_{y}y"])
    assert len(arms["all"]) == len(t)
