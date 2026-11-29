"""9軸の高低とレース展開タイプの判定（Issue #474〜#476）のテスト。"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "aptitude"))

from aptitude_types import RACE_TYPES, TYPE_KEYS, add_levels_and_type, distribution_by_type, level, level_dict, pedigree_neutral, race_type  # noqa: E402


class TestLevel:
    @pytest.mark.parametrize("v,expected", [(1.0, 1), (-1.0, -1), (0.2, 0), (-0.29, 0), (0.3, 1), (np.nan, 0), (None, 0)])
    def test_three_levels(self, v, expected):
        assert level(v, 0.3) == expected


class TestRaceType:
    def test_all_eight_types(self):
        for t in RACE_TYPES:
            r = race_type(t["a"] * 2.0, t["l"] * 2.0, t["t"] * 2.0, 0.3)
            assert r["key"] == str(t["id"]) and r["cands"] == [t["id"]] and r["mids"] == []

    def test_one_neutral_axis_gives_border(self):
        # スタニングローズ（着順・芝中距離）: 上がり速い 1.1、ラップ 0.1、時計速い 1.8 → タイプ1と3の境目
        r = race_type(-1.1, 0.1, -1.8, 0.77)
        assert r["key"] == "mid1" and r["cands"] == [1, 3] and r["mids"] == ["ラップ"]

    def test_two_neutral_axes_unclear(self):
        r = race_type(0.1, -0.1, 2.0, 0.77)
        assert r["key"] == "unclear" and len(r["cands"]) == 4 and r["mids"] == ["上がり", "ラップ"]

    def test_panthalassa_type5(self):
        # パンサラッサ（着順・芝中距離）: 上がりかかる 1.1、前傾 4.0、時計速い 4.7
        assert race_type(1.1, 4.0, -4.7, 0.77)["key"] == "5"


class TestFrames:
    def test_add_levels_and_type_and_distribution(self):
        df = pd.DataFrame({"x_agari": [-2.0, 1.0, 0.0], "x_lap": [-2.0, 1.0, 0.0], "x_time": [-2.0, 1.0, 0.0], "x_slope": [1.0, -1.0, 0.1]})
        out = add_levels_and_type(df, ["x_agari", "x_lap", "x_time", "x_slope"], 0.3)
        assert out["type_key"].tolist() == ["1", "6", "unclear"]
        assert out["x_slope_level"].tolist() == [1, -1, 0]
        dist = distribution_by_type(out, ["x_slope"])
        assert [r["type"] for r in dist["x_slope"]] == TYPE_KEYS
        assert next(r for r in dist["x_slope"] if r["type"] == "1")["p50"] == pytest.approx(1.0)


class TestPerAxisNeutral:
    def test_dict_neutral_per_axis(self):
        # ラップだけ閾値を大きくすると、ラップが中間になって境目になる
        r = race_type(-1.0, 1.0, -1.0, {"x_agari": 0.3, "x_lap": 1.5, "x_time": 0.3})
        assert r["key"] == "mid1" and r["mids"] == ["ラップ"]

    def test_pedigree_neutral_and_levels(self):
        base = pd.DataFrame({"x_agari": [-2.0, 0.0, 2.0], "x_lap": [-1.0, 0.0, 1.0], "x_time": [0.0, 0.0, 0.0]})
        neutral = pedigree_neutral(base, ["x_agari", "x_lap", "x_time"])
        assert neutral["x_agari"] == pytest.approx(0.5) and neutral["x_time"] == 0.0
        out = add_levels_and_type(base, ["x_agari", "x_lap"], neutral)
        assert level_dict(out.iloc[2], ["x_agari", "x_lap"]) == {"x_agari": 1, "x_lap": 1}
