"""適性クラスタリングの下準備（Issue #473）のテスト。"""

import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts" / "aptitude"))

from build_race_inner_outer import parse_baa_text  # noqa: E402

# 実データ（BAA260905.csv）の先頭行と同じ形式。[24]=芝ダ [25]=右左 [26]=内外
BAA_DIRT_INNER = "01262501202609050950170021111A31023" + " " * 59 + "12 3"
BAA_TURF_OUTER = "09262501202609051020160012211A30023" + " " * 59 + "1153"


class TestParseBaaText:
    def test_inner_outer_codes(self):
        rows = parse_baa_text("\n".join([BAA_DIRT_INNER, BAA_TURF_OUTER]))
        assert [r["race_id"] for r in rows] == ["01262501", "09262501"]
        assert [r["inner_outer"] for r in rows] == ["inner", "outer"]
        assert rows[0]["race_date"] == pd.Timestamp("2026-09-05")

    def test_skips_short_and_non_numeric_lines(self):
        rows = parse_baa_text("\n".join(["", "short", "ABCDEFGH" + "0" * 30, BAA_DIRT_INNER]))
        assert len(rows) == 1

    def test_unknown_code_is_none(self):
        line = BAA_DIRT_INNER[:26] + "7" + BAA_DIRT_INNER[27:]
        assert parse_baa_text(line)[0]["inner_outer"] is None


class TestCourseMaster:
    @pytest.fixture(scope="class")
    def master(self):
        return pd.read_csv(ROOT / "config" / "course_master.csv", dtype={"venue_code": str})

    def test_unique_key(self, master):
        assert not master.duplicated(["venue_code", "course_type", "inner_outer"]).any()

    def test_covers_all_venues_and_surfaces(self, master):
        inner = master[master["inner_outer"] == "inner"]
        for venue in [f"{i:02d}" for i in range(1, 11)]:
            for surface in ["turf", "dirt"]:
                assert ((inner["venue_code"] == venue) & (inner["course_type"] == surface)).any(), (venue, surface)

    def test_outer_courses(self, master):
        outer = set(master.loc[master["inner_outer"] == "outer", "venue_code"])
        assert outer == {"04", "06", "08", "09"}  # 新潟・中山・京都・阪神

    def test_categorical_values(self, master):
        assert set(master["goal_slope_class"]) <= {"flat", "gentle", "steep"}
        assert set(master["course_size"]) <= {"small", "medium", "large"}
        assert master["straight_length_m"].between(250, 1001).all()
