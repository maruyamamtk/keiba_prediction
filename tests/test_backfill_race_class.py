"""
scripts/backfill_race_class.py のユニットテスト（Issue #470）

BAA を再パースした race_class / grade_code / is_special_race を抽出し、
足りないレースを次のソース（BAB）から補うこと、UPDATE 文が対象列だけを更新することを検証する。
"""

import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT_DIR))

from scripts.backfill_race_class import (  # noqa: E402
    build_update_race_info_sql,
    build_update_race_results_sql,
    build_verify_sql,
    collect_day_rows,
)
from tests.test_jrdb_parser import _make_baa_line  # noqa: E402


def _line(race_id: str, race_condition: str, grade: str) -> str:
    # parse_file はファイル全体を strip するため、実データと同じく末尾を頭数などの非空白で終える
    return race_id + _make_baa_line(race_condition=race_condition, grade=grade)[8:-4] + "15 3"


class TestCollectDayRows:
    def test_special_race_keeps_condition_class(self):
        """2勝クラスの特別戦は race_class='10'・grade_code='5'・特別競走になること"""
        rows, remaining = collect_day_rows([(_line("06260111", "10", "5"), "BAA", "baa")], {"06260111"})

        assert remaining == set()
        assert rows == [{"race_id": "06260111", "race_class": "10", "grade_code": "5", "is_special_race": True}]

    def test_missing_race_is_completed_by_next_source(self):
        """BAA にないレースは BAB から補われ、どこにもないレースは未網羅として返ること"""
        baa = _line("06260111", "OP", "6")
        bab = "\n".join([_line("06260111", "OP", "1"), _line("06260101", "A3", " ")])
        rows, remaining = collect_day_rows(
            [(baa, "BAA", "baa"), (bab, "BAB", "bab")], {"06260111", "06260101", "06260102"}
        )

        assert remaining == {"06260102"}
        assert sorted((r["race_id"], r["race_class"], r["grade_code"]) for r in rows) == [
            ("06260101", "A3", None),
            ("06260111", "Listed", "6"),
        ]


class TestSql:
    def test_update_race_info_sets_only_target_columns(self):
        sql = build_update_race_info_sql("p.raw.race_info", "p.raw.stg")
        set_clause = sql.split("SET", 1)[1].split("FROM", 1)[0]
        assert {c.split("=")[0].strip() for c in set_clause.split(",")} == {
            "race_class",
            "grade_code",
            "is_special_race",
        }

    def test_update_race_results_maps_grade_like_parser(self):
        """race_results.grade は parse_sec_line と同じ対応（5=特別は NULL、6=Listed）"""
        sql = build_update_race_results_sql("p.raw.race_results", "p.raw.stg")
        assert "WHEN '6' THEN 'Listed'" in sql
        assert "'5'" not in sql
        assert "ELSE NULL" in sql

    def test_verify_compares_given_columns(self):
        sql = build_verify_sql("p.raw.t", "p.raw.t_bak", ["race_id", "horse_number"], ["a", "b"])
        assert "STRUCT(a, b)" in sql
        assert "USING (race_id, horse_number)" in sql


def test_backup_suffix_option():
    import scripts.backfill_race_class as b

    a = b.parse_args(["--start-date", "2026-11-30", "--end-date", "2026-12-07"])
    assert a.backup_suffix == "_backup_issue470"
    a = b.parse_args(["--start-date", "2026-11-30", "--end-date", "2026-12-07",
                      "--backup-suffix", "_backup_issue470_20261207"])
    assert a.backup_suffix == "_backup_issue470_20261207"
