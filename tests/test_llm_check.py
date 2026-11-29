"""Gemini による整合性チェック（llm_check.py）のテスト。API は呼ばない。"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "aptitude"))

from llm_check import VARIABLES, build_prompt, parse_answer  # noqa: E402


def _answer(values: dict[str, str]) -> str:
    body = ",\n".join(f'"{left}⇄{right}": "{values.get(ax, "どちらでもない")}"' for ax, left, right in VARIABLES)
    return "```json\n{\n" + body + "\n}\n```"


class TestParseAnswer:
    def test_maps_left_right_neutral(self):
        out = parse_answer(_answer({"x_growth": "晩成", "x_surface": "芝", "x_slope": "急坂"}))
        assert out["x_growth"] == 1 and out["x_surface"] == -1 and out["x_slope"] == 1
        assert out["x_left"] == 0

    def test_unknown_value_is_none(self):
        out = parse_answer(_answer({"x_lap": "やや速い"}))
        assert out["x_lap"] is None

    def test_no_json(self):
        assert parse_answer("判定できません") is None


class TestBuildPrompt:
    def test_horse_prompt_has_no_scores(self):
        p = build_prompt({"kind": "horse", "name": "テスト馬", "sire": "父A", "bms": "母父B"})
        assert "テスト馬（父 父A、母父 母父B）" in p
        assert all(f"{left} ⇄ {right}" in p for _, left, right in VARIABLES)
        assert "IDM" not in p  # こちらのスコアは渡さない

    def test_sire_and_bms_roles(self):
        assert "種牡馬" in build_prompt({"kind": "sire", "name": "X"})
        assert "母父" in build_prompt({"kind": "broodmare_sire", "name": "Y"})


class TestDistanceBands:
    def test_band_answer(self):
        import json
        ans = {"得意な距離帯": "1800〜2199m", "早熟⇄晩成": "晩成"}
        out = parse_answer(json.dumps(ans, ensure_ascii=False))
        assert out["x_distance"] == 3 and out["x_growth"] == 1

    def test_band_neutral_and_unknown(self):
        import json
        assert parse_answer(json.dumps({"得意な距離帯": "どちらでもない"}, ensure_ascii=False))["x_distance"] == 0
        assert parse_answer(json.dumps({"得意な距離帯": "中距離"}, ensure_ascii=False))["x_distance"] is None
