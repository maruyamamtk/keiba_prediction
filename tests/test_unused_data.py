"""scripts/unused_data.py のテスト（Issue #494）"""
import datetime
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import unused_data as ud  # noqa: E402


def _field(text: str, n: int = 40) -> bytes:
    b = text.encode("cp932")
    return b + b" " * (n - len(b))


def _zkb_line(race="06262604", num="04", horse="23103024", date="20260315",
              comments=("胴短で腰高。", "特になし。", "乱ペース前残り。", "押して中団、直線一瞬迫る")) -> str:
    b = race.encode() + num.encode() + horse.encode() + date.encode()
    b += b"415146730" + b" " * (113 - len(b) - 9)
    for c in comments:
        b += _field(c)
    b += b"090" + b" " * 26
    return b.decode("cp932")


def test_parse_zkb_line_positions():
    r = ud.parse_zkb_line(_zkb_line())
    assert r["prev_race_id"] == "06262604" and r["prev_horse_number"] == 4 and r["horse_id"] == "23103024"
    assert r["prev_date"] == datetime.date(2026, 3, 15)
    assert (r["paddock"], r["legs"], r["flow"], r["race"]) == (
        "胴短で腰高。", "特になし。", "乱ペース前残り。", "押して中団、直線一瞬迫る")


def test_parse_zkb_line_strips_fullwidth_space_and_rejects_short():
    r = ud.parse_zkb_line(_zkb_line(comments=("馬体良い。　　", "", "", "")))
    assert r["paddock"] == "馬体良い。" and r["legs"] == ""
    assert ud.parse_zkb_line("0626260404") is None


def test_parse_cya_line_sample():
    # 実ファイル（CYA260405）の1行
    r = ud.parse_cya_line("06263401010320001000000001263  63B3" + " " * 51)
    assert r["race_id"] == "06263401" and r["horse_number"] == 1
    assert r["cya_type"] == 3 and r["cya_course_kind"] == 2
    assert (r["cya_slope"], r["cya_wood"], r["cya_dirt"]) == (0, 1, 0)
    assert r["cya_distance"] == 1 and r["cya_focus"] == 2
    assert r["cya_oikiri_index"] == 63 and r["cya_shiage_index"] == 63
    assert r["cya_volume"] == 3 and r["cya_shiage_change"] == 3


def test_parse_tyb_line_sample():
    # 実ファイル（TYB251228）の1行。騎手名は全角（cp932 で 12 バイト）
    line = ("0625580101 15.0  0.1 -1.0  0.0  0.0  0.0 14.100010577野中悠太郎　5600101 102.5  12.80933450- 2   230950"
            + " " * 23)
    r = ud.parse_tyb_line(line)
    assert r["race_id"] == "06255801" and r["horse_number"] == 1
    assert r["tyb_track_code"] == 10 and r["tyb_weather_code"] == 1
    assert r["tyb_win_odds"] == 102.5 and r["tyb_place_odds"] == 12.8
    assert r["tyb_odds_min"] == 9 * 60 + 33 and r["tyb_post_min"] == 9 * 60 + 50


def test_asof_prev_comment_uses_only_races_before_gap():
    td = pd.DataFrame({"horse_id": ["A", "A", "A", "B"],
                       "race_date": [datetime.date(2024, 1, 10), datetime.date(2024, 1, 13),
                                     datetime.date(2024, 2, 1), datetime.date(2024, 1, 10)]})
    zkb = pd.DataFrame({"horse_id": ["A", "A"], "prev_date": [datetime.date(2024, 1, 1), datetime.date(2024, 1, 10)],
                        **{k: [f"{k}1", f"{k}2"] for k in ud.ZKB_COMMENTS}})
    m = ud.asof_prev_comment(td, zkb)
    # 1/10 のレースに 1/10 のコメントは使わない（当日・5日以内）。1/13 も 3日後なので前の 1/1 のまま
    assert m["paddock"].tolist()[:3] == ["paddock1", "paddock1", "paddock2"]
    assert pd.isna(m["paddock"].iloc[3])  # 別の馬のコメントは付かない


def test_prev_diff_by_horse_in_date_order():
    td = pd.DataFrame({"horse_id": ["A", "B", "A", "A"],
                       "race_date": [datetime.date(2024, 1, 1), datetime.date(2024, 1, 1),
                                     datetime.date(2024, 3, 1), datetime.date(2024, 2, 1)]})
    v = pd.DataFrame({"x": [10.0, 50.0, 30.0, 20.0]})
    out = ud.prev_diff(td, v, ["x"], "p_")
    assert np.isnan(out["p_x_diff1"].iloc[0]) and np.isnan(out["p_x_diff1"].iloc[1])
    assert out["p_x_diff1"].iloc[3] == 10.0  # 2/1 は 1/1 との差
    assert out["p_x_diff1"].iloc[2] == 10.0  # 3/1 は 2/1 との差（行順ではなく日付順）
    assert out["p_x_diff3"].iloc[2] == 30.0 - 15.0


def test_odds_move_features():
    td = pd.DataFrame({"race_id": ["R1"] * 3, "horse_number": [1, 2, 3], "base_odds": [2.0, 5.0, 10.0]})
    tyb = pd.DataFrame({"race_id": ["R1"] * 3, "horse_number": [1, 2, 3],
                        "tyb_win_odds": [4.0, 5.0, 2.0], "tyb_place_odds": [1.5, 2.0, 0.0]})
    out = ud.odds_move_features(td, tyb)
    np.testing.assert_allclose(out["odds_move_log"], np.log([2.0, 1.0, 0.2]))
    assert out["odds_move_rank"].tolist() == [1.0, 1.0, -2.0]  # 1→2番人気・2→3番人気は +1、3→1番人気は -2
    assert np.isnan(out["tyb_place_odds"].iloc[2])  # 0 は欠損


def test_tyb_wx_is_race_level():
    td = pd.DataFrame({"race_id": ["R1", "R1", "R2"], "horse_number": [1, 2, 1]})
    tyb = pd.DataFrame({"race_id": ["R1", "R1", "R2"], "horse_number": [1, 2, 1],
                        "tyb_track_code": [20.0, np.nan, 10.0], "tyb_weather_code": [3.0, 3.0, 1.0]})
    out = ud.tyb_wx_features(td, tyb)
    assert out["tyb_track_code"].tolist() == [20.0, 20.0, 10.0]


def test_design_race_standardized_with_missing_flag():
    race = np.array(["R1", "R1", "R1", "R2", "R2"])
    X = pd.DataFrame({"a": [1.0, 2.0, 3.0, np.nan, 5.0], "allnan": [np.nan] * 5})
    D = ud.design(race, X)
    assert D.shape == (5, 2)  # a のレース内標準化 + a の欠損フラグ（全欠損列は落とす）
    np.testing.assert_allclose(D[:3, 0], [-1.0, 0.0, 1.0])
    assert D[:, 1].tolist() == [0, 0, 0, 1, 0]


@pytest.mark.parametrize("learner", ["logit", "lgbm"])
def test_crossfit_auc_detects_signal(learner):
    rng = np.random.default_rng(0)
    n = 4000
    base, extra = rng.normal(size=n), rng.normal(size=n)
    y = (base + 1.5 * extra + rng.normal(size=n) > 0.8).astype(int)
    fold = np.arange(n) % 2
    r = ud.crossfit_auc(y, base, extra[:, None], fold, learner)
    assert r["d_auc"] > 0.05 and r["d_logloss"] < 0
    noise = ud.crossfit_auc(y, base, rng.normal(size=(n, 1)), fold, learner)
    assert noise["d_auc"] < 0.01
