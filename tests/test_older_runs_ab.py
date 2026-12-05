"""scripts/older_runs_ab.py の as-of 集計のテスト（Issue #510）。"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from older_runs_ab import M, build_features  # noqa: E402


def _history() -> pd.DataFrame:
    # 馬 A: 8走（1/1〜1/8）。3走目は取消（着順0）、5走目は IDM 欠損。馬 B: 2走
    rows = []
    fps = [1, 3, 0, 5, 2, 8, 1, 4]
    idms = [50, 52, 40, 48, np.nan, 45, 60, 55]
    for i, (fp, idm) in enumerate(zip(fps, idms)):
        rows.append({"horse_id": "A", "race_date": pd.Timestamp(2020, 1, 1 + i), "finish_position": fp,
                     "num_horses": 10, "idm": idm})
    for i in range(2):
        rows.append({"horse_id": "B", "race_date": pd.Timestamp(2020, 1, 1 + i), "finish_position": 4,
                     "num_horses": 16, "idm": 40.0})
    return pd.DataFrame(rows)


def _query() -> pd.DataFrame:
    return pd.DataFrame({
        "race_id": ["r1", "r1", "r2", "r3"],
        "horse_number": [1, 2, 1, 1],
        "horse_id": ["A", "B", "A", "A"],
        # r1: A の8走目当日（同日の走＝その走自身は含めない）、r2: 全8走後、r3: 6走目当日
        "race_date": [pd.Timestamp(2020, 1, 8), pd.Timestamp(2020, 1, 8),
                      pd.Timestamp(2020, 2, 1), pd.Timestamp(2020, 1, 6)],
    })


@pytest.fixture
def feats() -> pd.DataFrame:
    return build_features(_history(), _query())


def _prior(h: pd.DataFrame) -> tuple[float, float]:
    v = h[h.finish_position > 0].finish_position
    return float((v == 1).mean()), float((v <= 3).mean())


def test_same_day_excluded_and_last_run(feats):
    # r1 の A は 7走目（1/7: 1着・IDM60）が直前。8走目（同日）は含めない
    assert feats.loc[0, "last_fp"] == 1 and feats.loc[0, "last_idm"] == 60
    assert feats.loc[0, "career_n_runs"] == 6  # 7走のうち取消1を除く


def test_older_is_runs_before_recent_five(feats):
    pw, pt = _prior(_history())
    # r1 の A: 直前は7走目 → 直近5走は3〜7走目、6走前以降は1〜2走目（1着・3着、IDM 50, 52）
    r = feats.loc[0]
    assert r["older_n_runs"] == 2
    assert r["older_mean_idm"] == pytest.approx(51.0)
    assert r["older_max_idm"] == 52
    assert r["older_win_rate"] == pytest.approx((1 + M * pw) / (2 + M))
    assert r["older_top3_rate"] == pytest.approx((2 + M * pt) / (2 + M))
    assert r["older_mean_fp_rate"] == pytest.approx((0.1 + 0.3) / 2)
    # 直近5走（3〜7走目）の IDM 平均: 40, 48, 欠損, 45, 60
    assert r["recent_mean_idm"] == pytest.approx((40 + 48 + 45 + 60) / 4)
    assert r["older_idm_gap"] == pytest.approx((40 + 48 + 45 + 60) / 4 - 51.0)


def test_fewer_than_six_runs_has_no_older(feats):
    # r3 の A: 直前は5走目 → 6走前以降なし。B も2走のみ
    for i in (1, 3):
        assert feats.loc[i, "older_n_runs"] == 0
        assert np.isnan(feats.loc[i, "older_mean_idm"]) and np.isnan(feats.loc[i, "older_max_idm"])
        assert np.isnan(feats.loc[i, "older_win_rate"])
    # r3 の A は直前まで5走・取消を除き4走・最高 IDM 52
    assert feats.loc[3, "career_n_runs"] == 4 and feats.loc[3, "career_max_idm"] == 52


def test_career_after_all_runs_and_race_diff(feats):
    r = feats.loc[2]  # r2: 8走すべてが過去
    assert r["career_n_runs"] == 7
    assert r["career_max_idm"] == 60
    assert r["older_n_runs"] == 2  # 1〜3走目のうち3走目は取消で件数に入らない
    # レース内の最大との差: r1 は A（最高60）と B（最高40）
    assert feats.loc[0, "career_max_idm_diff"] == 0
    assert feats.loc[1, "career_max_idm_diff"] == -20


def test_row_order_preserved(feats):
    assert list(feats["race_id"]) == ["r1", "r1", "r2", "r3"]
    assert list(feats["horse_number"]) == [1, 2, 1, 1]
