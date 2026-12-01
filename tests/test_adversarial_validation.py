"""scripts/adversarial_validation.py のテスト（Issue #488）"""
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

_spec = importlib.util.spec_from_file_location(
    "adversarial_validation", Path(__file__).resolve().parents[1] / "scripts" / "adversarial_validation.py")
av = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(av)


def _frame(start: str, n_days: int, shift: float, seed: int) -> pd.DataFrame:
    """1日2レース×10頭。day_level は日ごとに1つの値（馬場差のような列）。"""
    rng = np.random.default_rng(seed)
    rows = []
    for d in pd.date_range(start, periods=n_days, freq="7D"):
        day_value = rng.normal()
        for r in range(2):
            for h in range(10):
                rows.append({"race_id": f"{d:%Y%m%d}{r}", "horse_id": f"{h}", "race_date": d, "finish_position": h + 1,
                             "noise": rng.normal(), "shifted": rng.normal() + shift, "day_level": day_value,
                             "course_type": rng.choice(["芝", "ダ"])})
    return pd.DataFrame(rows)


@pytest.fixture(autouse=True)
def _fast(monkeypatch):
    monkeypatch.setattr(av, "N_ROUNDS", 30)
    monkeypatch.setattr(av, "ADV_PARAMS", {**av.ADV_PARAMS, "min_data_in_leaf": 20, "num_leaves": 7})


def test_same_distribution_gives_auc_near_half():
    r = av.adversarial(_frame("2020-01-01", 40, 0.0, 1), _frame("2021-01-01", 40, 0.0, 2))
    assert 0.4 < r["auc"] < 0.6


def test_shifted_column_is_detected_and_ranked_first():
    r = av.adversarial(_frame("2020-01-01", 40, 0.0, 1), _frame("2021-01-01", 40, 1.5, 2))
    assert r["auc"] > 0.8
    assert r["importance"].iloc[0]["feature"] == "shifted"
    ks = r["importance"].set_index("feature")["ks"]
    assert ks["shifted"] > ks["noise"]


def test_day_level_column_does_not_leak_through_cv():
    """日ごとに1つの値の列があっても、開催日単位の交差検証なら日付を覚えて AUC が上がらない。"""
    r = av.adversarial(_frame("2020-01-01", 40, 0.0, 1), _frame("2021-01-01", 40, 0.0, 2))
    assert r["auc"] < 0.65


def test_drop_removes_columns_and_excluded_columns_are_not_features():
    r = av.adversarial(_frame("2020-01-01", 20, 0.0, 1), _frame("2021-01-01", 20, 1.5, 2), drop=["shifted"])
    feats = set(r["importance"]["feature"])
    assert "shifted" not in feats
    assert not feats & {"race_id", "horse_id", "race_date", "finish_position"}


def test_column_drift_null_diff():
    a = pd.DataFrame({"x": [1.0, np.nan, 3.0, np.nan]})
    b = pd.DataFrame({"x": [1.0, 2.0, 3.0, 4.0]})
    out = av.column_drift(a, b).set_index("feature")
    assert out.loc["x", "null_a"] == 0.5
    assert out.loc["x", "null_diff"] == -0.5
