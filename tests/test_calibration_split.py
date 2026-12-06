"""Issue #531: 校正の期間を分けた確率"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import calibration_split as C  # noqa: E402


def _races(n_races: int, seed: int) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    rows = []
    for r in range(n_races):
        scores = rng.normal(0, 1, 10)
        order = np.argsort(-(scores + rng.normal(0, 1, 10)))
        for i in range(10):
            rows.append({"race_id": f"r{seed}_{r}", "race_date": "2026-05-10", "horse_number": i + 1,
                         "pred_score": scores[i], "finish_position": int(np.where(order == i)[0][0]) + 1})
    return pd.DataFrame(rows)


def test_label_drops_scratched_and_marks_place():
    d = _races(2, 0)
    d.loc[0, "finish_position"] = 0
    lab = C._label(d)
    assert len(lab) == len(d) - 1
    assert (lab["is_place"] == (lab["finish_position"] <= 3)).all()
    assert set(lab["month"]) == {"2026-05"}


def test_calibrate_keeps_order_and_sums_to_three():
    fit = C._label(_races(200, 1))
    target = C._label(_races(20, 2))
    p = C._calibrate(fit, target)
    t = target.assign(p=p)
    assert np.allclose(t.groupby("race_id")["p"].sum(), 3.0)
    for _, g in t.groupby("race_id"):
        g = g.sort_values("pred_score")
        assert np.all(np.diff(g["p"].to_numpy()) >= -1e-9)  # スコア順を保つ
