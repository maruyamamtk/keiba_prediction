"""Issue #533: 過剰適合の確率"""

import sys
from itertools import product
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import pbo as P  # noqa: E402
from walk_forward import ERS, MPS, TNS  # noqa: E402


def _grid(signal: bool, seed: int = 0) -> pd.DataFrame:
    """signal=True: 確率の下限が高い点ほど毎区切りで回収率が高い。False: 区切りごとに無作為"""
    rng = np.random.default_rng(seed)
    rows = []
    for k in range(80):
        for er, mp, tn in product(ERS, MPS, TNS):
            base = 0.6 + (mp - 0.18) * 4 if signal else 0.9
            ret = 2000 * max(0.0, base + rng.normal(0, 0.8))
            rows.append({"race_id": f"r{k:03d}", "race_date": f"2026-01-{k % 28 + 1:02d}", "er": er, "mp": mp,
                         "top_n": tn, "stake": 2000.0, "ret": ret, "bets": 3})
    d = pd.DataFrame(rows)
    d["race_date"] = pd.to_datetime("2026-01-01") + pd.to_timedelta(d["race_id"].str[1:].astype(int), unit="D")
    return d


def test_pbo_low_with_persistent_signal_and_near_half_without():
    pts, S, R, B = P.block_matrix(_grid(True), 8)
    assert P.pbo(pts, S, R, B, "max1", None, 10)["pbo"] < 0.2
    pts, S, R, B = P.block_matrix(_grid(False, 1), 8)
    r = P.pbo(pts, S, R, B, "max1", None, 10)
    assert r["splits"] == 70 and 0.2 < r["pbo"] < 0.8
