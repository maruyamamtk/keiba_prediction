"""Issue #530: 前進型の検証で使う、数値の選び方"""

import sys
from itertools import product
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import walk_forward as W  # noqa: E402


def _sel(peak=(1.5, 0.22, 4), spike=(2.0, 0.28, 6)):
    """全点で回収率 80%、peak の周りだけ 110%（台地）、spike の1点だけ 300%（尖り）"""
    rows = []
    for er, mp, tn in product(W.ERS, W.MPS, W.TNS):
        roi = 80.0
        if abs(er - peak[0]) <= 0.11 and abs(mp - peak[1]) <= 0.021 and abs(tn - peak[2]) <= 1:
            roi = 110.0
        if (er, mp, tn) == spike:
            roi = 300.0
        rows.append({"er": er, "mp": mp, "top_n": tn, "stake": 1000.0, "ret": roi * 10, "bets": 200})
    rows.append({"er": W.PROD[0], "mp": W.PROD[1], "top_n": W.PROD[2], "stake": 1000.0, "ret": 5000.0, "bets": 200})
    return pd.DataFrame(rows)


def test_max1_picks_spike_and_robust_picks_plateau():
    sel = _sel()
    assert W.choose(sel, "max1", 100) == (2.0, 0.28, 6)
    er, mp, tn = W.choose(sel, "robust", 100)
    assert abs(er - 1.5) <= 0.11 and abs(mp - 0.22) <= 0.021 and abs(tn - 4) <= 1


def test_fixed_returns_prod_and_prod_point_is_not_a_candidate():
    sel = _sel()
    assert W.choose(sel, "fixed", 100) == W.PROD
    # 本番の点は回収率 500% だが、グリッドの候補には入れない
    assert W.choose(sel, "max1", 100) != W.PROD


def test_min_bets_excludes_points():
    sel = _sel()
    sel.loc[(sel["er"] == 2.0) & (sel["mp"] == 0.28) & (sel["top_n"] == 6), "bets"] = 10
    assert W.choose(sel, "max1", 100) != (2.0, 0.28, 6)
    assert W.choose(sel.assign(bets=1), "robust", 100) is None
