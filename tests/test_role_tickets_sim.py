"""Issue #516・#517: 分類で列や馬を選ぶ買い目作成"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import role_tickets_sim as R  # noqa: E402

ORDER = [3, 1, 7, 5, 2, 9, 4, 8]  # モデル順の馬番
ROLES = {3: "A", 1: "B", 7: "A", 5: "C", 2: "E", 9: "E", 4: "F", 8: "-"}  # 8 は確率の下限未満


def _never(t, er):
    return False


def _always(t, er):
    return True


def test_form_uses_role_columns_in_model_order():
    t = R.build(("form", ["A", "AB"]), "umaren", ORDER, ROLES, _always)
    # 1列目 A={3,7}、2列目 AB={3,1,7}（上位3頭）→ 3-1, 3-7, 1-7
    assert t == [(1, 3), (1, 7), (3, 7)]


def test_form_skips_race_without_role():
    assert R.build(("form", ["A", "D"]), "wide", ORDER, ROLES, _always) == []


def test_form_cap_and_floor():
    t = R.build(("form", ["A", "ABCDEF"]), "wide", ORDER, ROLES, _always)
    horses = {h for x in t for h in x}
    assert 8 not in horses  # 確率の下限未満の馬は入らない
    assert horses <= {3, 7, 1}  # 2列目はモデル順の上位3頭（3,1,7）まで


def test_single_and_ev_filter():
    assert R.build(("single", "AE"), "place", ORDER, ROLES, _always) == [(3,), (7,), (2,), (9,)]
    assert R.build(("single_ev", "AE", 1.0), "place", ORDER, ROLES, _never) == []


def test_pair_box_nagashi():
    assert R.build(("pair_ev", "A", "E", 1.0), "wide", ORDER, ROLES, _always) == [(2, 3), (2, 7), (3, 9), (7, 9)]
    assert R.build(("box", "ACE", 3), "sanrenpuku", ORDER, ROLES, _always) == [(3, 5, 7)]
    assert R.build(("nagashi", "A", "E"), "wide", ORDER, ROLES, _always) == [(2, 3), (3, 9)]


def test_methods_are_unique():
    m = R.methods()
    keys = [(bt, name) for _, bt, name, _ in m]
    assert len(keys) == len(set(keys))
