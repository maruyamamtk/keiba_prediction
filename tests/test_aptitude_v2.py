"""適性判定 ver2（成長曲線・芝ダ・得意な距離帯）のテスト。"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "aptitude"))

from aptitude_v2 import add_growth_basis, detrend_growth, horse_fixed_levels, horse_peaks, pedigree_fixed_levels  # noqa: E402


def runs(horse_id, rows, sire="S", bms="B"):
    """rows: (年齢, 芝ダ, 距離, IDM) のリスト。"""
    return pd.DataFrame([
        {"horse_id": horse_id, "horse_age": a, "course_type": c, "distance": dist, "perf_idm": idm,
         "sire_name": sire, "broodmare_sire_name": bms}
        for a, c, dist, idm in rows
    ])


class TestGrowthBasis:
    def test_broken_line_at_four(self):
        d = add_growth_basis(pd.DataFrame({"horse_age": pd.array([2, 3, 4, 6], dtype="Int64")}))
        assert d["g_young"].tolist() == [-2, -1, 0, 0]
        assert d["g_old"].tolist() == [0, 0, 0, 2]

    def test_detrend_keeps_horse_mean_and_removes_growth(self):
        rng = np.random.default_rng(0)
        frames = []
        for h in range(300):
            ages = rng.choice([2, 3, 4, 5], size=8)
            slope = 6 if h % 2 else 0  # 半分の馬だけ 4歳まで伸びる
            idm = 50 + slope * (np.minimum(ages, 4) - 4) + rng.normal(0, 1, 8)
            frames.append(runs(f"h{h}", [(a, "turf", 1600, v) for a, v in zip(ages, idm)]))
        df = pd.concat(frames, ignore_index=True)
        out = detrend_growth(df, "perf_idm")
        before = df.groupby("horse_id")["perf_idm"].mean()
        after = out.groupby(df["horse_id"]).mean()
        assert np.allclose(before, after)
        grow = df["horse_id"].isin([f"h{h}" for h in range(1, 300, 2)])
        young = df["horse_age"] <= 3
        # 伸びる馬の「若い時期が弱い」ずれがほぼ消える
        gap_before = df.loc[grow & ~young, "perf_idm"].mean() - df.loc[grow & young, "perf_idm"].mean()
        gap_after = out[grow & ~young].mean() - out[grow & young].mean()
        assert gap_before > 5 and abs(gap_after) < gap_before / 3  # 縮約するので全部は消えない


class TestHorseFixedLevels:
    def test_turf_only_horse_is_turf(self):
        p = horse_peaks(runs("a", [(3, "turf", 1600, 60), (4, "turf", 2000, 70), (4, "turf", 2400, 65), (5, "dirt", 1800, 40)]))
        assert horse_fixed_levels(p).loc["a", "x_surface"] == -1

    def test_both_surfaces_uses_performance(self):
        rows = [(4, "turf", 1600, 50)] * 6 + [(4, "dirt", 1800, 60)] * 3
        p = horse_peaks(runs("a", rows))
        assert horse_fixed_levels(p).loc["a", "x_surface"] == 1

    def test_best_band_uses_top_two_idm(self):
        rows = [(4, "turf", 1200, 50), (4, "turf", 1200, 52), (4, "turf", 2000, 70), (4, "turf", 2000, 68), (4, "turf", 2400, 66)]
        p = horse_peaks(runs("a", rows))
        assert horse_fixed_levels(p).loc["a", "x_distance"] == 3

    def test_growth_from_peak_age(self):
        early = horse_peaks(runs("e", [(2, "turf", 1600, 70), (3, "turf", 1600, 68), (4, "turf", 1600, 55), (5, "turf", 1600, 50)]))
        late = horse_peaks(runs("l", [(3, "turf", 1600, 50), (4, "turf", 1600, 60), (5, "turf", 1600, 70), (5, "turf", 1600, 69)]))
        assert horse_fixed_levels(early).loc["e", "x_growth"] == -1
        assert horse_fixed_levels(late).loc["l", "x_growth"] == 1


class TestPedigreeFixedLevels:
    def test_dirt_sire_and_mode_band(self):
        frames = []
        for i in range(5):
            frames.append(runs(f"d{i}", [(3, "dirt", 1800, 60), (4, "dirt", 1800, 65), (4, "turf", 1600, 40)], sire="Dirt"))
            frames.append(runs(f"t{i}", [(3, "turf", 1200, 60), (4, "turf", 1200, 66), (4, "dirt", 1800, 40)], sire="Turf"))
        lv = pedigree_fixed_levels(horse_peaks(pd.concat(frames, ignore_index=True)), "sire_name")
        assert lv.loc["Dirt", "x_surface"] == 1 and lv.loc["Turf", "x_surface"] == -1
        assert lv.loc["Dirt", "x_distance"] == 3 and lv.loc["Turf", "x_distance"] == 1
