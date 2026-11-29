"""適性スコア推定（Issue #474）のテスト。"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "aptitude"))

from aptitude_model import AXES, center_within_horse, fit_hierarchy, fit_level, group_stats, pooled_slope, prepare_pooled  # noqa: E402


def make_data(n_groups=60, runs_per_group=800, seed=0, small_groups=0):
    """グループごとに真の傾きを持つ合成データ。グループ平均（a_g）も入れて、中心化で取れるかを見る。"""
    rng = np.random.default_rng(seed)
    true = rng.normal(0, 0.05, size=(n_groups + small_groups, len(AXES)))
    rows = []
    for g in range(n_groups + small_groups):
        n = runs_per_group if g < n_groups else 10
        x = rng.normal(0, 1, size=(n, len(AXES)))
        a_g = rng.normal(0, 0.1)
        r = a_g + (x * true[g]).sum(axis=1) + rng.normal(0, 0.4, size=n)
        df = pd.DataFrame(x, columns=AXES)
        df["residual"] = r
        df["x_level"] = rng.normal(0, 1, size=n)  # 補正用の変数（効果なし）
        df["sire"] = f"s{g}"
        df["line"] = f"l{g % 3}"
        df["horse_id"] = [f"h{g}_{i % 20}" for i in range(n)]
        df["category"] = np.where(np.arange(n) % 2 == 0, "turf_mile", "dirt_sprint")
        rows.append(df)
    return pd.concat(rows, ignore_index=True), true


class TestGroupStats:
    def test_centering_removes_group_mean(self):
        df = pd.DataFrame({"g": ["a"] * 4, "horse_id": list("wxyz"), "residual": [1.0, 2.0, 3.0, 4.0], "x": [0.0, 1.0, 2.0, 3.0]})
        st = group_stats(df, "g", ["x"])
        # 中心化した x の平方和 = 5、x と r の共分散和 = 5
        assert st.sxx[0, 0, 0] == pytest.approx(5.0)
        assert st.sxr[0, 0] == pytest.approx(5.0)
        assert st.n_offspring[0] == 4

    def test_nan_axis_treated_as_zero(self):
        df = pd.DataFrame({"g": ["a"] * 3, "horse_id": list("xyz"), "residual": [0.0, 1.0, 0.0], "x": [np.nan, 1.0, -1.0]})
        assert np.isfinite(group_stats(df, "g", ["x"]).sxx).all()


class TestFitLevel:
    def test_recovers_true_slopes(self):
        df, true = make_data()
        sigma2 = df["residual"].var()
        fit = fit_level(df, "sire", AXES, np.zeros(len(AXES)), sigma2).set_index("sire")
        est = fit.loc[[f"s{g}" for g in range(len(true))], AXES].to_numpy()
        for j in range(len(AXES)):
            assert np.corrcoef(est[:, j], true[:, j])[0, 1] > 0.8

    def test_small_groups_shrink_to_prior(self):
        df, _ = make_data(small_groups=20)
        sigma2 = df["residual"].var()
        fit = fit_level(df, "sire", AXES, np.zeros(len(AXES)), sigma2).set_index("sire")
        big = fit.loc[[f"s{g}" for g in range(60)], AXES].abs().mean().mean()
        small = fit.loc[[f"s{g}" for g in range(60, 80)], AXES].abs().mean().mean()
        assert small < big * 0.6

    def test_prior_by_other_key(self):
        df, _ = make_data()
        prior = pd.DataFrame({"line": ["l0", "l1", "l2"]})
        for a in AXES:
            prior[a] = [0.5, 0.0, 0.0]
        # 10走しかない父馬は、系統の事前分布（0.5）の側へ大きく寄る
        tiny = df[df["sire"] == "s0"].head(10)
        data = pd.concat([df, tiny.assign(sire="tiny")])
        sigma2 = df["residual"].var()
        with_prior = fit_level(data, "sire", AXES, prior, sigma2, prior_key="line").set_index("sire").loc["tiny", AXES]
        no_prior = fit_level(data, "sire", AXES, np.zeros(len(AXES)), sigma2).set_index("sire").loc["tiny", AXES]
        # 多変量の縮約では、少数走だと軸どうしの相関で一部の軸が逆に動くことがある。
        # 確かめるのは「事前分布（0.5）までの距離が縮まり、全体として 0.5 の側へ寄る」こと
        target = np.full(len(AXES), 0.5)
        assert np.linalg.norm(with_prior - target) < np.linalg.norm(no_prior - target) * 0.8
        assert (with_prior - no_prior).mean() > 0.1


class TestHierarchy:
    def test_outputs_and_fixed_axes(self):
        df, _ = make_data(n_groups=20, runs_per_group=400)
        res = fit_hierarchy(df, "sire", "line", ["turf_mile", "dirt_sprint"])
        assert set(res) == {"line", "global", "turf_mile", "dirt_sprint"}
        g = res["global"].set_index("sire")
        c = res["turf_mile"].set_index("sire")
        # 成長型・芝ダ・距離はカテゴリ共通の値をそのまま使う
        assert np.allclose(c.loc[g.index, "x_growth"], g["x_growth"])
        assert c[AXES].notna().all().all()

    def test_pooled_slope_shape(self):
        df, _ = make_data(n_groups=10, runs_per_group=200)
        assert pooled_slope(df, AXES, "sire").shape == (len(AXES),)


class TestPreparePooled:
    def _data(self):
        # 父馬 s の産駒: 芝だけの馬 a（IDM 60 前後）と、ダートだけの馬 b（IDM 50 前後）
        return pd.DataFrame({
            "horse_id": ["a"] * 4 + ["b"] * 4,
            "sire": ["s"] * 8,
            "perf_idm": [60, 61, 59, 60, 50, 51, 49, 50.0],
            "x_surface": [0, 0, 0, 0, 1, 1, 1, 1.0],
        })

    def test_uses_single_surface_horses(self):
        d = self._data()
        # 同じ馬の中で比べる方式では、芝ダの材料がない（どちらの馬も片方しか走っていない）
        within = center_within_horse(d, "perf_idm", axes=["x_surface"])
        assert group_stats(within, "sire", ["x_surface"]).sxx[0, 0, 0] == pytest.approx(0.0)
        # 全出走を使う方式では、ダートの出来が芝より 10 低いことが分かる
        pooled = prepare_pooled(d, "perf_idm", axes=["x_surface"])
        st = group_stats(pooled, "sire", ["x_surface"])
        assert st.sxr[0, 0] / st.sxx[0, 0, 0] == pytest.approx(-10.0)

    def test_clips_outlier_around_horse_mean(self):
        d = self._data()
        d.loc[0, "perf_idm"] = -100.0  # 大敗
        out = prepare_pooled(d, "perf_idm", axes=["x_surface"], clip_sd=1.0)
        horse_a = out.loc[out.horse_id == "a", "residual"]
        assert horse_a.min() > -100.0
        assert out.attrs["dev_sd"] > 0
