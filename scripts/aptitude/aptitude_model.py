"""適性スコアの推定（Issue #474）。

グループ（父馬・母父馬など）ごとに、出走の残差を8軸へ同時に回帰し、傾き（= その条件での得意・不得意）を求める。

    residual_i = a_g + x_i · beta_g + e_i

- a_g（グループの平均的な出来）はグループ内で中心化して取り除く。こうすると「その父馬の産駒は全体に人気より走る」効果が
  傾きに混ざらない
- 軸を同時に回帰するので、東京（左回り・直線長い・坂あり）のように重なった条件を分けられる
- 縮約: beta_g = (Sxx_g + Λ)^-1 (Sxr_g + Λ beta0_g)。beta0_g は一つ上の階層の推定値（系統 → 父馬 → 父馬×カテゴリ）
- Λ = diag(σ² / τ_k²)。τ_k²（真の傾きのグループ間分散）はモーメント法で推定する（経験ベイズ）
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

AXES = ["x_growth", "x_surface", "x_distance", "x_agari", "x_lap", "x_time", "x_slope", "x_left", "x_straight"]
# カテゴリ内で推定する軸（成長型・芝ダ・距離はカテゴリ共通で推定する）
CONDITION_AXES = ["x_agari", "x_lap", "x_time", "x_slope", "x_left", "x_straight"]
# 補正用の変数（推定には入れるが、適性の軸としては表示・クラスタリングしない）。
# x_level = 出走馬の発走前 IDM の平均。クラスが上がるほどペースが速く上がりも速くなるので、
# これを入れないと「クラスを上がって強くなった馬」が「ハイペース・上がり速い向き」に見えてしまう
CONTROL_AXES = ["x_level"]
# τ² の推定に使うグループの最低情報量。父馬・母父馬・馬で同じ値を使う（以前は父馬 20 / 馬 1 で分けていた）
MIN_SXX = 1.0
EST_AXES = AXES + CONTROL_AXES
EST_CONDITION_AXES = CONDITION_AXES + CONTROL_AXES

AXIS_LABELS = {
    "x_growth": ("早熟", "古馬で伸びる"),
    "x_surface": ("芝向き", "ダート向き"),
    "x_distance": ("短い距離向き", "長い距離向き"),
    "x_agari": ("上がりの速いレース向き", "上がりのかかるレース向き"),
    "x_lap": ("後傾ラップ（スロー・上がり勝負）向き", "前傾ラップ（ハイペース・消耗戦）向き"),
    "x_time": ("時計の速いレース向き", "時計のかかるレース向き"),
    "x_slope": ("平坦向き", "急坂向き"),
    "x_left": ("右回り向き", "左回り向き"),
    "x_straight": ("小回り向き", "直線の長いコース向き"),
}
# 1単位の意味（レポート表示用）
AXIS_UNITS = {
    "x_growth": "4歳以上 vs 3歳以下",
    "x_surface": "ダート vs 芝",
    "x_distance": "距離 +400m あたり",
    "x_agari": "上がり（芝ダ×距離の中で）+1σ あたり",
    "x_lap": "ラップの形（前傾側へ）+1σ あたり",
    "x_time": "勝ち時計（芝ダ×距離の中で）+1σ あたり",
    "x_slope": "急坂 vs 平坦",
    "x_left": "左回り vs 右回り",
    "x_straight": "直線 +100m あたり",
}


@dataclass
class GroupStats:
    """グループごとの中心化済み十分統計量。"""

    keys: pd.Index
    n: np.ndarray  # (G,)
    sxx: np.ndarray  # (G, K, K)
    sxr: np.ndarray  # (G, K)
    n_offspring: np.ndarray  # (G,) ユニーク馬数


def group_stats(df: pd.DataFrame, group_col: str, axes: list[str]) -> GroupStats:
    """グループ内で中心化した Sxx・Sxr を計算する。欠損した説明変数は 0（全体平均）とみなす。"""
    x = df[axes].fillna(0.0).to_numpy(dtype=float)
    r = df["residual"].to_numpy(dtype=float)
    codes, keys = pd.factorize(df[group_col])
    g, k = len(keys), len(axes)
    n = np.bincount(codes, minlength=g).astype(float)
    sx = np.zeros((g, k))
    np.add.at(sx, codes, x)
    sr = np.bincount(codes, weights=r, minlength=g)
    sxx = np.zeros((g, k, k))
    np.add.at(sxx, codes, x[:, :, None] * x[:, None, :])
    sxr = np.zeros((g, k))
    np.add.at(sxr, codes, x * r[:, None])
    # 中心化: Σ(x-x̄)(x-x̄)' = Σxx' - n x̄ x̄'
    sxx -= sx[:, :, None] * sx[:, None, :] / n[:, None, None]
    sxr -= sx * (sr / n)[:, None]
    n_off = pd.Series(df["horse_id"].to_numpy()).groupby(codes).nunique().reindex(range(g), fill_value=0).to_numpy()
    return GroupStats(keys=pd.Index(keys), n=n, sxx=sxx, sxr=sxr, n_offspring=n_off)


def estimate_tau2(stats: GroupStats, beta0: np.ndarray, sigma2: float, min_sxx: float = MIN_SXX) -> np.ndarray:
    """軸ごとの真の傾きのグループ間分散 τ² をモーメント法で推定する。

    1軸ずつの生の傾き b = Sxr/Sxx の分散から、標本誤差 σ²/Sxx の平均を引く。
    """
    k = stats.sxr.shape[1]
    tau2 = np.zeros(k)
    for j in range(k):
        sxx = stats.sxx[:, j, j]
        ok = sxx >= min_sxx
        if ok.sum() < 10:
            tau2[j] = 1e-6
            continue
        b = stats.sxr[ok, j] / sxx[ok]
        dev = b - beta0[ok, j]
        se2 = sigma2 / sxx[ok]
        w = sxx[ok] / sxx[ok].sum()
        tau2[j] = max(1e-6, float(np.sum(w * dev**2) - np.sum(w * se2)))
    return tau2


def shrink(stats: GroupStats, beta0: np.ndarray, lam: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """ridge 縮約した傾きと、その事後標準誤差を返す。"""
    lam_m = np.diag(lam)
    a = stats.sxx + lam_m[None, :, :]
    rhs = stats.sxr + beta0 * lam[None, :]
    beta = np.linalg.solve(a, rhs[:, :, None])[:, :, 0]
    inv = np.linalg.inv(a)
    se = np.sqrt(np.clip(np.diagonal(inv, axis1=1, axis2=2), 0, None))
    return beta, se


def fit_level(
    df: pd.DataFrame,
    group_col: str,
    axes: list[str],
    prior: pd.DataFrame | np.ndarray,
    sigma2: float,
    prior_key: str | None = None,
    min_sxx: float = MIN_SXX,
) -> pd.DataFrame:
    """1階層ぶんの推定。

    min_sxx: τ² の推定に使うグループの最低情報量（その軸の中心化平方和）。大きくしすぎると、
    芝とダートを両方何十走もした馬しか残らず τ²≈0 になる（馬単位で起きた）。全階層で MIN_SXX を使う。

    prior: 全体の傾き（1次元配列）か、prior_key 列をキーにした事前分布の DataFrame。
    prior_key が group_col と違う場合（例: 父馬 → 系統）、対応はデータから取る。
    """
    stats = group_stats(df, group_col, axes)
    keys_df = pd.DataFrame({group_col: stats.keys})
    if isinstance(prior, np.ndarray):
        beta0 = np.tile(prior, (len(keys_df), 1))
    else:
        if prior_key != group_col:
            keys_df = keys_df.merge(df[[group_col, prior_key]].drop_duplicates(group_col), on=group_col, how="left")
        merged = keys_df[[prior_key]].merge(prior[[prior_key] + axes], on=prior_key, how="left")
        beta0 = merged[axes].fillna(0.0).to_numpy()
        keys_df = keys_df[[group_col]]
    tau2 = estimate_tau2(stats, beta0, sigma2, min_sxx)
    lam = sigma2 / tau2
    beta, se = shrink(stats, beta0, lam)
    out = keys_df.copy()
    out[axes] = beta
    out[[f"{a}_se" for a in axes]] = se
    out["n_runs"] = stats.n.astype(int)
    out["n_offspring"] = stats.n_offspring
    out.attrs["tau2"] = dict(zip(axes, tau2))
    out.attrs["lambda"] = dict(zip(axes, lam))
    return out


def pooled_slope(df: pd.DataFrame, axes: list[str], group_col: str) -> np.ndarray:
    """全グループをまとめた（グループ内中心化の）傾き。市場全体の偏りに当たり、縮約の出発点に使う。"""
    stats = group_stats(df, group_col, axes)
    return np.linalg.solve(stats.sxx.sum(0) + 1e-9 * np.eye(len(axes)), stats.sxr.sum(0))


def fit_hierarchy(
    df: pd.DataFrame,
    entity_col: str,
    line_col: str,
    categories: list[str],
) -> dict[str, pd.DataFrame]:
    """系統 → 個体（カテゴリ共通）→ 個体×カテゴリ の3階層で推定する。

    Returns:
        {"line": 系統, "global": 個体（8軸）, "<category>": 個体×カテゴリ（8軸。条件軸はカテゴリ内で推定し、
         成長型・芝ダ・距離はカテゴリ共通の値をそのまま使う）}
    """
    df = df[df[entity_col].notna()].copy()
    df[line_col] = df[line_col].fillna("unknown")
    sigma2 = float(df["residual"].var())
    base = pooled_slope(df, EST_AXES, entity_col)

    line = fit_level(df, line_col, EST_AXES, base, sigma2)
    glob = fit_level(df, entity_col, EST_AXES, line, sigma2, prior_key=line_col)
    attrs = dict(glob.attrs)
    glob = glob.merge(df[[entity_col, line_col]].drop_duplicates(entity_col), on=entity_col, how="left")
    glob.attrs = attrs
    result = {"line": line, "global": glob}
    for cat in categories:
        sub = df[df["category"] == cat]
        lv = fit_level(sub, entity_col, EST_CONDITION_AXES, glob, sigma2, prior_key=entity_col)
        fixed = [a for a in AXES if a not in CONDITION_AXES]
        attrs = dict(lv.attrs)
        lv = lv.merge(glob[[entity_col, line_col] + fixed + [f"{a}_se" for a in fixed]], on=entity_col, how="left")
        lv.attrs = attrs
        result[cat] = lv
    return result


def split_half_reliability(df: pd.DataFrame, entity_col: str, axes: list[str], min_runs: int = 300) -> pd.Series:
    """産駒を2つに分けて推定した傾きの相関（軸ごと）。

    分け方は馬単位（horse_id のハッシュ）。1頭の活躍馬だけで傾向が決まっていないかを確かめる。
    系統の事前分布を使うと2群の値が系統経由で似てしまうので、ここでは全体平均にだけ縮約する。
    """
    df = df[df[entity_col].notna()]
    half = pd.util.hash_pandas_object(df["horse_id"], index=False).to_numpy() % 2
    sigma2 = float(df["residual"].var())
    est = axes + [a for a in CONTROL_AXES if a not in axes]
    base = pooled_slope(df, est, entity_col)
    fits = []
    for h in (0, 1):
        f = fit_level(df[half == h], entity_col, est, base, sigma2)
        fits.append(f[f["n_runs"] >= min_runs // 2].set_index(entity_col))
    common = fits[0].index.intersection(fits[1].index)
    return pd.Series({a: fits[0].loc[common, a].corr(fits[1].loc[common, a]) for a in axes}, name=f"n={len(common)}")


TARGETS = {
    # 物差し: (列, 倍率, 表示単位)
    "idm": ("perf_idm", 1.0, "IDM"),
    "pct": ("perf_pct", 100.0, "着順pt"),
}
CLIP_SD = 2.5  # 同じ馬の平均からのずれを、全体のずれの標準偏差のこの倍数で切り詰める


def center_within_horse(
    df: pd.DataFrame, target_col: str, axes: list[str] = EST_AXES, scale: float = 1.0, clip_sd: float | None = CLIP_SD
) -> pd.DataFrame:
    """出来（target_col × scale）と説明変数を馬ごとに中心化し、"residual" 列に入れて返す。

    同じ馬の中での比較になるので、馬の能力差は消え、「その馬が条件Aで走るとBよりどれだけ良いか」だけが残る。
    1走しかない馬は全部 0 になり、推定に寄与しない。
    父馬・母父馬の傾きは、この値を産駒全体で集計したもの（= 産駒の条件による変化の平均）になる。

    clip_sd: 馬の平均からのずれを ±clip_sd × (全体のずれの標準偏差) で切り詰める。
    故障・出遅れ・初出走などの1走の大敗（IDM で平均より 60 低い、など）が、その馬の軸の値を大きくゆがめるのを防ぐ。
    """
    out = df[df[target_col].notna()].copy()
    out[axes] = out[axes].fillna(0.0)
    out["_target"] = out[target_col] * scale
    cols = axes + ["_target"]
    out[cols] = out[cols] - out.groupby("horse_id")[cols].transform("mean")
    if clip_sd is not None:
        lim = clip_sd * float(out["_target"].std())
        out["_target"] = out["_target"].clip(-lim, lim)
    out["residual"] = out["_target"]
    out.attrs["dev_sd"] = float(out["residual"].std())
    return out


def prepare_pooled(
    df: pd.DataFrame, target_col: str, axes: list[str] = EST_AXES, scale: float = 1.0, clip_sd: float | None = CLIP_SD
) -> pd.DataFrame:
    """父馬・母父馬用: 馬ごとの中心化をせず、産駒の全出走をそのまま使う形で "residual" を作る。

    center_within_horse は「同じ馬の中で条件A と条件B を比べる」ため、両方を走った産駒しか材料にならない。
    こちらは、グループ（父馬など）の中で全出走を比べる。芝しか走らない産駒も、ダートしか走らない産駒も材料になる。
    馬をまたいで比べるので、物差しは馬をまたいで比べられるもの（着順パーセンタイル、またはレースのレベルで
    補正した IDM）を使う前提。

    大敗の切り詰めは、center_within_horse と同じく「その馬の平均からのずれ」で行う（馬の平均は残す）。
    attrs["dev_sd"] には、表示の閾値をそろえるため、馬ごとのずれの標準偏差（center_within_horse と同じ定義）を入れる。
    """
    out = df[df[target_col].notna()].copy()
    out[axes] = out[axes].fillna(0.0)
    t = out[target_col] * scale
    horse_mean = t.groupby(out["horse_id"]).transform("mean")
    dev = t - horse_mean
    dev_sd = float(dev.std())
    if clip_sd is not None:
        dev = dev.clip(-clip_sd * dev_sd, clip_sd * dev_sd)
    out["residual"] = horse_mean + dev
    out.attrs["dev_sd"] = dev_sd
    return out
