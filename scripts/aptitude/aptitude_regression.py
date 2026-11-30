"""階層ベイズ回帰による「今回の条件で見込まれる IDM の上積み」特徴量（as-of）。

モデル（出走 i、馬 h、父馬 s、母父馬 b、系統 l）:

    IDM_hi − mean_h(IDM) = (x_hi − mean_h(x)) · β_h + ε,   ε ~ N(0, σ²)
    β_h ~ N( 2/3·β_s + 1/3·β_b , diag(τ_h²) )
    β_s ~ N( β_l(s), diag(τ_s²) ),  β_b ~ N( β_l(b), diag(τ_b²) )
    β_l ~ N( β_0, diag(τ_l²) )

- 同じ馬の中で中心化するので、馬の能力差（切片）は消え、「条件が変わると、その馬の IDM がどれだけ変わるか」の傾きだけを推定する
- 正規分布の共役な階層モデルなので、各階層の事後平均は閉じた形で求まる（β = (Sxx + Λ)^-1 (Sxy + Λ β_prior)、Λ = σ²/τ²）。
  ハイパーパラメータ τ² はモーメント法で推定する（経験ベイズ）。50万出走 × 月次 119 回の推定を MCMC で回すのは現実的でないため
- x（16列）: ダート / 距離帯 2〜4 / 年齢 3歳春・3歳夏以降・4・5・6歳以上（2歳が基準）/ 上がり・ラップの形・全体時計 /
  坂・左回り・直線 / レースのレベル（出走馬の発走前 IDM の平均）
  過去走の推定には実際の上がり・ラップ・時計を使い、今回のレースには発走前に分かる見込み値を入れる（線形なので E[y] = β·E[x]）
  - 上がり・時計: コース（場×芝ダ×距離×内外）× 予想馬場（KAA 前日版）の、前日までのレースの平均（カテゴリ×予想馬場へ縮約）
  - ラップの形: カテゴリ × JRDB のペース予想 の、前日までのレースの平均
- 月初ごとのスナップショット: その月より前の出走だけで推定し、その月の出走に当てはめる

出力（IDM の単位）:
- apr_own: β_h · (x_今回 − その馬の過去走の x の平均)。その馬にとって今回の条件がどれだけ上積み/目減りか（過去走なしは欠損）
- apr_own_{growth,surface,distance,shape,course,level}: apr_own の変数グループ別の内訳
- apr_pop: β_h · (x_今回 − 全体の x の平均)。新馬も血統の傾きで値が出る
- apr_sire / apr_bms: 父馬 / 母父馬の傾きだけで求めた apr_pop
- apr_own_rc / apr_pop_rc: レース内の平均を引いた値
"""

from __future__ import annotations

import argparse
import logging
import sys
import warnings
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, replace
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from aptitude_model import center_within_horse, estimate_tau2, group_stats, pooled_slope, shrink  # noqa: E402
from aptitude_te import asof_rate, race_attributes  # noqa: E402

logger = logging.getLogger(__name__)
warnings.filterwarnings("ignore")

GROUPS = {
    "growth": ["a3s", "a3a", "a4", "a5", "a6"],
    "surface": ["dirt"],
    "distance": ["b2", "b3", "b4"],
    "shape": ["agari", "lap", "time"],
    "course": ["slope", "left", "straight"],
    "level": ["level"],
}
EXP_K = 10.0
FIRST_SNAPSHOT = "2017-01-01"
TARGET = "perf_idm"
_G: dict = {}


@dataclass(frozen=True)
class Config:
    """推定の設定（評価で候補を比べるため）。

    groups: 変数グループ → 列。距離を連続値にするなら distance=["dist", "dist2"]
    sire_weight: 馬の事前分布での父馬の重み（残りが母父馬）
    tau_scale: 推定した τ²（傾きのばらつき）の倍率。小さいほど強く縮約する
    ped_tau_scale: 系統・父馬・母父馬の段にだけ、さらにかける τ² の倍率
    clip_sd: 同じ馬の平均からのずれの切り詰め（None なら切り詰めない）
    """

    groups: tuple = tuple((k, tuple(v)) for k, v in GROUPS.items())
    sire_weight: float = 2 / 3
    tau_scale: float = 1.0
    ped_tau_scale: float = 1.0
    clip_sd: float | None = 2.5

    @property
    def axes(self) -> list[str]:
        return [a for _, cols in self.groups for a in cols]


DEFAULT = Config()


def _selected() -> Config:
    """評価（aptitude_regression_eval.py、2019〜2023年で選び2024〜2026年で確認）で選んだ設定:
    τ² を 0.25 倍（縮約を強く）・距離を連続値（距離と2乗）。"""
    return replace(with_groups(DEFAULT, distance=["dist", "dist2"]), tau_scale=0.25)


def with_groups(cfg: Config, **changes: list[str] | None) -> Config:
    """変数グループを差し替えた設定（None ならそのグループを外す）。"""
    g = dict(cfg.groups)
    for k, v in changes.items():
        if v is None:
            g.pop(k, None)
        else:
            g[k] = tuple(v)
    return replace(cfg, groups=tuple(g.items()))


def _asof_mean(r: pd.DataFrame, key: pd.Series, col: str) -> tuple[pd.Series, pd.Series]:
    ok = r[col].notna()
    s, n = asof_rate(r[ok], key[ok], col)
    return s.reindex(r.index).fillna(0.0), n.reindex(r.index).fillna(0.0)


def expected_conditions(df: pd.DataFrame) -> pd.DataFrame:
    """レースごとの、発走前に分かる上がり・ラップの形・全体時計の見込み値（前日までのレースの平均）。"""
    races = df.drop_duplicates("race_id")[["race_id", "race_date", "category", "venue_code", "course_type", "distance",
                                           "inner_outer", "track3", "pace_forecast", "x_agari", "x_lap", "x_time"]]
    races = races.reset_index(drop=True)
    course = races[["venue_code", "course_type", "distance", "inner_outer"]].astype(str).agg("|".join, axis=1)
    trk = races["track3"].astype(str)
    out = races[["race_id"]].copy()
    for ax, name in (("x_agari", "exp_agari"), ("x_time", "exp_time")):
        cs, cn = _asof_mean(races, course + "|" + trk, ax)
        gs, gn = _asof_mean(races, races["category"] + "|" + trk, ax)
        prior = (gs / gn.replace(0, np.nan)).fillna(0.0)
        with_trk = (cs + EXP_K * prior) / (cn + EXP_K)
        # 予想馬場が欠けているレースはコースだけで
        cs2, cn2 = _asof_mean(races, course, ax)
        gs2, gn2 = _asof_mean(races, races["category"], ax)
        prior2 = (gs2 / gn2.replace(0, np.nan)).fillna(0.0)
        no_trk = (cs2 + EXP_K * prior2) / (cn2 + EXP_K)
        out[name] = np.where(races["track3"].notna(), with_trk, no_trk)
    ps, pn = _asof_mean(races, races["category"] + "|" + races["pace_forecast"].astype(str), "x_lap")
    out["exp_lap"] = np.where(races["pace_forecast"].notna(), (ps / pn.replace(0, np.nan)).fillna(0.0), 0.0)
    return out


def prepare(entries: pd.DataFrame, race_pre: pd.DataFrame, extra: pd.DataFrame) -> pd.DataFrame:
    """出走ごとの発走前の属性と、上がり・ラップ・時計の見込み値。"""
    df = race_attributes(entries, race_pre, extra)
    return df.merge(expected_conditions(df), on="race_id", how="left")


def design(df: pd.DataFrame, today: bool, axes: list[str]) -> pd.DataFrame:
    """説明変数の表。today=True なら上がり・ラップ・時計を発走前の見込み値にする。"""
    x = pd.DataFrame(index=df.index)
    for col, age in (("a3s", "3s"), ("a3a", "3a"), ("a4", "4"), ("a5", "5"), ("a6", "6+")):
        x[col] = (df["age6"] == age).astype(float)
    x["dirt"] = (df["course_type"] == "dirt").astype(float)
    dist = df["distance"].astype(float)
    band = np.digitize(dist, [1400, 1800, 2200]) + 1
    for b in (2, 3, 4):
        x[f"b{b}"] = (band == b).astype(float)
    x["dist"] = (dist - 1800) / 400
    x["dist2"] = x["dist"] ** 2
    src = {"agari": "exp_agari", "lap": "exp_lap", "time": "exp_time"} if today else {"agari": "x_agari", "lap": "x_lap", "time": "x_time"}
    for k, c in src.items():
        x[k] = df[c].astype(float)
    x["slope"], x["left"], x["straight"] = df["x_slope"], df["x_left"], df["x_straight"]
    x["level"] = df["x_level"]
    return x[axes].astype(float)


def _fit_level(df: pd.DataFrame, group_col: str, axes: list[str], prior, sigma2: float, tau_scale: float,
               prior_key: str | None = None) -> pd.DataFrame:
    """aptitude_model.fit_level と同じ推定（正規分布の共役な事後平均）で、τ² に倍率をかけられるようにしたもの。"""
    stats = group_stats(df, group_col, axes)
    keys_df = pd.DataFrame({group_col: stats.keys})
    if isinstance(prior, np.ndarray):
        beta0 = np.tile(prior, (len(keys_df), 1))
    else:
        if prior_key != group_col:
            keys_df = keys_df.merge(df[[group_col, prior_key]].drop_duplicates(group_col), on=group_col, how="left")
        beta0 = keys_df[[prior_key]].merge(prior[[prior_key] + axes], on=prior_key, how="left")[axes].fillna(0.0).to_numpy()
        keys_df = keys_df[[group_col]]
    tau2 = estimate_tau2(stats, beta0, sigma2) * tau_scale
    beta, _ = shrink(stats, beta0, sigma2 / tau2)
    out = keys_df.copy()
    out[axes] = beta
    return out


def fit_snapshot(hist: pd.DataFrame, cfg: Config = DEFAULT) -> dict:
    """スナップショット時点までの出走で、系統 → 父馬・母父馬 → 馬 の傾きを推定する。"""
    ax = cfg.axes
    d = pd.concat([hist[["horse_id", "sire_name", "broodmare_sire_name", "sire_line_code", "broodmare_sire_line_code", TARGET]],
                   design(hist, False, ax)], axis=1)
    c = center_within_horse(d, TARGET, axes=ax, clip_sd=cfg.clip_sd)
    sigma2 = float(c["residual"].var())
    base = pooled_slope(c, ax, "horse_id")
    ped = {}
    for kind, ent, line in (("sire", "sire_name", "sire_line_code"), ("bms", "broodmare_sire_name", "broodmare_sire_line_code")):
        s = c[c[ent].notna()].copy()
        s[line] = s[line].fillna("unknown")
        pts = cfg.tau_scale * cfg.ped_tau_scale
        lv = _fit_level(s, line, ax, base, sigma2, pts)
        ped[kind] = _fit_level(s, ent, ax, lv, sigma2, pts, prior_key=line).set_index(ent)[ax]
    horses = c.drop_duplicates("horse_id")[["horse_id", "sire_name", "broodmare_sire_name"]]
    prior = horse_prior(horses, ped, base, cfg.sire_weight)
    h = _fit_level(c, "horse_id", ax, prior.reset_index(), sigma2, cfg.tau_scale, prior_key="horse_id").set_index("horse_id")[ax]
    xm = d.assign(**{a: d[a].fillna(0.0) for a in ax}).groupby("horse_id")[ax].mean()
    ym = d.groupby("horse_id")[TARGET].mean()
    n = d.groupby("horse_id").size()
    last = hist.sort_values("race_date").groupby("horse_id")[["course_type", "distance", "x_slope", "venue_code"]].last()
    return {"cfg": cfg, "base": base, "sire": ped["sire"], "bms": ped["bms"], "horse": h, "xbar_h": xm, "ybar_h": ym,
            "n_h": n, "last_h": last, "xbar_pop": d[ax].fillna(0.0).mean().to_numpy()}


def horse_prior(horses: pd.DataFrame, ped: dict, base: np.ndarray, sire_weight: float) -> pd.DataFrame:
    """馬の事前分布 = 父馬の傾き × sire_weight + 母父馬の傾き × (1 − sire_weight)。分からない方は全体の傾きで埋める。"""
    s = ped["sire"].reindex(horses["sire_name"]).to_numpy()
    b = ped["bms"].reindex(horses["broodmare_sire_name"]).to_numpy()
    s = np.where(np.isnan(s), base, s)
    b = np.where(np.isnan(b), base, b)
    return pd.DataFrame(sire_weight * s + (1 - sire_weight) * b,
                        index=pd.Index(horses["horse_id"].to_numpy(), name="horse_id"), columns=list(ped["sire"].columns))


def predict_month(m: dict, month: pd.DataFrame, today: bool = True) -> pd.DataFrame:
    """スナップショットの推定を、その月の出走に当てはめた特徴量。

    today=False なら上がり・ラップ・時計に実際の値を入れる（推定そのものの良し悪しを見る診断用。特徴量には使えない）。
    """
    cfg = m["cfg"]
    ax = cfg.axes
    xt = design(month, today, ax).fillna(0.0).to_numpy()
    # 馬の傾き: 過去走のある馬は推定値、ない馬は血統の事前分布
    prior = horse_prior(month.drop_duplicates("horse_id")[["horse_id", "sire_name", "broodmare_sire_name"]],
                        {"sire": m["sire"], "bms": m["bms"]}, m["base"], cfg.sire_weight)
    beta_h = m["horse"].reindex(month["horse_id"]).to_numpy()
    beta_h = np.where(np.isnan(beta_h), prior.reindex(month["horse_id"]).to_numpy(), beta_h)
    xbar_h = m["xbar_h"].reindex(month["horse_id"]).to_numpy()
    d_own = (xt - xbar_h) * beta_h  # 過去走なしは NaN
    d_pop = (xt - m["xbar_pop"]) * beta_h
    out = month[["race_id", "horse_id"]].copy()
    no_hist = np.isnan(xbar_h).any(1)
    out["apr_own"] = np.where(no_hist, np.nan, d_own.sum(1))
    idx = {a: i for i, a in enumerate(ax)}
    for g, cols in cfg.groups:
        out[f"apr_own_{g}"] = np.where(no_hist, np.nan, d_own[:, [idx[a] for a in cols]].sum(1))
    out["apr_pop"] = d_pop.sum(1)
    for kind, col in (("sire", "sire_name"), ("bms", "broodmare_sire_name")):
        b = m[kind].reindex(month[col]).to_numpy()
        out[f"apr_{kind}"] = ((xt - m["xbar_pop"]) * b).sum(1)  # 欠損の父馬は NaN のまま
    out["apr_base"] = np.where(no_hist, np.nan, ((xt - xbar_h) * m["base"]).sum(1))  # 全体共通の傾きだけ（評価の比較用）
    return out


def _month(cutoff: pd.Timestamp) -> pd.DataFrame:
    df, cfg = _G["df"], _G.get("cfg", DEFAULT)
    nxt = cutoff + pd.offsets.MonthBegin(1)
    month = df[(df["race_date"] >= cutoff) & (df["race_date"] < nxt)]
    if month.empty:
        return pd.DataFrame()
    m = fit_snapshot(df[(df["race_date"] < cutoff) & df[TARGET].notna()], cfg)
    return predict_month(m, month)


def _init(df: pd.DataFrame, cfg: Config = DEFAULT) -> None:
    _G["df"], _G["cfg"] = df, cfg


def build(entries: pd.DataFrame, race_pre: pd.DataFrame, extra: pd.DataFrame, workers: int, cfg: Config = DEFAULT) -> pd.DataFrame:
    df = prepare(entries, race_pre, extra)
    cutoffs = pd.date_range(FIRST_SNAPSHOT, df["race_date"].max(), freq="MS")
    parts = []
    with ProcessPoolExecutor(workers, initializer=_init, initargs=(df, cfg)) as ex:
        for c, part in zip(cutoffs, ex.map(_month, cutoffs)):
            parts.append(part)
            logger.info("snapshot %s: %d runs", c.date(), len(part))
    out = pd.concat(parts, ignore_index=True)
    for c in ("apr_own", "apr_pop"):
        out[f"{c}_rc"] = out[c] - out.groupby("race_id")[c].transform("mean")
    out = out.drop(columns=["apr_base"])
    cols = [c for c in out.columns if c.startswith("apr_")]
    out[cols] = out[cols].astype("float32")
    return out


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--entries", type=Path, required=True)
    p.add_argument("--race-pre", type=Path, required=True)
    p.add_argument("--extra", type=Path, required=True)
    p.add_argument("--workers", type=int, default=2)
    p.add_argument("--config", choices=["default", "selected"], default="selected")
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    cfg = _selected() if args.config == "selected" else DEFAULT
    out = build(pd.read_parquet(args.entries), pd.read_parquet(args.race_pre), pd.read_parquet(args.extra), args.workers, cfg)
    out.to_parquet(args.out)
    logger.info("wrote %s %s", args.out, out.shape)


if __name__ == "__main__":
    main()
