"""適性判定 ver2（既存ロジック = horse_scores.py / pedigree_scores.py の改訂版）。

ver1 からの変更点:

1. 馬ごとの成長曲線を考慮する
   ver1 の成長は「4歳以上か」の1変数だけで、馬ごとの伸び方・衰え方は見ていなかった。そのため、
   若いうち（弱い時期）に走った条件は不得意、ピーク時に走った条件は得意に見えてしまう（例: 3歳春は1600m、
   古馬になって2000m → 距離が延びて強くなったのか、成長しただけなのかが分からない）。
   ver2 は、馬ごとの年齢カーブ（4歳までの伸び・4歳以降の伸び/衰え の折れ線）を経験ベイズで推定し、
   9軸の推定の前に出来から差し引く（detrend_growth）。
   成長型そのものは、その成長曲線の頂点 = 出来の最も高かった走（IDM 上位2走）の年齢で判定する。
2. 芝馬・ダート馬の判断
   ver1 は芝しか走っていない馬の芝ダの値が血統の事前分布そのままになり、カテゴリ平均を引くとダート寄りに見えた
   （アーモンドアイなど）。ver2 は「どちらの馬場で走らせたか」（陣営の判断）と「成績の差」を合わせて判定する。
   - 馬: 両方の馬場を MIN_SURFACE_RUNS 走以上していれば、IDM の平均が高い方。そうでなければ主に走った方
   - 父馬・母父馬: 産駒のピーク走（各産駒の IDM 上位2走）のうちダートの割合が、全体より高ければダート
3. 得意な距離帯
   ver1 は距離の傾き（延びると良いか）だった。ver2 は照合の正解・新ロジックと同じ4区分
   （1400m未満 / 1400〜1799m / 1800〜2199m / 2200m以上）のうち、最も好走した距離帯を選ぶ。
   - 馬: 距離帯ごとの IDM 上位2走の平均が最も高い帯
   - 父馬・母父馬: 産駒それぞれの得意な距離帯（同じ定義）の最頻値

ピークの判定には、レースをまたいで比べられる IDM を使う（着順パーセンタイルは相手が強くなると下がるため）。
上がり・ラップの形・全体時計・坂・回り・直線長は ver1 と同じ推定（成長曲線を差し引いた出来で）。
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from aptitude_model import AXES, TARGETS, fit_level, pooled_slope  # noqa: E402
from aptitude_types import level_dict  # noqa: E402

logger = logging.getLogger(__name__)

GROWTH_AXES = ["g_young", "g_old"]  # 4歳までの伸び / 4歳以降の伸び（マイナスなら衰え）
PEAK_AGE = 4  # 頂点の年齢がこれ以上なら晩成
N_PEAK = 2  # ピークとみなす走の数（IDM 上位）
MIN_RUNS_PEAK = 3  # ピークの判定に使う最低出走数（父馬・母父馬の集計対象の産駒）
MIN_SURFACE_RUNS = 3  # 芝ダを成績差で判定するのに必要な、少ない方の馬場の出走数
BAND_EDGES = [1400, 1800, 2200]  # 距離帯 1〜4
PEAK_COL = "perf_idm"
FIXED_AXES = ["x_growth", "x_surface", "x_distance"]
ENTITY_COLS = {"sire": "sire_name", "broodmare_sire": "broodmare_sire_name"}


def add_growth_basis(df: pd.DataFrame) -> pd.DataFrame:
    """年齢の折れ線（4歳で折れる）。g_young = min(年齢, 4) − 4、g_old = max(年齢 − 4, 0)。"""
    out = df.copy()
    age = out["horse_age"].astype(float)
    out["g_young"] = np.minimum(age, PEAK_AGE) - PEAK_AGE
    out["g_old"] = np.maximum(age - PEAK_AGE, 0)
    return out


def growth_curves(df: pd.DataFrame, target_col: str) -> pd.DataFrame:
    """馬ごとの成長曲線の傾き（g_young・g_old）。同じ馬の中で中心化し、全体の傾きへ経験ベイズで縮約する。

    出走数の少ない馬は全体の平均的な成長曲線に近づく。
    """
    d = add_growth_basis(df[df[target_col].notna() & df["horse_age"].notna()])
    cols = GROWTH_AXES + [target_col]
    c = d[["horse_id"] + cols].copy()
    c[cols] = c[cols] - c.groupby("horse_id")[cols].transform("mean")
    c["residual"] = c[target_col]
    sigma2 = float(c["residual"].var())
    base = pooled_slope(c, GROWTH_AXES, "horse_id")
    fit = fit_level(c, "horse_id", GROWTH_AXES, base, sigma2)
    logger.info("growth curve: population slope %s, tau2 %s", np.round(base, 2), fit.attrs["tau2"])
    return fit[["horse_id"] + GROWTH_AXES]


def detrend_growth(df: pd.DataFrame, target_col: str) -> pd.Series:
    """出来から、その馬の成長曲線による変化を差し引いた値。馬の平均は変えない（中心化した曲線を引く）。"""
    d = add_growth_basis(df)
    curve = growth_curves(df, target_col).set_index("horse_id")
    b = curve.reindex(d["horse_id"]).fillna(0.0).to_numpy()
    basis = d[GROWTH_AXES].fillna(d[GROWTH_AXES].mean())
    basis = basis - basis.groupby(d["horse_id"]).transform("mean")
    return df[target_col] - (basis.to_numpy() * b).sum(1)


def horse_peaks(df: pd.DataFrame) -> pd.DataFrame:
    """馬ごとのピークの情報: 頂点の年齢・ピーク走のダート割合・得意な距離帯・馬場ごとの出走数と IDM 平均。"""
    d = df[df[PEAK_COL].notna()].copy()
    d["horse_age"] = d["horse_age"].astype(float)
    d["band"] = np.digitize(d["distance"], BAND_EDGES) + 1
    d["dirt"] = (d["course_type"] == "dirt").astype(float)
    rank = d.groupby("horse_id")[PEAK_COL].rank(ascending=False, method="first")
    top = d[rank <= N_PEAK].groupby("horse_id").agg(peak_age=("horse_age", "mean"), peak_dirt=("dirt", "mean"))
    band_top = d.groupby(["horse_id", "band"])[PEAK_COL].apply(lambda s: s.nlargest(N_PEAK).mean()).unstack()
    surf = d.groupby(["horse_id", "dirt"])[PEAK_COL].agg(["size", "mean"]).unstack()
    out = d.groupby("horse_id").agg(
        n_runs=(PEAK_COL, "size"), min_age=("horse_age", "min"),
        sire_name=("sire_name", "first"), broodmare_sire_name=("broodmare_sire_name", "first"),
    ).join(top)
    out["best_band"] = band_top.idxmax(axis=1)
    out["n_turf"] = surf[("size", 0.0)].reindex(out.index).fillna(0) if ("size", 0.0) in surf else 0
    out["n_dirt"] = surf[("size", 1.0)].reindex(out.index).fillna(0) if ("size", 1.0) in surf else 0
    out["idm_turf"] = surf[("mean", 0.0)].reindex(out.index) if ("mean", 0.0) in surf else np.nan
    out["idm_dirt"] = surf[("mean", 1.0)].reindex(out.index) if ("mean", 1.0) in surf else np.nan
    # 成長の伸び: 4歳以降の上位2走 − 3歳以下の上位2走（両方の時期を走った馬だけ）
    early = d[d["horse_age"] < PEAK_AGE].groupby("horse_id")[PEAK_COL].apply(lambda s: s.nlargest(N_PEAK).mean())
    late = d[d["horse_age"] >= PEAK_AGE].groupby("horse_id")[PEAK_COL].apply(lambda s: s.nlargest(N_PEAK).mean())
    out["gain"] = (late - early).reindex(out.index)
    return out


def horse_fixed_levels(peaks: pd.DataFrame) -> pd.DataFrame:
    """馬の成長型・芝ダ・得意な距離帯（−1/1 と 1〜4）。"""
    out = pd.DataFrame(index=peaks.index)
    out["x_growth"] = np.where(peaks["peak_age"] >= PEAK_AGE, 1, -1)
    both = np.minimum(peaks["n_turf"], peaks["n_dirt"]) >= MIN_SURFACE_RUNS
    by_perf = np.where(peaks["idm_dirt"] > peaks["idm_turf"], 1, -1)
    by_exposure = np.where(peaks["n_dirt"] > peaks["n_turf"], 1, -1)
    out["x_surface"] = np.where(both, by_perf, by_exposure)
    out["x_distance"] = peaks["best_band"].astype(int)
    return out


def pedigree_fixed_levels(peaks: pd.DataFrame, name_col: str) -> pd.DataFrame:
    """父馬・母父馬の成長型・芝ダ・得意な距離帯。産駒（MIN_RUNS_PEAK 走以上）のピークを集計する。

    - 成長型: 産駒の成長の伸び（gain）の平均が、全体の産駒の平均より大きければ晩成。
      データ期間（2016年〜）より前にデビューした馬は前半が見えないので除く
    - 芝ダ: 産駒のピーク走のダート割合の平均が、全体より高ければダート
    - 距離帯: 産駒の得意な距離帯の最頻値
    """
    p = peaks[(peaks["n_runs"] >= MIN_RUNS_PEAK) & peaks[name_col].notna()]
    debut_seen = p[p["min_age"] < PEAK_AGE]
    g = debut_seen.groupby(name_col)["gain"].mean()
    s = p.groupby(name_col)["peak_dirt"].mean()
    band = p.groupby([name_col, "best_band"]).size().unstack(fill_value=0).idxmax(axis=1)
    out = pd.DataFrame(index=s.index)
    out["x_growth"] = np.where(g.reindex(out.index) > debut_seen["gain"].mean(), 1, -1)
    out.loc[g.reindex(out.index).isna().to_numpy(), "x_growth"] = 0
    out["x_surface"] = np.where(s > p["peak_dirt"].mean(), 1, -1)
    out["x_distance"] = band.reindex(out.index).astype(int)
    return out


def condition_levels(df: pd.DataFrame, target: str, detrend: bool) -> tuple[dict, dict]:
    """ver1 と同じ推定で、上がり・ラップの形・全体時計・坂・回り・直線長の高低とタイプ（カテゴリごと）。

    detrend=True なら、出来から馬ごとの成長曲線を差し引いてから推定する。
    Returns: ({category: 馬の DataFrame（horse_id 索引）}, {kind: {category: 父馬などの DataFrame（名前索引）}})
    """
    from horse_scores import category_levels, fit_horses
    from pedigree_scores import run as pedigree_run

    col = TARGETS[target][0]
    d = df[df[col].notna()].copy()
    if detrend:
        d[col] = detrend_growth(d, col)
    centered, glob, _, sigma2 = fit_horses(d, target)
    horses = {cat: t.set_index("horse_id") for cat, t in category_levels(d, centered, glob, sigma2).items()}
    table, _ = pedigree_run(d, target, "pooled")
    ped = {kind: {cat: t.set_index("entity_name") for cat, t in table[table["entity_type"] == kind].groupby("category")}
           for kind in ENTITY_COLS}
    return horses, ped


def build(df: pd.DataFrame, target: str, detrend: bool = True) -> dict:
    """照合用の出力: {"horse": {horse_id: {category: {...}}}, "sire"/"broodmare_sire": {名前: {category: {...}}}}。"""
    peaks = horse_peaks(df)
    fixed = {"horse": horse_fixed_levels(peaks)}
    for kind, name_col in ENTITY_COLS.items():
        fixed[kind] = pedigree_fixed_levels(peaks, name_col)
    horses, ped = condition_levels(df, target, detrend)
    out = {"target": target, "detrend": detrend, "horse": {}, "sire": {}, "broodmare_sire": {}}
    for kind, by_cat in [("horse", horses)] + list(ped.items()):
        f = fixed[kind]
        for cat, t in by_cat.items():
            for key, r in t.iterrows():
                lv = level_dict(r, AXES)
                if key in f.index:
                    lv.update({a: int(f.at[key, a]) for a in FIXED_AXES})
                else:
                    lv.update({a: None for a in FIXED_AXES})
                out[kind].setdefault(str(key), {})[cat] = {"levels": lv, "type_key": r["type_key"]}
    return out


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--cache", type=Path, required=True, help="entry_residual の parquet")
    p.add_argument("--target", choices=list(TARGETS), default="pct", help="条件軸の推定に使う物差し")
    p.add_argument("--no-detrend", action="store_true", help="成長曲線を差し引かない（比較用）")
    p.add_argument("--out-json", type=Path, required=True)
    args = p.parse_args()
    df = pd.read_parquet(args.cache)
    out = build(df, args.target, detrend=not args.no_detrend)
    args.out_json.write_text(json.dumps(out, ensure_ascii=False, default=str))
    logger.info("wrote %s", args.out_json)


if __name__ == "__main__":
    main()
