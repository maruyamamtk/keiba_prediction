"""階層ベイズ回帰（aptitude_regression.py）の候補を、「次の1走の IDM のずれ」の予測で比べる。

各月初にその月より前の出走だけで推定し、その月の出走（過去走が1走以上ある馬）を予測する。
- 正解: IDM_今回 − その馬の過去走の IDM の平均（＝条件などによる「いつもとのずれ」）
- 予測: apr_own = β_馬 · (x_今回の見込み − その馬の過去走の x の平均)
- 比較の基準: ずれ 0（過去平均がそのまま出る）/ 全体共通の傾きだけ（apr_base）

指標（候補ごと・区分ごと）:
- skill: 1 − MSE(予測) / MSE(ずれ 0)。正解は ±2.5σ で切り詰める（1走の大敗で結果が決まらないように）。skill_raw は切り詰めなし
- skill_base: 全体共通の傾きだけの skill（馬・血統ごとの傾きを推定する意味があるかの比較）
- calib: 正解を予測で回帰した傾き。1 なら予測の振れ幅が適正、1 未満なら振れすぎ（縮約不足）
- rank: 同じレースの馬（評価対象が5頭以上）での、予測と正解の順位相関の平均
- skill_actx: 上がり・ラップ・時計に実際の値を入れた予測の skill（推定そのものの良し悪し。特徴量には使えない）
区分: 過去走の数（1-2 / 3-5 / 6+）、前走から芝ダ・距離帯・坂の区分が変わった出走

使い方:
    .venv/bin/python scripts/aptitude/aptitude_regression_eval.py --prep <prep parquet> --start 2019-01 --end 2023-12 \\
        --step 2 --candidates default tau0.5 tau2 sire0.5 sire1 noage nolevel distcont noclip --out <結果 csv>
    （--prep が無ければ --entries/--race-pre/--extra から作って保存する）
"""

from __future__ import annotations

import argparse
import logging
import sys
import warnings
from concurrent.futures import ProcessPoolExecutor
from dataclasses import replace
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import aptitude_regression as ar  # noqa: E402

logger = logging.getLogger(__name__)
warnings.filterwarnings("ignore")

CANDIDATES = {
    "default": ar.DEFAULT,
    "tau0.5": replace(ar.DEFAULT, tau_scale=0.5),
    "tau0.25": replace(ar.DEFAULT, tau_scale=0.25),
    "tau2": replace(ar.DEFAULT, tau_scale=2.0),
    "sire0.5": replace(ar.DEFAULT, sire_weight=0.5),
    "sire1": replace(ar.DEFAULT, sire_weight=1.0),
    "noage": ar.with_groups(ar.DEFAULT, growth=None),
    "nolevel": ar.with_groups(ar.DEFAULT, level=None),
    "distcont": ar.with_groups(ar.DEFAULT, distance=["dist", "dist2"]),
    "noclip": replace(ar.DEFAULT, clip_sd=None),
    # 2回目（2019〜2023年の隔月で τ² を小さくするほど良く、calib もまだ 1 未満だったため）
    "tau0.15": replace(ar.DEFAULT, tau_scale=0.15),
    "tau0.1": replace(ar.DEFAULT, tau_scale=0.1),
    "tau0.05": replace(ar.DEFAULT, tau_scale=0.05),
    "tau0.25_dc": replace(ar.with_groups(ar.DEFAULT, distance=["dist", "dist2"]), tau_scale=0.25),
    "tau0.1_dc": replace(ar.with_groups(ar.DEFAULT, distance=["dist", "dist2"]), tau_scale=0.1),
    # 3回目（過去走1〜2走の馬だけ calib≈0.6 = 血統の傾きが振れすぎ）
    "tau0.25_dc_ped0.5": replace(ar.with_groups(ar.DEFAULT, distance=["dist", "dist2"]), tau_scale=0.25, ped_tau_scale=0.5),
    "tau0.25_dc_ped0.25": replace(ar.with_groups(ar.DEFAULT, distance=["dist", "dist2"]), tau_scale=0.25, ped_tau_scale=0.25),
    "tau0.25_dc_ped0.1": replace(ar.with_groups(ar.DEFAULT, distance=["dist", "dist2"]), tau_scale=0.25, ped_tau_scale=0.1),
}
CLIP_SD = 2.5
_G: dict = {}


def _init(df: pd.DataFrame, cfgs: dict) -> None:
    _G["df"], _G["cfgs"] = df, cfgs


def _eval_month(args: tuple[str, pd.Timestamp]) -> pd.DataFrame:
    name, cutoff = args
    df, cfg = _G["df"], _G["cfgs"][name]
    nxt = cutoff + pd.offsets.MonthBegin(1)
    month = df[(df["race_date"] >= cutoff) & (df["race_date"] < nxt) & df[ar.TARGET].notna()]
    m = ar.fit_snapshot(df[(df["race_date"] < cutoff) & df[ar.TARGET].notna()], cfg)
    month = month[month["horse_id"].isin(m["n_h"].index)]
    if month.empty:
        return pd.DataFrame()
    p = ar.predict_month(m, month)
    pa = ar.predict_month(m, month, today=False)
    out = month[["race_id", "horse_id"]].copy()
    out["cand"], out["month"] = name, str(cutoff.date())[:7]
    out["actual"] = (month[ar.TARGET] - m["ybar_h"].reindex(month["horse_id"]).to_numpy()).to_numpy()
    out["pred"], out["pred_base"], out["pred_actx"] = p["apr_own"].to_numpy(), p["apr_base"].to_numpy(), pa["apr_own"].to_numpy()
    out["n_prior"] = m["n_h"].reindex(month["horse_id"]).to_numpy()
    last = m["last_h"].reindex(month["horse_id"])
    band = lambda s: np.digitize(s.astype(float), [1400, 1800, 2200])  # noqa: E731
    out["chg_surface"] = (last["course_type"].to_numpy() != month["course_type"].to_numpy())
    out["chg_distance"] = band(last["distance"]) != band(month["distance"])
    out["chg_slope"] = last["x_slope"].to_numpy() != month["x_slope"].to_numpy()
    return out


def _skill(a: np.ndarray, p: np.ndarray) -> float:
    return float(1 - np.mean((a - p) ** 2) / np.mean(a**2))


def summarize(r: pd.DataFrame) -> pd.DataFrame:
    rows = []
    lim = CLIP_SD * r["actual"].std()
    r = r.assign(actual_c=r["actual"].clip(-lim, lim))
    segs = {"all": r["cand"].notna(), "prior1-2": r["n_prior"] <= 2, "prior3-5": r["n_prior"].between(3, 5),
            "prior6+": r["n_prior"] >= 6, "chg_surface": r["chg_surface"], "chg_distance": r["chg_distance"],
            "chg_slope": r["chg_slope"]}
    for cand, g in r.groupby("cand", sort=False):
        for seg, mask in segs.items():
            s = g[mask.loc[g.index]]
            a, p = s["actual_c"].to_numpy(), s["pred"].to_numpy()
            rk = s.groupby("race_id").filter(lambda x: len(x) >= 5).groupby("race_id").apply(
                lambda x: x["pred"].rank().corr(x["actual"].rank())) if seg == "all" else pd.Series(dtype=float)
            rows.append({
                "cand": cand, "seg": seg, "n": len(s),
                "skill": round(_skill(a, p), 4),
                "skill_raw": round(_skill(s["actual"].to_numpy(), p), 4),
                "skill_base": round(_skill(a, s["pred_base"].to_numpy()), 4),
                "skill_actx": round(_skill(a, s["pred_actx"].to_numpy()), 4),
                "calib": round(float(np.cov(a, p)[0, 1] / np.var(p, ddof=1)), 3),
                "rank": round(float(rk.mean()), 4) if len(rk) else np.nan,
            })
    return pd.DataFrame(rows)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--prep", type=Path, required=True)
    p.add_argument("--entries", type=Path)
    p.add_argument("--race-pre", type=Path)
    p.add_argument("--extra", type=Path)
    p.add_argument("--start", default="2019-01")
    p.add_argument("--end", default="2023-12")
    p.add_argument("--step", type=int, default=1, help="評価する月の間隔（候補の絞り込みでは 2 で軽くする）")
    p.add_argument("--candidates", nargs="+", default=list(CANDIDATES))
    p.add_argument("--workers", type=int, default=3)
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    if args.prep.exists():
        df = pd.read_parquet(args.prep)
    else:
        df = ar.prepare(pd.read_parquet(args.entries), pd.read_parquet(args.race_pre), pd.read_parquet(args.extra))
        df.to_parquet(args.prep)
    months = pd.date_range(args.start + "-01", args.end + "-01", freq="MS")[:: args.step]
    jobs = [(c, mth) for c in args.candidates for mth in months]
    cfgs = {c: CANDIDATES[c] for c in args.candidates}
    parts = []
    with ProcessPoolExecutor(args.workers, initializer=_init, initargs=(df, cfgs)) as ex:
        for (c, mth), part in zip(jobs, ex.map(_eval_month, jobs)):
            parts.append(part)
            logger.info("%s %s: %d", c, mth.date(), len(part))
    r = pd.concat(parts, ignore_index=True)
    r.to_parquet(args.out.with_suffix(".parquet"))
    s = summarize(r)
    s.to_csv(args.out, index=False)
    pd.set_option("display.width", 200)
    print(s[s["seg"] == "all"].to_string(index=False))
    print(s.pivot(index="cand", columns="seg", values="skill").to_string())


if __name__ == "__main__":
    main()
