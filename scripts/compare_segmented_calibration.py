#!/usr/bin/env python3
"""校正方式の比較（Issue #471: 人気馬・少頭数本命の過大評価）

1モデルを固定し、校正器を「当てはめ期間」でフィット → 「評価期間」で比べる。
本番（monthly_retrain）と同じく、当てはめ期間は test 期間の先頭 90 日、
評価期間はその後（ホールドアウト＋本番稼働後）を想定している。

比べる案:
  base     : 旧方式。全レースまとめて1本のアイソトニック → レース内 sum=k に比例配分で再正規化
  logit    : 採用案。同じアイソトニック → ロジット空間の一律シフトで sum=k に再正規化
  size     : 頭数帯ごとにアイソトニック（データ不足の帯は全体の校正器で代用）
  rank_lr  : ロジスティック回帰（logit(p_iso), レース内順位, 頭数）で補正
  market   : ロジスティック回帰（logit(p_iso), logit(市場の複勝確率)）で市場とブレンド
  size_mkt : size + market

出力: 案ごとの Brier / ECE / 想定人気別・頭数別本命・予測確率帯別のズレ（JSON）

Usage:
  .venv/bin/python scripts/compare_segmented_calibration.py \\
      --project-id keiba-prediction-1768734113 \\
      --model-path /path/to/lgbm_ranker_multi_20260927.txt \\
      --fit-from 2026-05-02 --fit-to 2026-07-30 \\
      --eval-from 2026-07-31 --eval-to 2026-11-28 \\
      --cache /path/to/cache.parquet --output /path/to/result.json
"""

import argparse
import json
import logging
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.models.calibration import (  # noqa: E402
    apply_isotonic_calibration,
    compute_calibration_metrics,
    fit_calibration_isotonic,
    normalize_win_place_prob,
)
from src.models.lgbm_ranker_multi import LGBMRankerMulti  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)
# ロジスティック回帰の行列積が出す数値警告（結果には影響しない）を抑える
warnings.filterwarnings("ignore", category=RuntimeWarning)

SIZE_BINS = [0, 10, 13, 16, 18]
SIZE_LABELS = ["〜10頭", "11〜13頭", "14〜16頭", "17〜18頭"]
POP_BINS = [0, 1, 3, 6, 9, 18]
POP_LABELS = ["1番人気", "2〜3番人気", "4〜6番人気", "7〜9番人気", "10番人気〜"]
PROB_BINS = [0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 1.0001]


def load_data(project_id: str, feats: list[str], date_from: str, date_to: str) -> pd.DataFrame:
    from google.cloud import bigquery

    extra = [c for c in ["race_id", "race_date", "horse_number", "num_horses", "base_odds"] if c not in feats]
    cols = ",".join(f"t.`{c}`" for c in extra + feats)
    q = f"""
    SELECT {cols}, r.finish_position
    FROM `{project_id}.features.training_data` t
    LEFT JOIN `{project_id}.raw.race_results` r USING (race_id, horse_number)
    WHERE t.race_date BETWEEN '{date_from}' AND '{date_to}'
    ORDER BY t.race_id, t.horse_number
    """
    return bigquery.Client(project=project_id).query(q).to_dataframe()


def _logit(p: np.ndarray) -> np.ndarray:
    p = np.clip(p, 1e-4, 1 - 1e-4)
    return np.log(p / (1 - p))


def renormalize(df: pd.DataFrame, col: str, n_places: int = 3) -> pd.Series:
    """レース内で sum=min(k,n)・各馬≤1 に再正規化する（apply_isotonic_calibration と同じ処理）"""
    from src.models.calibration import _water_fill

    def _f(v: pd.Series) -> pd.Series:
        x = v.values.astype(float)
        k = float(min(n_places, len(x)))
        base = x / x.sum() if x.sum() > 1e-12 else np.full(len(x), 1 / len(x))
        return pd.Series(_water_fill(base, base * k), index=v.index)

    return df.groupby("race_id")[col].transform(_f)


def add_base_columns(df: pd.DataFrame) -> pd.DataFrame:
    df = normalize_win_place_prob(df, temperature=1.0)
    df["p_raw"] = df["win_place_prob"]
    df["n"] = df.groupby("race_id")["race_id"].transform("size")
    df["size_band"] = pd.cut(df["n"], SIZE_BINS, labels=SIZE_LABELS).astype(str)
    df["rank"] = df.groupby("race_id")["pred_score"].rank(ascending=False, method="first")
    odds = pd.to_numeric(df["base_odds"], errors="coerce")
    df["inv_odds"] = (1.0 / odds).fillna(0.0)
    # 想定オッズの逆数を勝率とみなし、同じ water-fill で複勝確率（sum=k）に変換
    df["p_mkt"] = renormalize(df.assign(_w=df["inv_odds"] + 1e-6), "_w")
    df["mkt_rank"] = df.groupby("race_id")["inv_odds"].rank(ascending=False, method="first")
    return df


def fit_all(fit: pd.DataFrame) -> dict:
    from sklearn.linear_model import LogisticRegression

    # base は旧方式（比例配分）で比べるため renorm を明示する。logit は apply_all で別に作る
    models = {"global": {**fit_calibration_isotonic(fit), "renorm": "proportional"}}
    models["size"] = {}
    for band in SIZE_LABELS:
        sub = fit[fit["size_band"] == band]
        if sub["race_id"].nunique() >= 50:
            models["size"][band] = {**fit_calibration_isotonic(sub), "renorm": "proportional"}
    fit = fit.copy()
    fit["p_iso"] = apply_isotonic_calibration(fit, models["global"])["win_place_prob"].values
    fit["p_size"] = apply_size(fit, models)
    y = fit["is_place"].values

    def rank_x(d: pd.DataFrame, pcol: str) -> np.ndarray:
        return np.column_stack([
            _logit(d[pcol].values), (d["rank"] == 1).astype(float), d["rank"].between(2, 3).astype(float),
            np.log(d["n"].values), _logit(d[pcol].values) * np.log(d["n"].values),
        ])

    def mkt_x(d: pd.DataFrame, pcol: str) -> np.ndarray:
        return np.column_stack([_logit(d[pcol].values), _logit(d["p_mkt"].values)])

    models["rank_lr"] = LogisticRegression(C=1e4, max_iter=1000).fit(rank_x(fit, "p_iso"), y)
    models["market"] = LogisticRegression(C=1e4, max_iter=1000).fit(mkt_x(fit, "p_iso"), y)
    models["size_mkt"] = LogisticRegression(C=1e4, max_iter=1000).fit(mkt_x(fit, "p_size"), y)
    models["_rank_x"], models["_mkt_x"] = rank_x, mkt_x
    for k in ["market", "size_mkt"]:
        logger.info("%s 係数: model=%.3f market=%.3f", k, *models[k].coef_[0])
    return models


def apply_size(d: pd.DataFrame, models: dict) -> np.ndarray:
    out = pd.Series(np.nan, index=d.index)
    for band, g in d.groupby("size_band"):
        calib = models["size"].get(band, models["global"])
        out.loc[g.index] = apply_isotonic_calibration(g, calib)["win_place_prob"].values
    return out.values


def apply_all(d: pd.DataFrame, models: dict) -> pd.DataFrame:
    d = d.copy()
    d["p_base"] = apply_isotonic_calibration(d, models["global"])["win_place_prob"].values
    d["p_iso"] = d["p_base"]
    d["p_logit"] = apply_isotonic_calibration(d, {**models["global"], "renorm": "logit"})["win_place_prob"].values
    d["p_size"] = apply_size(d, models)
    for name, xfn, pcol in [("rank_lr", "_rank_x", "p_iso"), ("market", "_mkt_x", "p_iso"),
                            ("size_mkt", "_mkt_x", "p_size")]:
        d[f"_{name}"] = models[name].predict_proba(models[xfn](d, pcol))[:, 1]
        d[f"p_{name}"] = renormalize(d, f"_{name}").values
    return d


def gap_table(d: pd.DataFrame, pcol: str, key: str) -> list[dict]:
    g = d.groupby(key, observed=True).agg(n=("is_place", "size"), pred=(pcol, "mean"), actual=("is_place", "mean"))
    return [{"band": str(i), "n": int(r.n), "pred": float(r.pred), "actual": float(r.actual),
             "gap": float(r.actual - r.pred)} for i, r in g.iterrows()]


def evaluate(d: pd.DataFrame, pcol: str) -> dict:
    m = compute_calibration_metrics(d[pcol].values, d["is_place"].values)
    d = d.assign(
        pop_band=pd.cut(d["mkt_rank"], POP_BINS, labels=POP_LABELS).astype(str),
        prob_band=pd.cut(d[pcol], PROB_BINS).astype(str),
    )
    top = d[d["rank"] == 1]
    pop = gap_table(d, pcol, "pop_band")
    size_top = gap_table(top, pcol, "size_band")
    hi = d[d[pcol] >= 0.5]
    return {
        "brier": m["brier"], "ece": m["ece"], "log_loss": m["log_loss"],
        "pop": pop, "size_top1": size_top, "prob_bands": gap_table(d, pcol, "prob_band"),
        # 受け入れ条件の要約: 帯ごとのズレの絶対値の頭数加重平均
        "pop_abs_gap": float(np.average([abs(r["gap"]) for r in pop], weights=[r["n"] for r in pop])),
        "size_top1_abs_gap": float(np.average([abs(r["gap"]) for r in size_top], weights=[r["n"] for r in size_top])),
        "high_prob_gap": float(hi["is_place"].mean() - hi[pcol].mean()) if len(hi) else None,
        "high_prob_n": int(len(hi)),
    }


def cross_validate(df: pd.DataFrame, variants: dict, repeats: int) -> pd.DataFrame:
    """レース単位の 50/50 分割を repeats 回（両向きで 2×repeats 回）行い、指標の平均と標準偏差を返す。

    評価期間の頭数だけでは帯ごとのズレの標準誤差が 3〜5pt と大きいため、採否はこちらで判断する。
    """
    races = df["race_id"].unique()
    rows = []
    for seed in range(repeats):
        half = set(np.random.default_rng(seed).choice(races, len(races) // 2, replace=False))
        in_half = df["race_id"].isin(half)
        for fit_mask in (in_half, ~in_half):
            ev = apply_all(df[~fit_mask], fit_all(df[fit_mask]))
            for name, col in variants.items():
                e = evaluate(ev, col)
                row = {"variant": name, "brier": e["brier"], "ece": e["ece"], "log_loss": e["log_loss"],
                       "pop_abs_gap": e["pop_abs_gap"], "size_top1_abs_gap": e["size_top1_abs_gap"],
                       "high_prob_gap": e["high_prob_gap"]}
                row.update({f"pop:{r['band']}": r["gap"] for r in e["pop"]})
                row.update({f"top1:{r['band']}": r["gap"] for r in e["size_top1"]})
                rows.append(row)
    return pd.DataFrame(rows).groupby("variant", sort=False).agg(["mean", "std"])


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--project-id", required=True)
    p.add_argument("--model-path", required=True)
    p.add_argument("--fit-from", required=True)
    p.add_argument("--fit-to", required=True)
    p.add_argument("--eval-from", required=True)
    p.add_argument("--eval-to", required=True)
    p.add_argument("--cache", help="BQ取得結果のparquetキャッシュ（あれば再利用）")
    p.add_argument("--output", required=True)
    p.add_argument("--cv-repeats", type=int, default=0,
                   help="1以上なら全期間（fit-from〜eval-to）でレース分割の検証も行う")
    a = p.parse_args()

    ranker = LGBMRankerMulti()
    ranker.load(a.model_path)
    feats = ranker.model.feature_name()

    if a.cache and Path(a.cache).exists():
        import db_dtypes  # noqa: F401  BQ の dbdate 型を parquet から読むため
        df = pd.read_parquet(a.cache)
    else:
        df = load_data(a.project_id, feats, a.fit_from, a.eval_to)
        if a.cache:
            df.to_parquet(a.cache)
    df["pred_score"] = ranker.predict(df[feats])
    # 取消・除外（着順0）は出走していないので外す（train.py の校正フィットと同じ）
    df = df[df["finish_position"].fillna(0) > 0].copy()
    df["is_place"] = (df["finish_position"] <= 3).astype(int)
    df = add_base_columns(df[["race_id", "race_date", "pred_score", "base_odds", "is_place"]].copy())

    dates = pd.to_datetime(df["race_date"])
    fit = df[(dates >= a.fit_from) & (dates <= a.fit_to)]
    ev = df[(dates >= a.eval_from) & (dates <= a.eval_to)]
    logger.info("fit: %d頭/%dレース  eval: %d頭/%dレース", len(fit), fit.race_id.nunique(), len(ev), ev.race_id.nunique())

    models = fit_all(fit)
    ev = apply_all(ev, models)
    variants = {"raw(T=1)": "p_raw", "base": "p_base", "logit": "p_logit", "size": "p_size", "rank_lr": "p_rank_lr",
                "market": "p_market", "size_mkt": "p_size_mkt", "market_only": "p_mkt"}
    result = {"fit": [a.fit_from, a.fit_to], "eval": [a.eval_from, a.eval_to],
              "eval_horses": int(len(ev)), "eval_races": int(ev.race_id.nunique()),
              "small_field_races_le7": int(ev[ev["n"] <= 7].race_id.nunique()),
              "variants": {k: evaluate(ev, c) for k, c in variants.items()}}
    for k in ["market", "size_mkt"]:
        result[f"{k}_coef"] = [float(x) for x in models[k].coef_[0]] + [float(models[k].intercept_[0])]

    print(f"\n評価: {len(ev)}頭 / {ev.race_id.nunique()}レース（7頭以下 {result['small_field_races_le7']}レース）")
    print(f"{'案':<12}{'Brier':>9}{'ECE':>8}{'人気|ズレ|':>11}{'頭数本命|ズレ|':>14}{'≥50%ズレ':>10}")
    for k, v in result["variants"].items():
        print(f"{k:<12}{v['brier']:>9.5f}{v['ece']:>8.4f}{v['pop_abs_gap'] * 100:>10.2f}pt"
              f"{v['size_top1_abs_gap'] * 100:>12.2f}pt{v['high_prob_gap'] * 100:>9.2f}pt")
    for k in ["base", "logit", "size", "market"]:
        v = result["variants"][k]
        print(f"\n[{k}] 想定人気別: " + " / ".join(f"{r['band']} {r['gap'] * 100:+.1f}" for r in v["pop"]))
        print(f"[{k}] 頭数別本命: " + " / ".join(f"{r['band']}(n={r['n']}) {r['gap'] * 100:+.1f}" for r in v["size_top1"]))
    if a.cv_repeats > 0:
        cv = cross_validate(df[(dates >= a.fit_from) & (dates <= a.eval_to)], variants, a.cv_repeats)
        with pd.option_context("display.width", 250, "display.max_columns", 50):
            print(f"\nレース分割の検証（{2 * a.cv_repeats}回）: 平均")
            print(cv.xs("mean", axis=1, level=1).T.round(4).to_string())
            print("標準偏差")
            print(cv.xs("std", axis=1, level=1).T.round(4).to_string())
        result["cv"] = {v: {f"{m}|{s}": float(x) for (m, s), x in row.items()} for v, row in cv.iterrows()}
    Path(a.output).write_text(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
