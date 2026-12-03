"""目的変数（ラベルの重み）と問題設定の A/B（Issue #492）。

usage:
  .venv/bin/python scripts/label_objective_ab.py fetch <出力フォルダ> [<project_id>]
      raw.race_results のレース後 IDM と、A/B 3期間の単複オッズ・組み合わせオッズ・払戻を BQ から取得する
  .venv/bin/python scripts/label_objective_ab.py dist <training_data.parquet> <出力フォルダ>
      着順・各案のラベルの分布、NDCG のゲインの着順別の割合、目的変数どうしの相関
  MODEL_META=<meta.json> VALID_END=YYYY-MM-DD SEEDS=1,2,3,4,5,6 \\
  .venv/bin/python scripts/label_objective_ab.py ab <training_data.parquet> <出力フォルダ> <案> [<案> ...]
      案ごとに学習し、検証期間の NDCG@5・AUC・Recall@5 と予測（スコア）を保存する
  .venv/bin/python scripts/label_objective_ab.py backtest <出力フォルダ> [<VALID_END> ...]
      予測を検証期間の前半・後半で交差させて校正（前半で当てはめ→後半に適用、その逆）し、
      固定パラメータの戦略（本番と同じ select_bets_for_race）で回収率を出す
  .venv/bin/python scripts/label_objective_ab.py summary <出力フォルダ>
      精度（ab_summary.csv）と回収率（backtest_summary.csv）の集計

案（ARMS）: モデル設定（目的関数とラベル）以外は同じ。20260927 本番モデルのパラメータ固定・チューニングなし。
早期終了の基準もすべての案で本番と同じ（検証期間の JRA 賞金ウェイトの NDCG@5）にそろえる。
"""
from __future__ import annotations

import datetime
import gc
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path

import db_dtypes  # noqa: F401
import lightgbm as lgb
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.models.lgbm_ranker_multi import JRA_PRIZE_WEIGHTS, LGBMRankerMultiConfig  # noqa: E402
from src.models.train import (  # noqa: E402
    build_feature_matrix, evaluate_predictions, load_config, split_train_valid_predict,
)

PROJECT_ID = "keiba-prediction-1768734113"
VALID_ENDS = ["2025-11-29", "2026-05-29", "2026-11-29"]
# 3着内を同じ重みにした版（4着以下は JRA と同じ）
TOP3_FLAT_WEIGHTS = {**JRA_PRIZE_WEIGHTS, 1: 120, 2: 120, 3: 120}
TIME_SCALE = 0.5  # 着差ラベルの減衰（秒）。最速から 0.5 秒遅れで 120→44
PRED_COLS = ["race_id", "race_date", "horse_id", "horse_number", "finish_position"]


# ---------------------------------------------------------------------------
# 目的変数
# ---------------------------------------------------------------------------

def finish_positions(df: pd.DataFrame) -> np.ndarray:
    """着順（欠損は 0 = 出走していない）"""
    return df["finish_position"].fillna(0).values.astype(int)


def weight_label(pos: np.ndarray, weights: dict[int, int]) -> np.ndarray:
    """着順 → 整数ラベル（重みの表にない着順・0 は 0）"""
    return np.array([weights.get(int(p), 0) for p in pos], dtype=int)


def time_behind(df: pd.DataFrame) -> np.ndarray:
    """レース内の最速の走破タイムからの遅れ（秒）。出走していない馬・タイム欠損は NaN"""
    ft = pd.to_numeric(df["finish_time"], errors="coerce").where(finish_positions(df) >= 1)
    return (ft - ft.groupby(df["race_id"].values).transform("min")).values


def time_label(df: pd.DataFrame, scale: float = TIME_SCALE) -> np.ndarray:
    """着差ラベル: round(120 * exp(-遅れ / scale))。遅れが分からない馬は 0。

    raw.race_results の winner_time_diff は 1着馬では「2着との差」になるため使わず、走破タイムから作る。
    """
    lab = np.rint(120 * np.exp(-time_behind(df) / scale))
    return np.nan_to_num(lab, nan=0.0).astype(int)


def percentile_target(df: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    """着順パーセンタイル（1着=1・最下位=0）と重み（出走していない馬は 0）"""
    pos = finish_positions(df)
    ran = pos >= 1
    n_ran = pd.Series(ran.astype(int)).groupby(df["race_id"].values).transform("sum").values
    y = np.where(ran & (n_ran > 1), 1 - (pos - 1) / np.maximum(n_ran - 1, 1), 0.0)
    return y.astype(float), ran.astype(float)


def idm_target(df: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    """レース後 IDM のレース内平均からの差と重み（IDM 欠損・出走していない馬は 0）"""
    idm = pd.to_numeric(df["result_idm"], errors="coerce").where(finish_positions(df) >= 1)
    dev = idm - idm.groupby(df["race_id"].values).transform("mean")
    ok = dev.notna().values
    return np.nan_to_num(dev.values, nan=0.0), ok.astype(float)


@dataclass(frozen=True)
class Arm:
    kind: str  # rank / binary / regression / two_stage
    label: str  # jra / top3_flat / top3 / time / pct / idm
    note: str


ARMS: dict[str, Arm] = {
    "base": Arm("rank", "jra", "現行: LambdaRank・JRA 賞金ウェイト（1着120・2着90・3着70・4着15…）"),
    "top3_flat": Arm("rank", "top3_flat", "LambdaRank・3着内を同じ重み（1〜3着120・4着以下は現行と同じ）"),
    "top3": Arm("rank", "top3", "LambdaRank・二値（3着内=1）"),
    "time": Arm("rank", "time", "LambdaRank・着差（最速からの遅れ）で round(120·exp(-遅れ/0.5秒))"),
    "binary": Arm("binary", "top3", "二値分類（3着内）＋校正"),
    "two_stage": Arm("two_stage", "top3", "2段階: 1着の分類 → 1着以外での3着内の分類。p1 + (1−p1)·p2"),
    "reg_pct": Arm("regression", "pct", "回帰: 着順パーセンタイル（1着=1・最下位=0）"),
    "reg_idm": Arm("regression", "idm", "回帰: レース後 IDM のレース内平均からの差"),
}


def make_target(df: pd.DataFrame, label: str) -> tuple[np.ndarray, np.ndarray | None]:
    """案のラベル（と重み）。重み None は全行 1"""
    pos = finish_positions(df)
    if label == "jra":
        return weight_label(pos, JRA_PRIZE_WEIGHTS), None
    if label == "top3_flat":
        return weight_label(pos, TOP3_FLAT_WEIGHTS), None
    if label == "top3":
        return ((pos >= 1) & (pos <= 3)).astype(int), None
    if label == "time":
        return time_label(df), None
    if label == "pct":
        return percentile_target(df)
    if label == "idm":
        return idm_target(df)
    raise ValueError(f"未知のラベル: {label}")


def combine_two_stage(p_win: np.ndarray, p_place_given_lose: np.ndarray) -> np.ndarray:
    """P(3着内) = P(1着) + (1 − P(1着))·P(3着内 | 1着でない)"""
    return p_win + (1 - p_win) * p_place_given_lose


# ---------------------------------------------------------------------------
# 学習
# ---------------------------------------------------------------------------

class NdcgAt:
    """検証データの NDCG@k（LightGBM の ndcg と同じ定義: ゲイン = label_gain[ラベル]・割引 1/log2(順位+1)・
    同点は元の並び順・正解のないレースは 1）。二値・回帰の目的関数では LightGBM が学習データ側の ndcg を
    初期化できない（query 情報・整数ラベルが要る）ため、feval で同じ値を計算して早期終了の基準をそろえる。
    行はレースごとに連続している前提（groups の順）。"""

    def __init__(self, gains: np.ndarray, groups: list[int], k: int = 5):
        self.k = k
        self.race = np.repeat(np.arange(len(groups)), groups)
        starts = np.concatenate([[0], np.cumsum(groups)[:-1]])
        rank = np.arange(len(self.race)) - starts[self.race]
        self.disc = np.where(rank < k, 1.0 / np.log2(rank + 2.0), 0.0)
        self.gain = np.asarray(gains, dtype=float)
        self.n_race = len(groups)
        self.idcg = self._dcg(self.gain)

    def _dcg(self, score: np.ndarray) -> np.ndarray:
        order = np.lexsort((-score, self.race))  # レース内で score 降順（安定）
        return np.bincount(self.race, weights=self.gain[order] * self.disc, minlength=self.n_race)

    def value(self, score: np.ndarray) -> float:
        dcg = self._dcg(np.asarray(score, dtype=float))
        return float(np.mean(np.where(self.idcg > 0, dcg / np.where(self.idcg > 0, self.idcg, 1.0), 1.0)))

    def __call__(self, preds: np.ndarray, _data) -> tuple[str, float, bool]:
        return f"ndcg@{self.k}", self.value(preds), True


def arm_params(base: dict, kind: str) -> dict:
    """案の LightGBM パラメータ。目的関数だけ変え、評価（早期終了）は本番と同じ ndcg@5（JRA ゲイン）。
    ランキング以外は LightGBM の ndcg を使えないので metric を外し、NdcgAt を feval で渡す"""
    p = {**base, "metric": "ndcg", "ndcg_eval_at": [5],
         "label_gain": LGBMRankerMultiConfig().params["label_gain"]}
    if kind in ("binary", "two_stage"):
        p.update(objective="binary", metric="None")
    elif kind == "regression":
        p.update(objective="regression", metric="None")
    return p


def fit_booster(params: dict, X_tr, y_tr, w_tr, g_tr, X_va, y_va_jra, g_va, cats, rounds: int, es: int,
                rank: bool) -> lgb.Booster:
    train = lgb.Dataset(X_tr, label=y_tr, weight=w_tr, group=g_tr if rank else None,
                        categorical_feature=cats or "auto", free_raw_data=False)
    valid = lgb.Dataset(X_va, label=y_va_jra, group=g_va, categorical_feature=cats or "auto",
                        reference=train, free_raw_data=False)
    feval = None if params.get("metric") == "ndcg" else NdcgAt(y_va_jra, g_va, 5)
    return lgb.train(params, train, num_boost_round=rounds, valid_sets=[valid], valid_names=["valid"],
                     feval=feval, callbacks=[lgb.early_stopping(es, verbose=False)])


def train_arm(arm: Arm, params: dict, data: dict, seed: int, rounds: int, es: int) -> tuple[np.ndarray, np.ndarray, int]:
    """(検証期間のスコア, 直接の確率（分類の案だけ。ほかは NaN）, best_iteration)"""
    p = {**arm_params(params, arm.kind), "seed": seed, "bagging_seed": seed, "feature_fraction_seed": seed}
    tr, va = data["train"], data["valid"]
    X_tr, X_va, cats = data["X_tr"], data["X_va"], data["cats"]
    y_va = weight_label(finish_positions(va), JRA_PRIZE_WEIGHTS)
    common = dict(X_va=X_va, y_va_jra=y_va, g_va=data["g_va"], cats=cats, rounds=rounds, es=es)
    if arm.kind == "two_stage":
        pos = finish_positions(tr)
        b1 = fit_booster(p, X_tr, (pos == 1).astype(int), None, None, rank=False, **common)
        lose = pos != 1
        b2 = fit_booster(p, X_tr[lose], ((pos[lose] >= 2) & (pos[lose] <= 3)).astype(int), None, None,
                         rank=False, **common)
        prob = combine_two_stage(b1.predict(X_va, num_iteration=b1.best_iteration),
                                 b2.predict(X_va, num_iteration=b2.best_iteration))
        return prob, prob, b1.best_iteration + b2.best_iteration
    y, w = make_target(tr, arm.label)
    rank = arm.kind == "rank"
    b = fit_booster(p, X_tr, y, w, data["g_tr"] if rank else None, rank=rank, **common)
    score = b.predict(X_va, num_iteration=b.best_iteration)
    direct = score if arm.kind == "binary" else np.full(len(score), np.nan)
    return score, direct, b.best_iteration


def load_training(path: str, targets: Path | None) -> pd.DataFrame:
    df = pd.read_parquet(path)
    if targets is not None and targets.exists():
        t = pd.read_parquet(targets)[["race_id", "horse_id", "result_idm"]].drop_duplicates(["race_id", "horse_id"])
        df = df.merge(t, on=["race_id", "horse_id"], how="left")
    return df


def run_ab(path: str, out: Path, arm_names: list[str]) -> None:
    out.mkdir(parents=True, exist_ok=True)
    unknown = [a for a in arm_names if a not in ARMS]
    if unknown:
        raise SystemExit(f"未知の案: {unknown}（{list(ARMS)}）")
    cfg = load_config()
    tr_cfg, dc = cfg["model"]["training"], cfg["data"]
    params = {**LGBMRankerMultiConfig().params, **json.load(open(os.environ["MODEL_META"]))["params"]}
    seeds = [int(s) for s in os.environ.get("SEEDS", "1,2,3").split(",")]
    valid_end = os.environ.get("VALID_END", "2026-11-29")

    df = load_training(path, out / "targets.parquet")
    train_df, valid_df, _ = split_train_valid_predict(
        df, datetime.date.fromisoformat(valid_end), tr_cfg["validation_months"])
    del df
    gc.collect()
    cats_all = dc.get("categorical_columns", [])
    excl = dc["exclude_columns"] + ["result_idm"]
    X_tr = build_feature_matrix(train_df, excl, cats_all)
    X_va = build_feature_matrix(valid_df, excl, cats_all)
    cats = [c for c in cats_all if c in X_tr.columns]
    keep = ["race_id", "horse_id", "race_date", "horse_number", "finish_position", "finish_time", "result_idm"]
    tr_meta = train_df[[c for c in keep if c in train_df.columns]].reset_index(drop=True)
    va_meta = valid_df[[c for c in keep if c in valid_df.columns]].reset_index(drop=True)
    data = {
        "train": tr_meta, "valid": va_meta, "X_tr": X_tr.reset_index(drop=True), "X_va": X_va.reset_index(drop=True),
        "cats": cats,
        "g_tr": tr_meta.groupby("race_id", sort=False).size().tolist(),
        "g_va": va_meta.groupby("race_id", sort=False).size().tolist(),
    }
    print("train", tr_meta.race_date.min(), tr_meta.race_date.max(), len(data["g_tr"]),
          "valid", va_meta.race_date.min(), va_meta.race_date.max(), len(data["g_va"]), flush=True)
    del train_df, valid_df, X_tr, X_va
    gc.collect()

    fp = finish_positions(va_meta)
    metrics_path = out / f"ab_{valid_end}.csv"
    rows = pd.read_csv(metrics_path).to_dict("records") if metrics_path.exists() else []
    for name in arm_names:
        arm = ARMS[name]
        rows = [r for r in rows if r["arm"] != name]
        preds = []
        for seed in seeds:
            score, direct, best = train_arm(arm, params, data, seed, tr_cfg["num_boost_round"],
                                            tr_cfg["early_stopping_rounds"])
            m = evaluate_predictions(fp, score, data["g_va"])
            row = {"arm": name, "seed": seed, "best_iter": best, **{k: round(v, 5) for k, v in m.items()}}
            print(row, flush=True)
            rows.append(row)
            preds.append(va_meta[PRED_COLS].assign(seed=seed, score=score, prob_direct=direct))
        pdir = out / "preds" / valid_end
        pdir.mkdir(parents=True, exist_ok=True)
        pd.concat(preds).to_parquet(pdir / f"{name}.parquet", index=False)
        pd.DataFrame(rows).to_csv(metrics_path, index=False)
    res = pd.DataFrame(rows)
    print(res.groupby("arm", sort=False)[["ndcg@5", "recall@5", "ndcg@3", "auc", "best_iter"]].mean().round(5).to_string())


# ---------------------------------------------------------------------------
# 分布
# ---------------------------------------------------------------------------

def gain_share(pos: np.ndarray, weights: dict[int, int]) -> pd.Series:
    """ラベルのゲインの合計に占める着順ごとの割合（1着 / 2着 / 3着 / 4着以下）"""
    g = weight_label(pos, weights).astype(float)
    bucket = np.where(pos <= 3, pos.astype(str), "4+")
    s = pd.Series(g).groupby(bucket).sum()
    return (s / s.sum()).reindex(["1", "2", "3", "4+"]).fillna(0.0)


def run_dist(path: str, out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    df = load_training(path, out / "targets.parquet")
    pos = finish_positions(df)
    ran = pos >= 1
    pd.Series(pos).value_counts().sort_index().rename("n").to_csv(out / "dist_finish_position.csv")
    shares = pd.DataFrame({
        "jra": gain_share(pos[ran], JRA_PRIZE_WEIGHTS),
        "top3_flat": gain_share(pos[ran], TOP3_FLAT_WEIGHTS),
        "top3": gain_share(pos[ran], {1: 1, 2: 1, 3: 1}),
    })
    tl = time_label(df)
    shares["time"] = pd.Series(tl[ran]).groupby(np.where(pos[ran] <= 3, pos[ran].astype(str), "4+")).sum()
    shares["time"] /= shares["time"].sum()
    shares.round(4).to_csv(out / "dist_gain_share.csv")
    # 着順ごとの各ラベルの平均（着差ラベル・パーセンタイル・IDM の差）
    pct, _ = percentile_target(df)
    idm, idm_ok = idm_target(df)
    by = pd.DataFrame({"pos": pos, "time_label": tl, "time_behind": time_behind(df), "pct": pct,
                       "idm_dev": np.where(idm_ok > 0, idm, np.nan)})[ran]
    by["pos"] = by["pos"].clip(upper=12)
    by.groupby("pos").mean().round(3).to_csv(out / "dist_by_position.csv")
    # 目的変数どうしのレース内順位相関（Spearman・ランダムに 3,000 レース）
    tmp = pd.DataFrame({"race_id": df["race_id"].values, "jra": weight_label(pos, JRA_PRIZE_WEIGHTS),
                        "neg_pos": -pos, "time": tl, "pct": pct, "idm": np.where(idm_ok > 0, idm, np.nan)})[ran]
    rids = pd.Series(tmp["race_id"].unique()).sample(3000, random_state=0)
    sub = tmp[tmp["race_id"].isin(rids)]
    cors = [g.drop(columns="race_id").corr(method="spearman") for _, g in sub.groupby("race_id") if len(g) >= 5]
    pd.concat(cors).groupby(level=0).mean().round(3).to_csv(out / "dist_target_corr.csv")
    print(shares.round(3).to_string())
    print(by.groupby("pos").mean().round(3).to_string())


# ---------------------------------------------------------------------------
# 取得
# ---------------------------------------------------------------------------

def run_fetch(out: Path, project: str) -> None:
    from google.cloud import bigquery

    sys.path.insert(0, str(ROOT / "scripts"))
    from run_backtest import _fetch_all_payouts, fetch_combo_odds, fetch_place_odds

    out.mkdir(parents=True, exist_ok=True)
    client = bigquery.Client(project=project)
    q = f"""select race_id, horse_id, any_value(idm) as result_idm
            from `{project}.raw.race_results` where finish_position >= 1 group by race_id, horse_id"""
    t = client.query(q).to_dataframe()
    t.to_parquet(out / "targets.parquet", index=False)
    print("targets", len(t), "idm notna", int(t.result_idm.notna().sum()), flush=True)
    for ve in VALID_ENDS:
        end = datetime.date.fromisoformat(ve)
        start = end - datetime.timedelta(days=200)
        rq = f"""select distinct race_id from `{project}.raw.race_results`
                 where race_date between '{start}' and '{end}'"""
        race_ids = client.query(rq).to_dataframe()["race_id"].tolist()
        d = out / "market" / ve
        d.mkdir(parents=True, exist_ok=True)
        fetch_place_odds(project, race_ids).to_parquet(d / "place_odds.parquet", index=False)
        fetch_combo_odds(project, race_ids).to_parquet(d / "combo_odds.parquet", index=False)
        _fetch_all_payouts(project, start, end).to_parquet(d / "payouts.parquet", index=False)
        print(ve, "races", len(race_ids), flush=True)


# ---------------------------------------------------------------------------
# バックテスト
# ---------------------------------------------------------------------------

def crossfit_halves(race_dates: pd.Series) -> np.ndarray:
    """検証期間を開催日の中央で前半(0)・後半(1)に分ける"""
    days = np.sort(race_dates.unique())
    cut = days[len(days) // 2]
    return (race_dates.values >= cut).astype(int)


def calibrate_crossfit(pred: pd.DataFrame, score_col: str = "score", direct: bool = False) -> np.ndarray:
    """前半で当てはめた校正器を後半に、後半で当てはめた校正器を前半に適用した win_place_prob。

    direct=False: 本番と同じ（レース内 z-score ソフトマックス → アイソトニック → ロジットシフト再正規化）
    direct=True: スコアを確率そのものとして（分類の案）アイソトニック → ロジットシフト再正規化
    """
    from sklearn.isotonic import IsotonicRegression

    from src.models.calibration import (
        _logit_shift_renormalize, apply_isotonic_calibration, fit_calibration_isotonic,
    )

    pos = finish_positions(pred)
    work = pred[["race_id", "race_date"]].copy()
    work["pred_score"] = pred[score_col].values
    work["is_place"] = np.where(pos >= 1, ((pos >= 1) & (pos <= 3)).astype(float), np.nan)
    half = crossfit_halves(pred["race_date"])
    out = np.full(len(pred), np.nan)
    for h in (0, 1):
        fit, app = work[half != h], work[half == h]
        if direct:
            ok = fit["is_place"].notna()
            iso = IsotonicRegression(out_of_bounds="clip", y_min=1e-4, y_max=1 - 1e-4)
            iso.fit(fit.loc[ok, "pred_score"], fit.loc[ok, "is_place"])
            cal = pd.Series(iso.predict(app["pred_score"]), index=app.index)
            res = cal.groupby(app["race_id"].values).transform(
                lambda s: pd.Series(_logit_shift_renormalize(s.values, float(min(3, len(s)))), index=s.index))
            out[half == h] = res.values
        else:
            cal = fit_calibration_isotonic(fit)
            out[half == h] = apply_isotonic_calibration(app, cal)["win_place_prob"].values
    return out


def prob_scores(prob: np.ndarray, pos: np.ndarray) -> dict:
    """出走した馬での Brier・LogLoss（3着内）"""
    ran = pos >= 1
    y = ((pos >= 1) & (pos <= 3))[ran].astype(float)
    p = np.clip(prob[ran], 1e-6, 1 - 1e-6)
    return {"brier": float(np.mean((p - y) ** 2)),
            "logloss": float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p)))}


def strategy_grid(cfg: dict) -> list[dict]:
    """本番の戦略パラメータと、閾値を振った固定グリッド（再最適化どうしの比較はぶれが大きいため・#471）"""
    prod = {"name": "prod", "expected_return_threshold": cfg["expected_return_threshold"],
            "min_prob_threshold": cfg["min_prob_threshold"], "top_n": cfg["top_n"]}
    grid = [{"name": f"er{er}_mp{mp}", "expected_return_threshold": er, "min_prob_threshold": mp, "top_n": cfg["top_n"]}
            for er in (1.2, 1.5, 1.9) for mp in (0.1, 0.2, 0.3)]
    return [prod, *grid]


def simulate(pred: pd.DataFrame, market: dict, cfg: dict, grid: list[dict]) -> list[dict]:
    from src.backtest.metrics import compute_metrics
    from src.backtest.strategy_optimizer import StrategyOptimizer

    opt = StrategyOptimizer(
        predictions_df=pred, payouts_df=market["payouts"], combo_odds_df=market["combo"],
        budget_per_race=cfg["budget_per_race"], enabled_bet_types=cfg.get("enabled_bet_types"),
        use_harville=cfg.get("use_harville", False))
    rows = []
    for g in grid:
        hist, _ = opt._run_simulation(
            expected_return_threshold=g["expected_return_threshold"], min_prob_threshold=g["min_prob_threshold"],
            prob_weight_r=1.0, top_n=g["top_n"], max_wide_odds=cfg.get("max_wide_odds"), gamma=cfg.get("gamma", 1.0),
            min_bet_amount=cfg.get("min_bet_amount", 100))
        if len(hist) == 0:
            rows.append({"strategy": g["name"], "recovery_rate": np.nan, "total_bets": 0, "bet_amount": 0, "payout": 0})
            continue
        m = compute_metrics(hist, 100_000.0)
        rows.append({"strategy": g["name"], "recovery_rate": m["recovery_rate"], "total_bets": m["total_bets"],
                     "bet_amount": float(hist["bet_amount"].sum()), "payout": float(hist["return_amount"].sum())})
    return rows


def load_market(d: Path, bet_types: list[str] | None = None) -> dict:
    """単複オッズ・組み合わせオッズ・払戻。組み合わせオッズは使う券種だけに絞り、race_id を category にする
    （StrategyOptimizer がレースごとに race_id で絞り込むため。結果は変わらない）"""
    odds = pd.read_parquet(d / "place_odds.parquet")
    combo = pd.read_parquet(d / "combo_odds.parquet")
    if bet_types is not None:
        combo = combo[combo["bet_type"].isin(bet_types)].reset_index(drop=True)
    combo["race_id"] = combo["race_id"].astype(str).astype("category")
    return {"odds": odds, "combo": combo, "payouts": pd.read_parquet(d / "payouts.parquet")}


_MARKET: dict[str, dict] = {}


def backtest_task(out: str, ve: str, arm: str, seed: int, cal_name: str) -> list[dict]:
    """1つの（期間・案・シード・校正）を校正してから戦略グリッドで回す（プロセスごとに市場データを持つ）"""
    import yaml

    cfg = yaml.safe_load(open(ROOT / "config" / "strategy_config.yaml"))
    if ve not in _MARKET:
        _MARKET[ve] = load_market(Path(out) / "market" / ve, cfg.get("enabled_bet_types"))
    market = _MARKET[ve]
    p = pd.read_parquet(Path(out) / "preds" / ve / f"{arm}.parquet")
    p = p[p["seed"] == seed].reset_index(drop=True)
    direct = cal_name == "direct"
    p["win_place_prob"] = calibrate_crossfit(p, "prob_direct" if direct else "score", direct=direct)
    sc = prob_scores(p["win_place_prob"].values, finish_positions(p))
    ocols = ["race_id", "horse_number", "place_odds"] + (["win_odds"] if "win_odds" in market["odds"] else [])
    p = p.merge(market["odds"][ocols], on=["race_id", "horse_number"], how="left")
    return [{"valid_end": ve, "arm": arm, "seed": seed, "calib": cal_name, **sc, **r}
            for r in simulate(p, market, cfg, strategy_grid(cfg))]


def run_backtest(out: Path, valid_ends: list[str], workers: int = 8) -> None:
    from concurrent.futures import ProcessPoolExecutor, as_completed

    res_path = out / "backtest.csv"
    rows = pd.read_csv(res_path).to_dict("records") if res_path.exists() else []
    done = {(str(r["valid_end"]), r["arm"], int(r["seed"]), r["calib"]) for r in rows}
    tasks = []
    for ve in valid_ends:
        for f in sorted((out / "preds" / ve).glob("*.parquet")):
            p = pd.read_parquet(f, columns=["seed", "prob_direct"])
            for seed, g in p.groupby("seed"):
                cals = ["prod"] + (["direct"] if g["prob_direct"].notna().all() else [])
                tasks += [(ve, f.stem, int(seed), c) for c in cals if (ve, f.stem, int(seed), c) not in done]
    print("tasks", len(tasks), flush=True)
    with ProcessPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(backtest_task, str(out), *t): t for t in tasks}
        for fut in as_completed(futs):
            res = fut.result()
            rows += res
            print(*futs[fut], round(res[0]["brier"], 5), [round(r["recovery_rate"], 1) for r in res], flush=True)
            pd.DataFrame(rows).to_csv(res_path, index=False)


def summarize_backtest(bt: pd.DataFrame) -> pd.DataFrame:
    """（期間・案・校正）ごとの集計。回収率は払戻合計 / 賭け金合計（シードをまとめる）。
    rr_prod: 本番の戦略パラメータ、rr_grid: 固定グリッド9点をまとめた値、
    d_grid_vs_base: 同じシード・同じ戦略の base との回収率の差の平均（対応比較・#471 の方式）"""
    bt = bt.copy()
    bt["valid_end"] = bt["valid_end"].astype(str)
    base = bt[(bt["arm"] == "base") & (bt["calib"] == "prod")].set_index(["valid_end", "seed", "strategy"])
    bt["d_vs_base"] = bt["recovery_rate"].values - base["recovery_rate"].reindex(
        pd.MultiIndex.from_frame(bt[["valid_end", "seed", "strategy"]])).values
    rows = []
    for (ve, arm, cal), g in bt.groupby(["valid_end", "arm", "calib"], sort=False):
        prod, grid = g[g["strategy"] == "prod"], g[g["strategy"] != "prod"]
        rows.append({
            "valid_end": ve, "arm": arm, "calib": cal, "brier": g["brier"].mean(), "logloss": g["logloss"].mean(),
            "rr_prod": 100 * prod["payout"].sum() / max(prod["bet_amount"].sum(), 1),
            "bets_prod": prod["total_bets"].mean(),
            "rr_grid": 100 * grid["payout"].sum() / max(grid["bet_amount"].sum(), 1),
            "bets_grid": grid["total_bets"].mean(),
            "d_prod_vs_base": prod["d_vs_base"].mean(), "d_grid_vs_base": grid["d_vs_base"].mean(),
            "d_grid_se": grid.groupby("seed")["d_vs_base"].mean().std(ddof=1) / np.sqrt(grid["seed"].nunique()),
        })
    return pd.DataFrame(rows)


def run_summary(out: Path) -> None:
    ab = pd.concat([pd.read_csv(f).assign(valid_end=f.stem.removeprefix("ab_")) for f in sorted(out.glob("ab_*.csv"))])
    cols = ["ndcg@5", "recall@5", "ndcg@3", "auc", "best_iter"]
    m = ab.groupby(["valid_end", "arm"], sort=False)[cols].mean()
    base = m.xs("base", level="arm")
    d = m[cols[:4]] - base[cols[:4]].reindex(m.index.get_level_values(0)).values
    acc = m.join(d.add_prefix("d_")).reset_index()
    acc["ndcg@5_sd"] = ab.groupby(["valid_end", "arm"], sort=False)["ndcg@5"].std().values
    acc.round(5).to_csv(out / "ab_summary.csv", index=False)
    print(acc.groupby("arm", sort=False)[[f"d_{c}" for c in cols[:4]]].mean().round(4).to_string())
    if (out / "backtest.csv").exists():
        bs = summarize_backtest(pd.read_csv(out / "backtest.csv"))
        bs.round(4).to_csv(out / "backtest_summary.csv", index=False)
        print(bs.round(3).to_string())
        print(bs.groupby(["arm", "calib"], sort=False)[
            ["brier", "rr_prod", "rr_grid", "d_prod_vs_base", "d_grid_vs_base"]].mean().round(3).to_string())


def main() -> None:
    cmd = sys.argv[1]
    if cmd == "fetch":
        run_fetch(Path(sys.argv[2]), sys.argv[3] if len(sys.argv) > 3 else PROJECT_ID)
    elif cmd == "dist":
        run_dist(sys.argv[2], Path(sys.argv[3]))
    elif cmd == "ab":
        run_ab(sys.argv[2], Path(sys.argv[3]), sys.argv[4:])
    elif cmd == "backtest":
        run_backtest(Path(sys.argv[2]), sys.argv[3:] or VALID_ENDS, int(os.environ.get("WORKERS", "8")))
    elif cmd == "summary":
        run_summary(Path(sys.argv[2]))
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
