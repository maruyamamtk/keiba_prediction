"""モデル間の予測の多様性とアンサンブルの A/B（Issue #493）。

usage:
  MODEL_META=<meta.json> VALID_END=YYYY-MM-DD SEEDS=1,2,3,4,5,6 \\
  .venv/bin/python scripts/model_diversity.py train <training_data.parquet> <出力フォルダ> <モデル> [<モデル> ...]
      モデルごとに学習し、検証期間の NDCG@5・AUC・Recall@5 と予測（スコア）を保存する
  .venv/bin/python scripts/model_diversity.py corr <出力フォルダ>
      モデルどうし（とlgbm のシードどうし）のレース内順位相関と、モデルごとの精度の表
  .venv/bin/python scripts/model_diversity.py blend <出力フォルダ>
      ブレンド（重み付き平均）・スタッキングの A/B。重みとスタッキングは検証期間の前半・後半で交差させて決める。
      回収率用に bt/preds/<VALID_END>/<案>.parquet も書き出す（label_objective_ab.py backtest <出力>/bt で回す）
  MODEL_META=<meta.json> VALID_END=YYYY-MM-DD \\
  .venv/bin/python scripts/model_diversity.py cost <training_data.parquet> <出力フォルダ> <モデル>
      1モデルの学習・推論の時間、ピークメモリ、モデルの大きさ（モデルごとに別プロセスで実行する）

モデル（MODELS）: lgbm（現行の LambdaRank・20260927 パラメータ固定）/ catboost（QueryRMSE）/
linear（ロジスティック回帰）/ mlp（多層パーセプトロン）。特徴量はすべて同じ training_data の列。
"""
from __future__ import annotations

import datetime
import gc
import json
import os
import pickle
import resource
import sys
import time
from itertools import product
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import label_objective_ab as lo  # noqa: E402
from src.models.lgbm_ranker_multi import JRA_PRIZE_WEIGHTS, LGBMRankerMultiConfig  # noqa: E402
from src.models.train import (  # noqa: E402
    build_feature_matrix, evaluate_predictions, load_config, split_train_valid_predict,
)

MODELS = ["lgbm", "catboost", "linear", "mlp"]
PRED_COLS = lo.PRED_COLS
Z_CLIP = 4.0
LINEAR_C = 0.005  # 2025-11-29 の期間で {0.005, 0.05, 0.5} から選んだ（NDCG@5 0.6588 / 0.6585 / 0.6587・差はほぼない）
# QueryRMSE は YetiRank と同じくらいの精度で 1.6 倍速い（2026-11-29・800 ラウンドで NDCG@5 0.6500 / 0.6494）。
# NDCG が段階的に伸びて途中で平らになるため、patience 50 では 75 ラウンドで止まった → 200
CATBOOST_PARAMS = {"loss_function": "QueryRMSE", "eval_metric": "NDCG:top=5;type=Base", "depth": 6,
                   "learning_rate": 0.15, "iterations": 2000, "od_type": "Iter", "od_wait": 200,
                   "border_count": 64, "thread_count": -1, "verbose": 0, "allow_writing_files": False}
MLP_PARAMS = {"hidden_layer_sizes": (256, 64), "alpha": 1e-3, "batch_size": 2048, "learning_rate_init": 1e-3,
              "max_iter": 50, "early_stopping": True, "validation_fraction": 0.1, "n_iter_no_change": 4}
CROSSFIT_PATIENCE = 200  # ITER_SELECT=crossfit のときの lgbm の打ち切り（木の数の候補の上限を広く取る）
W_GRID = np.round(np.arange(0.0, 0.701, 0.05), 2)  # 2モデルのブレンドで相手のモデルに付ける重み


# ---------------------------------------------------------------------------
# レース内の変換・相関
# ---------------------------------------------------------------------------

def race_codes(race_id: pd.Series | np.ndarray) -> np.ndarray:
    """race_id → 0 始まりの整数（出てきた順）"""
    return pd.factorize(pd.Series(race_id))[0]


def race_z(codes: np.ndarray, x: np.ndarray) -> np.ndarray:
    """レース内 z-score（標準偏差 0・欠損は 0 = レース平均）"""
    s = pd.Series(np.asarray(x, dtype=float))
    g = s.groupby(codes)
    sd = g.transform("std", ddof=0)
    z = (s - g.transform("mean")) / sd.where(sd > 0)
    return z.fillna(0.0).values


def race_z_frame(codes: np.ndarray, X: pd.DataFrame) -> np.ndarray:
    """数値列をまとめてレース内 z-score にする（±Z_CLIP で切る・欠損と分散 0 は 0）。float32"""
    Xn = X.astype(np.float32)
    g = Xn.groupby(codes)
    mean = g.transform("mean")
    sd = g.transform("std", ddof=0)
    z = ((Xn - mean) / sd.where(sd > 0)).to_numpy(dtype=np.float32)
    del Xn, mean, sd
    np.nan_to_num(z, copy=False, nan=0.0, posinf=0.0, neginf=0.0)
    np.clip(z, -Z_CLIP, Z_CLIP, out=z)
    return z


def race_spearman(codes: np.ndarray, a: np.ndarray, b: np.ndarray) -> float:
    """レース内の順位相関（Spearman）のレース平均。3頭未満・順位が一定のレースは除く"""
    df = pd.DataFrame({"r": codes, "a": a, "b": b})
    ra = df.groupby("r")["a"].rank().values
    rb = df.groupby("r")["b"].rank().values
    ca = ra - pd.Series(ra).groupby(codes).transform("mean").values
    cb = rb - pd.Series(rb).groupby(codes).transform("mean").values
    n = np.bincount(codes)
    sab = np.bincount(codes, weights=ca * cb)
    saa = np.bincount(codes, weights=ca * ca)
    sbb = np.bincount(codes, weights=cb * cb)
    ok = (n >= 3) & (saa > 0) & (sbb > 0)
    return float(np.mean(sab[ok] / np.sqrt(saa[ok] * sbb[ok])))


# ---------------------------------------------------------------------------
# 学習
# ---------------------------------------------------------------------------

def prepare(path: str, valid_end: str) -> dict:
    """label_objective_ab.run_ab と同じ分割・特徴量（学習期間・検証期間）"""
    cfg = load_config()
    tr_cfg, dc = cfg["model"]["training"], cfg["data"]
    df = pd.read_parquet(path)
    train_df, valid_df, _ = split_train_valid_predict(
        df, datetime.date.fromisoformat(valid_end), tr_cfg["validation_months"])
    del df
    gc.collect()
    cats_all = dc.get("categorical_columns", [])
    X_tr = build_feature_matrix(train_df, dc["exclude_columns"], cats_all).reset_index(drop=True)
    X_va = build_feature_matrix(valid_df, dc["exclude_columns"], cats_all).reset_index(drop=True)
    keep = ["race_id", "horse_id", "race_date", "horse_number", "finish_position"]
    tr_meta = train_df[keep].reset_index(drop=True)
    va_meta = valid_df[keep].reset_index(drop=True)
    del train_df, valid_df
    gc.collect()
    return {
        "train": tr_meta, "valid": va_meta, "X_tr": X_tr, "X_va": X_va,
        "cats": [c for c in cats_all if c in X_tr.columns],
        "g_tr": tr_meta.groupby("race_id", sort=False).size().tolist(),
        "g_va": va_meta.groupby("race_id", sort=False).size().tolist(),
        "rounds": tr_cfg["num_boost_round"], "es": tr_cfg["early_stopping_rounds"],
    }


def is_place(pos: np.ndarray) -> np.ndarray:
    return ((pos >= 1) & (pos <= 3)).astype(int)


def dense_features(data: dict, part: str) -> np.ndarray:
    """線形・MLP 用: 数値列のレース内 z-score と頭数（標準化）。カテゴリ列はレース単位の条件が主なので使わない"""
    X, meta = data[f"X_{part}"], data["train" if part == "tr" else "valid"]
    codes = race_codes(meta["race_id"])
    num = X.drop(columns=data["cats"])
    z = race_z_frame(codes, num)
    n = np.bincount(codes)[codes].astype(np.float32)
    return np.hstack([z, ((n - 14.0) / 3.0)[:, None]])


def fit_predict(model: str, data: dict, seed: int, params: dict) -> tuple[np.ndarray, int, object]:
    """(検証期間のスコア, 木の数・エポック数, 学習済みモデル)"""
    if model == "lgbm":
        return fit_lgbm(data, seed, params)
    if model == "catboost":
        return fit_catboost(data, seed)
    if model in ("linear", "mlp"):
        return fit_dense(model, data, seed)
    raise ValueError(f"未知のモデル: {model}")


def crossfit_select() -> bool:
    """ITER_SELECT=crossfit: 木の数を検証期間の前半・後半で交差させて選ぶ（選んだ半分とは逆の半分に適用）"""
    return os.environ.get("ITER_SELECT", "valid") == "crossfit"


def crossfit_iteration(stages: dict[int, np.ndarray], meta: pd.DataFrame) -> tuple[np.ndarray, list[int]]:
    """木の数ごとの検証期間のスコア（stages）から、片方の半分で NDCG@5 が最大の木の数を選び、もう片方に使う。
    検証期間で早期終了の点を選ぶと単体モデルの検証値が楽観的になる（シード平均では効かない）ため、その偏りを除く"""
    pos, codes = lo.finish_positions(meta), race_codes(meta["race_id"])
    half = lo.crossfit_halves(meta["race_date"])
    out, chosen = np.zeros(len(meta)), []
    for h in (0, 1):
        fit, app = half != h, half == h
        ks = list(stages)
        k = ks[int(np.argmax([ndcg5(pos[fit], codes[fit], stages[k][fit]) for k in ks]))]
        out[app] = stages[k][app]
        chosen.append(k)
    return out, chosen


def stage_points(n: int, step: int = 10) -> list[int]:
    return sorted({*range(step, n + 1, step), n})


def fit_lgbm(data: dict, seed: int, params: dict):
    import lightgbm as lgb

    p = {**lo.arm_params(params, "rank"), "seed": seed, "bagging_seed": seed, "feature_fraction_seed": seed}
    y_tr = lo.weight_label(lo.finish_positions(data["train"]), JRA_PRIZE_WEIGHTS)
    y_va = lo.weight_label(lo.finish_positions(data["valid"]), JRA_PRIZE_WEIGHTS)
    if not crossfit_select():
        b = lo.fit_booster(p, data["X_tr"], y_tr, None, data["g_tr"], data["X_va"], y_va, data["g_va"],
                           data["cats"], data["rounds"], data["es"], rank=True)
        return b.predict(data["X_va"], num_iteration=b.best_iteration), b.best_iteration, b
    # 早期終了は打ち切りの上限を決めるだけ（patience を長く）。木は切り詰めずに残し、使う数は交差で選ぶ
    cats = data["cats"] or "auto"
    train = lgb.Dataset(data["X_tr"], label=y_tr, group=data["g_tr"], categorical_feature=cats, free_raw_data=False)
    valid = lgb.Dataset(data["X_va"], label=y_va, group=data["g_va"], categorical_feature=cats, reference=train,
                        free_raw_data=False)
    b = lgb.train(p, train, num_boost_round=data["rounds"], valid_sets=[valid], valid_names=["valid"],
                  keep_training_booster=True,
                  callbacks=[lgb.early_stopping(CROSSFIT_PATIENCE, verbose=False)])
    stages = {k: b.predict(data["X_va"], num_iteration=k) for k in stage_points(b.num_trees())}
    score, chosen = crossfit_iteration(stages, data["valid"])
    return score, int(np.mean(chosen)), b


def catboost_frame(X: pd.DataFrame, cats: list[str]) -> pd.DataFrame:
    """CatBoost 用: カテゴリ列は文字列、数値列は float32（nullable 整数の <NA> を受け付けないため）"""
    num = [c for c in X.columns if c not in cats]
    out = pd.concat([X[num].astype(np.float32), X[cats].astype(str)], axis=1)
    return out[list(X.columns)]


def fit_catboost(data: dict, seed: int):
    """QueryRMSE（JRA 賞金ウェイトをラベル）。早期終了は検証期間の NDCG@5（ゲイン = ラベル・本番と同じ。
    ただし CatBoost の NDCG は取消馬を含むので値はこちらの NDCG@5 より 0.008 ほど高い）"""
    from catboost import CatBoostRanker, Pool

    def pool(part: str, meta: pd.DataFrame) -> Pool:
        return Pool(catboost_frame(data[f"X_{part}"], data["cats"]),
                    label=lo.weight_label(lo.finish_positions(meta), JRA_PRIZE_WEIGHTS).astype(float),
                    group_id=race_codes(meta["race_id"]), cat_features=data["cats"])

    tr, va = pool("tr", data["train"]), pool("va", data["valid"])
    m = CatBoostRanker(**CATBOOST_PARAMS, random_seed=seed)
    if not crossfit_select():
        m.fit(tr, eval_set=va, use_best_model=True)
        return m.predict(va), m.get_best_iteration() + 1, m
    m.fit(tr, eval_set=va, use_best_model=False)
    stages = {k: m.predict(va, ntree_end=k) for k in stage_points(m.tree_count_)}
    score, chosen = crossfit_iteration(stages, data["valid"])
    return score, int(np.mean(chosen)), m


def fit_dense(model: str, data: dict, seed: int):
    """線形（ロジスティック回帰）・MLP。目的は 3着内の二値（出走していない馬は除く）"""
    from sklearn.linear_model import LogisticRegression
    from sklearn.neural_network import MLPClassifier

    if "Z_tr" not in data:
        data["Z_tr"], data["Z_va"] = dense_features(data, "tr"), dense_features(data, "va")
    pos = lo.finish_positions(data["train"])
    ran = pos >= 1
    if model == "linear":
        m = LogisticRegression(C=float(os.environ.get("LINEAR_C", LINEAR_C)), max_iter=300)
    else:
        m = MLPClassifier(**MLP_PARAMS, random_state=seed)
    m.fit(data["Z_tr"][ran], is_place(pos[ran]))
    it = int(m.n_iter_[0]) if model == "linear" else int(m.n_iter_)
    return m.decision_function(data["Z_va"]) if model == "linear" else m.predict_proba(data["Z_va"])[:, 1], it, m


def model_params() -> dict:
    return {**LGBMRankerMultiConfig().params, **json.load(open(os.environ["MODEL_META"]))["params"]}


def run_train(path: str, out: Path, models: list[str]) -> None:
    out.mkdir(parents=True, exist_ok=True)
    unknown = [m for m in models if m not in MODELS]
    if unknown:
        raise SystemExit(f"未知のモデル: {unknown}（{MODELS}）")
    params = model_params()
    seeds = [int(s) for s in os.environ.get("SEEDS", "1,2,3").split(",")]
    valid_end = os.environ.get("VALID_END", "2026-11-29")
    data = prepare(path, valid_end)
    va = data["valid"]
    print("train", data["train"].race_date.min(), data["train"].race_date.max(), len(data["g_tr"]),
          "valid", va.race_date.min(), va.race_date.max(), len(data["g_va"]), flush=True)
    fp = lo.finish_positions(va)
    metrics_path = out / f"ab_{valid_end}.csv"
    rows = pd.read_csv(metrics_path).to_dict("records") if metrics_path.exists() else []
    for name in models:
        rows = [r for r in rows if r["model"] != name]
        preds = []
        # 線形は乱数を使わないので 1回だけ学習し、すべてのシードに同じ予測を使う
        cached = None
        for seed in seeds:
            t0 = time.time()
            if cached is None or name != "linear":
                score, it, _ = fit_predict(name, data, seed, params)
                cached = (score, it)
            score, it = cached
            m = evaluate_predictions(fp, score, data["g_va"])
            row = {"model": name, "seed": seed, "iters": it, "fit_sec": round(time.time() - t0, 1),
                   **{k: round(v, 5) for k, v in m.items()}}
            print(row, flush=True)
            rows.append(row)
            preds.append(va[PRED_COLS].assign(seed=seed, score=score))
        pdir = out / "preds" / valid_end
        pdir.mkdir(parents=True, exist_ok=True)
        pd.concat(preds).to_parquet(pdir / f"{name}.parquet", index=False)
        pd.DataFrame(rows).to_csv(metrics_path, index=False)
    res = pd.DataFrame(rows)
    print(res.groupby("model", sort=False)[["ndcg@5", "recall@5", "ndcg@3", "auc", "iters", "fit_sec"]]
          .mean().round(5).to_string())


# ---------------------------------------------------------------------------
# 相関・精度の表
# ---------------------------------------------------------------------------

def load_preds(out: Path, ve: str) -> pd.DataFrame:
    """検証期間の予測を横持ちに（行 = 馬 × シード、列 = モデルのスコア）"""
    wide = None
    for f in sorted((out / "preds" / ve).glob("*.parquet")):
        p = pd.read_parquet(f).rename(columns={"score": f.stem})
        cols = [*PRED_COLS, "seed", f.stem]
        wide = p[cols] if wide is None else wide.merge(p[["race_id", "horse_id", "seed", f.stem]],
                                                       on=["race_id", "horse_id", "seed"], how="inner")
    return wide


def run_corr(out: Path) -> None:
    rows = []
    for ve in lo.VALID_ENDS:
        w = load_preds(out, ve)
        if w is None:
            continue
        models = [m for m in MODELS if m in w.columns]
        seeds = sorted(w["seed"].unique())
        for s in seeds:
            g = w[w["seed"] == s].reset_index(drop=True)
            codes = race_codes(g["race_id"])
            for a, b in product(models, models):
                if a < b:
                    rows.append({"valid_end": ve, "seed": s, "a": a, "b": b,
                                 "spearman": race_spearman(codes, g[a].values, g[b].values)})
            # 参照値: 同じモデルのシード違い（次のシード）
            s2 = seeds[(seeds.index(s) + 1) % len(seeds)]
            g2 = w[w["seed"] == s2].set_index(["race_id", "horse_id"]).reindex(
                pd.MultiIndex.from_frame(g[["race_id", "horse_id"]]))
            for m in models:
                if m != "linear":
                    rows.append({"valid_end": ve, "seed": s, "a": m, "b": f"{m}(別シード)",
                                 "spearman": race_spearman(codes, g[m].values, g2[m].values)})
    c = pd.DataFrame(rows)
    c.round(5).to_csv(out / "corr.csv", index=False)
    piv = c.groupby(["a", "b", "valid_end"])["spearman"].mean().unstack("valid_end")
    piv["mean"] = piv.mean(axis=1)
    piv.round(4).to_csv(out / "corr_summary.csv")
    print(piv.round(4).to_string())
    acc = pd.concat([pd.read_csv(f).assign(valid_end=f.stem.removeprefix("ab_")) for f in sorted(out.glob("ab_*.csv"))])
    cols = ["ndcg@5", "recall@5", "ndcg@3", "auc", "iters", "fit_sec"]
    m = acc.groupby(["model", "valid_end"])[cols].mean()
    m["ndcg@5_sd"] = acc.groupby(["model", "valid_end"])["ndcg@5"].std()
    m.round(5).to_csv(out / "model_summary.csv")
    print(m.round(4).to_string())


# ---------------------------------------------------------------------------
# アンサンブル
# ---------------------------------------------------------------------------

def ndcg5(pos: np.ndarray, codes: np.ndarray, score: np.ndarray) -> float:
    """出走した馬だけの NDCG@5（JRA ゲイン）。行はレースごとに連続している前提"""
    ran = pos >= 1
    c = codes[ran]
    groups = np.bincount(pd.factorize(c)[0]).tolist()
    nd = lo.NdcgAt(lo.weight_label(pos[ran], JRA_PRIZE_WEIGHTS), groups, 5)
    return nd.value(score[ran])


def best_weights(Z: np.ndarray, pos: np.ndarray, codes: np.ndarray, grid: list[np.ndarray]) -> np.ndarray:
    """重みの候補（grid）から NDCG@5 が最大のものを返す。Z の列 = モデル"""
    vals = [ndcg5(pos, codes, Z @ w) for w in grid]
    return grid[int(np.argmax(vals))]


def simplex_grid(k: int, step: float = 0.1, first_min: float = 0.3) -> list[np.ndarray]:
    """k 個の重み（合計 1・step 刻み）。1列目（lgbm）は first_min 以上"""
    n = round(1 / step)
    out = []
    for c in product(range(n + 1), repeat=k - 1):
        if sum(c) <= n:
            w = np.array([n - sum(c), *c]) / n
            if w[0] >= first_min - 1e-9:
                out.append(w)
    return out


def stack_features(Z: np.ndarray, codes: np.ndarray) -> np.ndarray:
    """スタッキングの入力: 各モデルのレース内 z と順位の割合、頭数"""
    n = np.bincount(codes)[codes]
    ranks = [pd.Series(Z[:, j]).groupby(codes).rank(ascending=False).values / n for j in range(Z.shape[1])]
    return np.column_stack([Z, *ranks, n])


def fit_stack(F: np.ndarray, pos: np.ndarray, codes: np.ndarray, seed: int):
    """小さい LambdaRank（JRA ゲイン・固定 200 ラウンド）"""
    import lightgbm as lgb

    groups = np.bincount(pd.factorize(codes)[0]).tolist()
    p = {"objective": "lambdarank", "label_gain": LGBMRankerMultiConfig().params["label_gain"],
         "num_leaves": 7, "learning_rate": 0.05, "min_child_samples": 200, "verbose": -1, "seed": seed}
    return lgb.train(p, lgb.Dataset(F, label=lo.weight_label(pos, JRA_PRIZE_WEIGHTS), group=groups),
                     num_boost_round=200)


def crossfit_scores(Z: np.ndarray, pos: np.ndarray, codes: np.ndarray, half: np.ndarray, how: str,
                    grid: list[np.ndarray] | None = None, seed: int = 1) -> tuple[np.ndarray, list]:
    """前半で決めた重み・学習したスタッキングを後半に、その逆も。how = weights / stack"""
    out = np.zeros(len(pos))
    info = []
    for h in (0, 1):
        fit, app = half != h, half == h
        if how == "weights":
            w = best_weights(Z[fit], pos[fit], codes[fit], grid)
            out[app] = Z[app] @ w
            info.append([round(float(x), 2) for x in w])
        else:
            m = fit_stack(stack_features(Z[fit], codes[fit]), pos[fit], codes[fit], seed)
            out[app] = m.predict(stack_features(Z[app], codes[app]))
    return out, info


def ensemble_arms(w: pd.DataFrame, models: list[str]) -> list[dict]:
    """1期間の全シードについて、案ごとのスコア（検証期間）と選ばれた重みを作る"""
    seeds = sorted(w["seed"].unique())
    others = [m for m in models if m != "lgbm"]
    rows = []
    for s in seeds:
        g = w[w["seed"] == s].reset_index(drop=True)
        codes = race_codes(g["race_id"])
        pos = lo.finish_positions(g)
        half = lo.crossfit_halves(g["race_date"])
        z = {m: race_z(codes, g[m].values) for m in models}
        s2 = seeds[(seeds.index(s) + 1) % len(seeds)]
        idx = pd.MultiIndex.from_frame(g[["race_id", "horse_id"]])
        lg = w.pivot_table(index=["race_id", "horse_id"], columns="seed", values="lgbm").reindex(idx)
        z_l2 = race_z(codes, lg[s2].values)
        z_all6 = np.mean([race_z(codes, lg[t].values) for t in seeds], axis=0)
        arms = {"base": (z["lgbm"], None), "lgbm2": ((z["lgbm"] + z_l2) / 2, None),
                "lgbm6": (z_all6, None)}
        for m in others:
            grid = [np.array([1 - x, x]) for x in W_GRID]
            arms[f"blend_{m}"] = crossfit_scores(np.column_stack([z["lgbm"], z[m]]), pos, codes, half, "weights", grid)
            arms[f"eq_{m}"] = ((z["lgbm"] + z[m]) / 2, None)
        if len(others) >= 2:
            Z = np.column_stack([z[m] for m in models])
            arms["blend_all"] = crossfit_scores(Z, pos, codes, half, "weights", simplex_grid(len(models)))
            arms["stack"] = crossfit_scores(Z, pos, codes, half, "stack", seed=s)
            # 対照: lgbm 2シードのスタッキング（スタッキング自体の効果を分ける）
            arms["stack_lgbm2"] = crossfit_scores(np.column_stack([z["lgbm"], z_l2]), pos, codes, half, "stack", seed=s)
        for name, (score, info) in arms.items():
            rows.append({"seed": s, "arm": name, "score": score, "weights": info, "meta": g[PRED_COLS]})
    return rows


def run_blend(out: Path) -> None:
    res = []
    for ve in lo.VALID_ENDS:
        w = load_preds(out, ve)
        if w is None:
            continue
        models = [m for m in MODELS if m in w.columns]
        bt = out / "bt" / "preds" / ve
        bt.mkdir(parents=True, exist_ok=True)
        by_arm: dict[str, list[pd.DataFrame]] = {}
        for r in ensemble_arms(w, models):
            meta = r["meta"]
            m = evaluate_predictions(lo.finish_positions(meta), r["score"],
                                     meta.groupby("race_id", sort=False).size().tolist())
            row = {"valid_end": ve, "arm": r["arm"], "seed": r["seed"], "weights": json.dumps(r["weights"]),
                   **{k: round(v, 5) for k, v in m.items()}}
            print(row, flush=True)
            res.append(row)
            by_arm.setdefault(r["arm"], []).append(meta.assign(seed=r["seed"], score=r["score"], prob_direct=np.nan))
        for arm, parts in by_arm.items():
            pd.concat(parts).to_parquet(bt / f"{arm}.parquet", index=False)
    mk = out / "bt" / "market"
    if not mk.exists() and (out / "market").exists():
        mk.symlink_to((out / "market").resolve())
    r = pd.DataFrame(res)
    r.to_csv(out / "blend.csv", index=False)
    cols = ["ndcg@5", "recall@5", "ndcg@3", "auc"]
    mean = r.groupby(["valid_end", "arm"], sort=False)[cols].mean()
    base = mean.xs("base", level="arm")
    d = mean - base.reindex(mean.index.get_level_values(0)).values
    summ = mean.join(d.add_prefix("d_")).reset_index()
    # 対応差のシード間 SE（同じシードの base との差）
    rb = r[r["arm"] == "base"].set_index(["valid_end", "seed"])["ndcg@5"]
    r["d_ndcg5"] = r["ndcg@5"].values - rb.reindex(pd.MultiIndex.from_frame(r[["valid_end", "seed"]])).values
    se = r.groupby(["valid_end", "arm"], sort=False)["d_ndcg5"].agg(lambda x: x.std(ddof=1) / np.sqrt(len(x)))
    summ["d_ndcg@5_se"] = se.values
    summ.round(5).to_csv(out / "blend_summary.csv", index=False)
    print(summ.pivot(index="arm", columns="valid_end", values="d_ndcg@5").assign(
        mean=lambda x: x.mean(axis=1)).round(4).to_string())
    print(summ.pivot(index="arm", columns="valid_end", values="d_auc").assign(
        mean=lambda x: x.mean(axis=1)).round(4).to_string())


# ---------------------------------------------------------------------------
# コスト
# ---------------------------------------------------------------------------

def peak_rss_mb() -> float:
    """プロセスのピーク RSS（macOS は bytes、Linux は KB）"""
    r = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return r / 2**20 if sys.platform == "darwin" else r / 2**10


def model_size_mb(model: str, m, path: Path) -> float:
    if model == "lgbm":
        m.save_model(str(path))
    elif model == "catboost":
        m.save_model(str(path))
    else:
        with open(path, "wb") as f:
            pickle.dump(m, f)
    return path.stat().st_size / 2**20


def predict_one_day(model: str, m, data: dict) -> float:
    """検証期間の最終開催日（1日分の全レース）の予測にかかる秒数。線形・MLP はレース内 z-score の変換を含む"""
    va = data["valid"]
    day = va["race_date"] == va["race_date"].max()
    X = data["X_va"][day.values].reset_index(drop=True)
    t0 = time.time()
    if model == "lgbm":
        m.predict(X, num_iteration=m.best_iteration)
    elif model == "catboost":
        m.predict(catboost_frame(X, data["cats"]))
    else:
        sub = {"X_va": X, "valid": va[day.values].reset_index(drop=True), "cats": data["cats"]}
        Z = dense_features(sub, "va")
        m.decision_function(Z) if model == "linear" else m.predict_proba(Z)
    return time.time() - t0


def run_cost(path: str, out: Path, model: str) -> None:
    out.mkdir(parents=True, exist_ok=True)
    valid_end = os.environ.get("VALID_END", "2026-11-29")
    rss0 = peak_rss_mb()
    data = prepare(path, valid_end)
    rss_data = peak_rss_mb()
    t0 = time.time()
    _, it, m = fit_predict(model, data, 1, model_params())
    fit_sec = time.time() - t0
    rss_fit = peak_rss_mb()
    va = data["valid"]
    res = {
        "model": model, "valid_end": valid_end, "train_rows": len(data["train"]), "iters": it,
        "fit_sec": round(fit_sec, 1), "peak_rss_start_mb": round(rss0), "peak_rss_after_data_mb": round(rss_data),
        "peak_rss_after_fit_mb": round(rss_fit), "fit_extra_mb": round(rss_fit - rss_data),
        "model_mb": round(model_size_mb(model, m, out / f"cost_model_{model}.bin"), 2),
        "day_rows": int((va["race_date"] == va["race_date"].max()).sum()),
        "predict_day_sec": round(predict_one_day(model, m, data), 3),
    }
    (out / f"cost_model_{model}.bin").unlink()
    json.dump(res, open(out / f"cost_{model}.json", "w"), ensure_ascii=False, indent=1)
    print(res, flush=True)


def main() -> None:
    cmd = sys.argv[1]
    if cmd == "train":
        run_train(sys.argv[2], Path(sys.argv[3]), sys.argv[4:])
    elif cmd == "corr":
        run_corr(Path(sys.argv[2]))
    elif cmd == "blend":
        run_blend(Path(sys.argv[2]))
    elif cmd == "cost":
        run_cost(sys.argv[2], Path(sys.argv[3]), sys.argv[4])
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
