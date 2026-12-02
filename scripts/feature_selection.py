"""多重共線性と Permutation／Null Importance による特徴量選択（Issue #490）。

usage:
  # 1. 強相関のペア・グループ（学習に使う列、行を抽出して Pearson 相関）
  .venv/bin/python scripts/feature_selection.py corr <training_data.parquet> <出力フォルダ>
  # 2. 列ごとの重要度（gain・Permutation・Null）。VALID_END の直前6か月を検証に使う
  MODEL_META=<meta.json> VALID_END=YYYY-MM-DD SEEDS=1,2 N_NULL=20 N_REPEAT=2 \
    .venv/bin/python scripts/feature_selection.py importance <training_data.parquet> <出力フォルダ>
  # 3. 足切りの閾値ごとの「除く列」のファイルを作る（ab_drop_features.py に @ファイル で渡す）
  .venv/bin/python scripts/feature_selection.py arms <出力フォルダ> <選択に使う VALID_END>

選択は A/B の検証期間より前のデータだけで行う（A/B の予測日の6か月前を VALID_END にして重要度を出す）。
20260927 本番モデルのパラメータで固定（チューニングなし）。
"""
from __future__ import annotations

import datetime
import gc
import json
import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

CORR_THRESHOLD = 0.95
CORR_SAMPLE_ROWS = 60_000


# ---------------------------------------------------------------- 純粋な関数（テスト対象）
def shuffle_within_groups(y: np.ndarray, groups: list[int], rng: np.random.Generator) -> np.ndarray:
    """レースごとにラベルを並べ替える（Null Importance 用）。レースの頭数とラベルの分布は保つ。"""
    out = np.empty_like(y)
    start = 0
    for g in groups:
        out[start:start + g] = rng.permutation(y[start:start + g])
        start += g
    return out


def corr_pairs(corr: pd.DataFrame, threshold: float = CORR_THRESHOLD) -> pd.DataFrame:
    """|r| > threshold の列のペア（上三角のみ）。"""
    a = corr.to_numpy()
    iu = np.triu_indices_from(a, k=1)
    vals = a[iu]
    keep = np.abs(np.nan_to_num(vals)) > threshold
    cols = corr.columns.to_numpy()
    res = pd.DataFrame({"col_a": cols[iu[0][keep]], "col_b": cols[iu[1][keep]], "r": vals[keep]})
    return res.reindex(res["r"].abs().sort_values(ascending=False).index).reset_index(drop=True)


def corr_groups(pairs: pd.DataFrame) -> list[list[str]]:
    """強相関ペアをつないだグループ（連結成分）。大きい順。"""
    parent: dict[str, str] = {}

    def find(x: str) -> str:
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for a, b in zip(pairs["col_a"], pairs["col_b"]):
        parent[find(a)] = find(b)
    groups: dict[str, list[str]] = {}
    for x in list(parent):
        groups.setdefault(find(x), []).append(x)
    return sorted((sorted(g) for g in groups.values()), key=lambda g: (-len(g), g[0]))


def null_stats(real_gain: pd.Series, null_gain: pd.DataFrame) -> pd.DataFrame:
    """列ごとに本物の gain と Null（ラベルを混ぜた学習）の gain の分布を比べる。

    null_gain: 行=Null の回、列=特徴量。
    null_frac_ge: Null の gain が本物以上だった回の割合（大きいほど偶然でも出る程度の重要度）。
    null_score: log((本物 + ε) / (1 + Null の75%点))（Olivier の Null Importance と同じ形）。
    """
    null_gain = null_gain.reindex(columns=real_gain.index).fillna(0.0)
    res = pd.DataFrame({
        "gain": real_gain,
        "null_mean": null_gain.mean(),
        "null_p50": null_gain.quantile(0.5),
        "null_p75": null_gain.quantile(0.75),
        "null_p90": null_gain.quantile(0.9),
        "null_max": null_gain.max(),
    })
    res["null_frac_ge"] = (null_gain.ge(real_gain, axis=1)).mean()
    res["null_score"] = np.log((res["gain"] + 1e-10) / (1.0 + res["null_p75"]))
    return res


def drop_lists(imp: pd.DataFrame, groups: list[list[str]] | None = None) -> dict[str, list[str]]:
    """足切りの閾値ごとの「除く列」（除く列が少ない順）。

    imp: importance の出力（index=特徴量。gain / null_frac_ge / perm_ndcg5_drop / perm_ndcg5_sd 列を持つ）。
    - unused: 本物のモデルで一度も使われない（gain = 0）
    - perm_le0: 検証データで列を混ぜても NDCG@5 が下がらない（平均の低下 ≤ 0）
    - null_min: 本物の gain が Null のすべての回以下（偶然にも負ける）
    - perm_le2sd: NDCG@5 の低下が繰り返しの SD の2倍以下（混ぜたときの低下がはっきりしない）
    - null_p50: 本物の gain が Null の半分以上の回以下（偶然でも出る程度の重要度）
    - corr95: 強相関グループごとに gain が最大の1列を残し、ほかを除く
    Permutation は使われている列ならほぼ必ず少し下がる（正の偏り）ので、「> 0」は有用の証拠にならない。
    """
    out = {
        "unused": imp.index[imp["gain"] <= 0].tolist(),
        "perm_le0": imp.index[imp["perm_ndcg5_drop"] <= 0].tolist(),
        "null_min": imp.index[imp["null_frac_ge"] >= 1.0].tolist(),
        "perm_le2sd": imp.index[imp["perm_ndcg5_drop"] <= 2 * imp["perm_ndcg5_sd"]].tolist(),
        "null_p50": imp.index[imp["null_frac_ge"] >= 0.5].tolist(),
    }
    if groups is not None:
        drop = []
        for g in groups:
            g = [c for c in g if c in imp.index]
            if len(g) > 1:
                keep = imp.loc[g, "gain"].idxmax()
                drop += [c for c in g if c != keep]
        out["corr95"] = drop
    return out


# ---------------------------------------------------------------- 実行
def _cfg():
    from src.models.train import load_config

    cfg = load_config()
    return cfg["model"]["training"], cfg["data"]


def _params(seed: int) -> dict:
    from src.models.lgbm_ranker_multi import LGBMRankerMultiConfig

    params = {**LGBMRankerMultiConfig().params, **json.load(open(os.environ["MODEL_META"]))["params"]}
    return {**params, "seed": seed, "bagging_seed": seed, "feature_fraction_seed": seed}


def run_corr(path: str, out: Path) -> None:
    import db_dtypes  # noqa: F401

    from src.models.train import build_feature_matrix

    _, dc = _cfg()
    cats = dc.get("categorical_columns", [])
    df = pd.read_parquet(path)
    X = build_feature_matrix(df, dc["exclude_columns"], cats)
    del df
    gc.collect()
    num = [c for c in X.columns if c not in cats]
    sample = X[num].sample(n=min(CORR_SAMPLE_ROWS, len(X)), random_state=0).astype("float64")
    print("rows", len(X), "features", X.shape[1], "numeric", len(num), "sample", len(sample), flush=True)
    corr = sample.corr(min_periods=1000)
    pairs = corr_pairs(corr)
    groups = corr_groups(pairs)
    pairs.to_csv(out / "corr_pairs.csv", index=False)
    pd.DataFrame([{"group": i, "size": len(g), "columns": ",".join(g)} for i, g in enumerate(groups)]) \
        .to_csv(out / "corr_groups.csv", index=False)
    print("pairs", len(pairs), "groups", len(groups), "columns in groups", sum(len(g) for g in groups),
          "droppable", sum(len(g) - 1 for g in groups), flush=True)


def _permutation(model, X_va: pd.DataFrame, fp: np.ndarray, g_va: list[int], base: dict,
                 cols: list[str] | list[list[str]], n_repeat: int, rng: np.random.Generator) -> pd.DataFrame:
    """列（または列のグループ）を検証データ内で混ぜたときの NDCG@5・AUC の低下。"""
    from src.models.train import evaluate_predictions

    rows = []
    for i, c in enumerate(cols):
        group = c if isinstance(c, list) else [c]
        saved = {k: X_va[k] for k in group}
        drops5, drops_auc = [], []
        for _ in range(n_repeat):
            idx = rng.permutation(len(X_va))
            for k in group:
                # dtype（カテゴリの水準を含む）を保ったまま行だけ入れ替える
                X_va[k] = saved[k].iloc[idx].set_axis(X_va.index)
            m = evaluate_predictions(fp, model.predict(X_va), g_va)
            drops5.append(base["ndcg@5"] - m["ndcg@5"])
            drops_auc.append(base["auc"] - m["auc"])
        for k in group:
            X_va[k] = saved[k]
        rows.append({"perm_ndcg5_drop": float(np.mean(drops5)), "perm_ndcg5_sd": float(np.std(drops5)),
                     "perm_auc_drop": float(np.mean(drops_auc))})
        if i % 50 == 0:
            print("  perm", i, len(cols), rows[-1], flush=True)
    return pd.DataFrame(rows)


def run_importance(path: str, out: Path) -> None:
    import db_dtypes  # noqa: F401

    from src.models.lgbm_ranker_multi import LGBMRankerMulti, LGBMRankerMultiConfig
    from src.models.train import evaluate_predictions, prepare_features_multi_label, split_train_valid_predict

    valid_end = os.environ.get("VALID_END", "2026-05-29")
    seeds = [int(s) for s in os.environ.get("SEEDS", "1,2").split(",")]
    n_null = int(os.environ.get("N_NULL", "20"))
    n_repeat = int(os.environ.get("N_REPEAT", "2"))
    tr_cfg, dc = _cfg()
    df = pd.read_parquet(path)
    train_df, valid_df, _ = split_train_valid_predict(
        df, datetime.date.fromisoformat(valid_end), tr_cfg["validation_months"])
    del df
    gc.collect()
    cats = dc.get("categorical_columns", [])
    X_tr, y_tr, g_tr = prepare_features_multi_label(train_df, dc["exclude_columns"], cats)
    X_va, y_va, g_va = prepare_features_multi_label(valid_df, dc["exclude_columns"], cats)
    cats = [c for c in cats if c in X_tr.columns] or None
    fp = valid_df["finish_position"].fillna(0).to_numpy(dtype=int)
    print("train", train_df.race_date.min(), train_df.race_date.max(), len(g_tr),
          "valid", valid_df.race_date.min(), valid_df.race_date.max(), len(g_va), flush=True)
    del train_df, valid_df
    gc.collect()
    features = list(X_tr.columns)
    groups_path = out / "corr_groups.csv"
    corr_grps = [g.split(",") for g in pd.read_csv(groups_path)["columns"]] if groups_path.exists() else []

    # 本物のモデル（早期終了あり）: gain と Permutation
    rng = np.random.default_rng(0)
    gains, perms, gperms, iters, summary = [], [], [], [], []
    for seed in seeds:
        r = LGBMRankerMulti(LGBMRankerMultiConfig(
            params=_params(seed), num_boost_round=tr_cfg["num_boost_round"],
            early_stopping_rounds=tr_cfg["early_stopping_rounds"], log_evaluation=0))
        r.train(X_tr, y_tr, g_tr, X_va, y_va, g_va, categorical_feature=cats)
        base = evaluate_predictions(fp, r.predict(X_va), g_va)
        iters.append(r.model.best_iteration)
        summary.append({"seed": seed, "best_iter": r.model.best_iteration, **base})
        print("real", summary[-1], flush=True)
        gains.append(pd.Series(r.model.feature_importance("gain"), index=r.model.feature_name()))
        perms.append(_permutation(r, X_va, fp, g_va, base, features, n_repeat, rng).set_index(pd.Index(features)))
        if corr_grps:
            gp = _permutation(r, X_va, fp, g_va, base, corr_grps, n_repeat, rng)
            gp.insert(0, "columns", [",".join(g) for g in corr_grps])
            gperms.append(gp)
    real_gain = pd.concat(gains, axis=1).mean(axis=1).reindex(features).fillna(0.0)
    perm = sum(perms) / len(perms)

    # Null（レース内でラベルを混ぜて、本物と同じラウンド数で学習。検証データは使わない）
    n_round = int(round(np.mean(iters)))
    null_rows = []
    for k in range(n_null):
        y_null = shuffle_within_groups(y_tr, g_tr, np.random.default_rng(1000 + k))
        r = LGBMRankerMulti(LGBMRankerMultiConfig(
            params=_params(1000 + k), num_boost_round=n_round, log_evaluation=0))
        r.train(X_tr, y_null, g_tr, None, None, None, categorical_feature=cats)
        assert r.model.num_trees() == n_round, (r.model.num_trees(), n_round)
        null_rows.append(pd.Series(r.model.feature_importance("gain"), index=r.model.feature_name()))
        print("null", k, "nonzero", int((null_rows[-1] > 0).sum()), flush=True)
    null_gain = pd.DataFrame(null_rows)

    imp = null_stats(real_gain, null_gain).join(perm)
    imp["gain_share"] = imp["gain"] / imp["gain"].sum()
    imp.index.name = "feature"
    imp.sort_values("gain", ascending=False).to_csv(out / f"importance_{valid_end}.csv")
    null_gain.to_csv(out / f"null_gain_{valid_end}.csv", index=False)
    pd.DataFrame(summary).assign(null_rounds=n_round).to_csv(out / f"importance_models_{valid_end}.csv", index=False)
    if gperms:
        g = gperms[0][["columns"]].copy()
        for c in ["perm_ndcg5_drop", "perm_ndcg5_sd", "perm_auc_drop"]:
            g[c] = sum(x[c] for x in gperms) / len(gperms)
        g.to_csv(out / f"group_permutation_{valid_end}.csv", index=False)
    for name, cols in drop_lists(imp, corr_grps or None).items():
        print(name, len(cols), flush=True)


def run_arms(out: Path, valid_end: str) -> None:
    imp = pd.read_csv(out / f"importance_{valid_end}.csv", index_col="feature")
    groups_path = out / "corr_groups.csv"
    groups = [g.split(",") for g in pd.read_csv(groups_path)["columns"]] if groups_path.exists() else None
    arm_dir = out / f"arms_{valid_end}"
    arm_dir.mkdir(exist_ok=True)
    for name, cols in drop_lists(imp, groups).items():
        (arm_dir / f"{name}.txt").write_text("\n".join(cols) + "\n")
        print(name, len(cols), "→ 残り", len(imp) - len(cols))


def main() -> None:
    cmd = sys.argv[1]
    if cmd == "corr":
        out = Path(sys.argv[3])
        out.mkdir(parents=True, exist_ok=True)
        run_corr(sys.argv[2], out)
    elif cmd == "importance":
        out = Path(sys.argv[3])
        out.mkdir(parents=True, exist_ok=True)
        run_importance(sys.argv[2], out)
    elif cmd == "arms":
        run_arms(Path(sys.argv[2]), sys.argv[3])
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
