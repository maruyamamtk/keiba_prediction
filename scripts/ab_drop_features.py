"""分布のずれが大きい列を除いた案の A/B（Issue #488）。base の結果は過去の A/B（同じキャッシュ・同じパラメータ）を使う。

usage: MODEL_META=<meta.json> VALID_END=YYYY-MM-DD SEEDS=1,2,3,4,5,6 \
  .venv/bin/python scripts/ab_drop_features.py <training_data.parquet> <出力フォルダ> <案:列1,列2,...> [<案:...> ...]
案の名前が base のときは何も除かない（base の再現確認用）。列の代わりに @ファイル（1行1列）も渡せる（Issue #490）。
20260927 本番モデルのパラメータで固定（チューニングなし）し、乱数シードごとに学習・検証期間で評価する。
"""
from __future__ import annotations

import datetime
import gc
import json
import os
import sys
from pathlib import Path

import db_dtypes  # noqa: F401
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.models.lgbm_ranker_multi import LGBMRankerMulti, LGBMRankerMultiConfig  # noqa: E402
from src.models.train import (  # noqa: E402
    evaluate_predictions, load_config, prepare_features_multi_label, split_train_valid_predict,
)


def parse_drop_columns(name: str, cols: str) -> list[str]:
    """案の「除く列」。cols は カンマ区切り か @ファイル（1行1列、空行は無視）。base は何も除かない。"""
    if name == "base":
        return []
    if cols.startswith("@"):
        return [c.strip() for c in Path(cols[1:]).read_text().splitlines() if c.strip()]
    return [c for c in cols.split(",") if c]


def main() -> None:
    path, out, arms = sys.argv[1], Path(sys.argv[2]), sys.argv[3:]
    out.mkdir(parents=True, exist_ok=True)
    cfg = load_config()
    tr_cfg, dc = cfg["model"]["training"], cfg["data"]
    params = {**LGBMRankerMultiConfig().params, **json.load(open(os.environ["MODEL_META"]))["params"]}
    seeds = [int(s) for s in os.environ.get("SEEDS", "1,2,3").split(",")]
    valid_end = os.environ.get("VALID_END", "2026-11-29")

    df = pd.read_parquet(path)
    train_df, valid_df, _ = split_train_valid_predict(
        df, datetime.date.fromisoformat(valid_end), tr_cfg["validation_months"])
    del df
    gc.collect()
    cats_all = dc.get("categorical_columns", [])
    X_tr_all, y_tr, g_tr = prepare_features_multi_label(train_df, dc["exclude_columns"], cats_all)
    X_va_all, y_va, g_va = prepare_features_multi_label(valid_df, dc["exclude_columns"], cats_all)
    fp = valid_df["finish_position"].fillna(0).values.astype(int)
    print("train", train_df.race_date.min(), train_df.race_date.max(), len(g_tr),
          "valid", valid_df.race_date.min(), valid_df.race_date.max(), len(g_va), flush=True)
    del train_df, valid_df
    gc.collect()

    rows = []
    for spec in arms:
        name, _, cols = spec.partition(":")
        drop = parse_drop_columns(name, cols)
        missing = [c for c in drop if c not in X_tr_all.columns]
        if missing:
            raise SystemExit(f"{name}: 特徴量にない列 {missing}")
        X_tr, X_va = X_tr_all.drop(columns=drop), X_va_all.drop(columns=drop)
        cats = [c for c in cats_all if c in X_tr.columns] or None
        print(name, "dropped", len(drop), "nfeat", X_tr.shape[1], flush=True)
        for seed in seeds:
            p = {**params, "seed": seed, "bagging_seed": seed, "feature_fraction_seed": seed}
            r = LGBMRankerMulti(LGBMRankerMultiConfig(
                params=p, num_boost_round=tr_cfg["num_boost_round"],
                early_stopping_rounds=tr_cfg["early_stopping_rounds"], log_evaluation=0))
            r.train(X_tr, y_tr, g_tr, X_va, y_va, g_va, categorical_feature=cats)
            m = evaluate_predictions(fp, r.predict(X_va), g_va)
            row = {"arm": name, "seed": seed, "best_iter": r.model.best_iteration, "dropped": len(drop),
                   **{k: round(v, 5) for k, v in m.items()}}
            print(row, flush=True)
            rows.append(row)
        del X_tr, X_va
        gc.collect()

    res = pd.DataFrame(rows)
    res.to_csv(out / f"ab_drop_{valid_end}.csv", index=False)
    print(res.groupby("arm", sort=False)[["ndcg@5", "recall@5", "ndcg@3", "auc", "best_iter"]].mean().round(5).to_string())


if __name__ == "__main__":
    main()
