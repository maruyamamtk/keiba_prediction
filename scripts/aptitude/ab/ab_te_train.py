"""適性TEの A/B: base と TE 列を足した案（ver2 / new / v2m / newm を + でつなぐ）を、20260927本番モデルのパラメータ固定で比較する。

usage: MODEL_META=<meta.json> VALID_END=YYYY-MM-DD SEEDS=1,2,3,4,5,6 ab_te_train.py <作業フォルダ> [arm ...]
作業フォルダに training_data.parquet（features.training_data のキャッシュ）と追加列の parquet を置く
"""
import sys, os, json, gc, datetime, glob
from pathlib import Path
import numpy as np, pandas as pd
sys.path.insert(0, str(Path(__file__).resolve().parents[3]))  # リポジトリのルート
from src.models.train import (fetch_training_data, split_train_valid_predict, prepare_features_multi_label,
                              evaluate_predictions, load_config)
from src.models.lgbm_ranker_multi import LGBMRankerMulti, LGBMRankerMultiConfig

P = "keiba-prediction-1768734113"
S = Path(sys.argv[1]); arms = sys.argv[2:]
# 固定するパラメータ: 20260927 本番モデルの meta.json（gs://<PROJECT>-keiba-models/lgbm_ranker_multi/20260927/ から取得して渡す）
META = os.environ["MODEL_META"]
SEEDS = [int(s) for s in os.environ.get("SEEDS", "1,2,3").split(",")]
cfg = load_config()
params = {**LGBMRankerMultiConfig().params, **json.load(open(META))["params"]}
tr = cfg["model"]["training"]; dc = cfg["data"]

cache = S / "training_data.parquet"
if cache.exists():
    base = pd.read_parquet(cache)
else:
    base = fetch_training_data(P, "features", "training_data")
    base.to_parquet(cache)
print("training_data", base.shape, flush=True)
TE = {k: pd.read_parquet(S / f"te_{k}.parquet") for k in ("v2", "new", "v2m", "newm")}
for k, t in TE.items():
    TE[k] = t.drop_duplicates(["race_id", "horse_id"])

out, imps = [], []
for arm in arms:
    df = base
    added = []
    for k in ([] if arm == "base" else arm.split("+")):
        df = df.merge(TE[k], on=["race_id", "horse_id"], how="left")
        added += [c for c in TE[k].columns if c.startswith(("te_", "tm_"))]
    assert len(df) == len(base)
    train_df, valid_df, _ = split_train_valid_predict(df, datetime.date.fromisoformat(os.environ.get("VALID_END", "2026-11-29")), tr["validation_months"])
    if df is not base:
        del df
    gc.collect()
    X_tr, y_tr, g_tr = prepare_features_multi_label(train_df, dc["exclude_columns"], dc.get("categorical_columns", []))
    X_va, y_va, g_va = prepare_features_multi_label(valid_df, dc["exclude_columns"], dc.get("categorical_columns", []))
    cats = [c for c in dc.get("categorical_columns", []) if c in X_tr.columns] or None
    used = [c for c in added if c in X_tr.columns]
    cov_tr = float(X_tr[used].notna().mean().mean()) if used else None
    cov_va = float(X_va[used].notna().mean().mean()) if used else None
    print(arm, "train", train_df.race_date.min(), train_df.race_date.max(), len(g_tr), "valid", valid_df.race_date.min(),
          valid_df.race_date.max(), len(g_va), "nfeat", X_tr.shape[1], "added", len(used), "cov", cov_tr, cov_va, flush=True)
    fp = valid_df["finish_position"].fillna(0).values.astype(int)
    for seed in SEEDS:
        p = {**params, "seed": seed, "bagging_seed": seed, "feature_fraction_seed": seed}
        r = LGBMRankerMulti(LGBMRankerMultiConfig(params=p, num_boost_round=tr["num_boost_round"],
                            early_stopping_rounds=tr["early_stopping_rounds"], log_evaluation=0))
        r.train(X_tr, y_tr, g_tr, X_va, y_va, g_va, categorical_feature=cats)
        m = evaluate_predictions(fp, r.predict(X_va), g_va)
        imp = r.feature_importance()
        imp.columns = ["feature", "gain"] + list(imp.columns[2:])
        share = float(imp[imp.feature.isin(used)].gain.sum() / imp.gain.sum()) if used else 0.0
        row = {"arm": arm, "seed": seed, "best_iter": r.model.best_iteration, **{k: round(v, 5) for k, v in m.items()},
               "te_gain_share": round(share, 5)}
        print(row, flush=True); out.append(row)
        if used:
            t = imp[["feature", "gain"]].copy(); t["arm"] = arm; t["seed"] = seed
            t["rank"] = t.gain.rank(ascending=False)
            imps.append(t[t.feature.isin(used)])
    del train_df, valid_df, X_tr, X_va; gc.collect()

VE = os.environ.get("VALID_END", "x"); res = pd.DataFrame(out); res.to_csv(S / f"ab_te_result_{VE}.csv", index=False)
if imps:
    pd.concat(imps).to_csv(S / "ab_te_importance.csv", index=False)
cols = ["ndcg@5", "recall@5", "ndcg@3", "recall@3", "auc", "te_gain_share", "best_iter"]
cols = [c for c in cols if c in res.columns]
print(res.to_string(index=False))
print(res.groupby("arm", sort=False)[cols].mean().round(5).to_string())
