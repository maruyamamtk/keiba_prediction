"""Adversarial Validation: 2つの期間の行を見分ける分類器で、特徴量の分布のずれを測る（Issue #488）。

AUC が 0.5 に近いほど2群の分布は同じ。見分けに効いた列（gain・SHAP）と、列ごとの KS 統計量・欠損率の差を出す。
交差検証は開催日単位（GroupKFold）で分ける。馬場バイアスなど「日・場ごとに1つの値」の列があると、
レース単位で分けても同じ日の別レースから日付を覚えてしまい、AUC が見かけ上 1.0 近くになるため。

usage:
  .venv/bin/python scripts/adversarial_validation.py <training_data.parquet> <出力フォルダ> periods
      → 予測日 3つ × (学習全体 vs 検証 / 1年前の同じ時期 vs 検証)
  .venv/bin/python scripts/adversarial_validation.py <training_data.parquet> <出力フォルダ> rolling
      → 連続する6か月窓どうしの AUC の推移（基準）
  .venv/bin/python scripts/adversarial_validation.py <training_data.parquet> <出力フォルダ> drop <予測日> <列1,列2,...>
      → 指定した列を除いた後の AUC（学習全体 vs 検証）
"""
from __future__ import annotations

import datetime
import json
import sys
from pathlib import Path

import db_dtypes  # noqa: F401  （parquet の dbdate 型の読み込みに必要）
import lightgbm as lgb
import numpy as np
import pandas as pd
from scipy.stats import ks_2samp
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import GroupKFold

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.models.train import build_feature_matrix, compute_validation_boundaries, load_config  # noqa: E402

VALID_ENDS = ["2026-11-29", "2026-05-29", "2025-11-29"]
ADV_PARAMS = {
    "objective": "binary", "learning_rate": 0.05, "num_leaves": 63, "min_data_in_leaf": 100,
    "feature_fraction": 0.5, "bagging_fraction": 0.8, "bagging_freq": 1, "verbose": -1, "seed": 0,
}
N_ROUNDS = 300
N_FOLDS = 5
SHAP_ROWS = 20000


def feature_matrix(df: pd.DataFrame) -> pd.DataFrame:
    """本番モデルと同じ列・同じ型の特徴量行列。"""
    dc = load_config()["data"]
    return build_feature_matrix(df, dc["exclude_columns"], dc.get("categorical_columns", []))


def sample_races(df: pd.DataFrame, n_races: int, seed: int = 0) -> pd.DataFrame:
    """レース単位で n_races レースを抜き出す（群の大きさを揃えるため）。"""
    races = df["race_id"].unique()
    if len(races) <= n_races:
        return df
    keep = np.random.default_rng(seed).choice(races, n_races, replace=False)
    return df[df["race_id"].isin(keep)]


def column_drift(xa: pd.DataFrame, xb: pd.DataFrame) -> pd.DataFrame:
    """列ごとの KS 統計量（数値列、欠損を除く）と欠損率の差（b − a）。"""
    rows = []
    for c in xa.columns:
        a, b = xa[c], xb[c]
        row = {"feature": c, "null_a": float(a.isna().mean()), "null_b": float(b.isna().mean())}
        if pd.api.types.is_numeric_dtype(a):
            av, bv = a.dropna().to_numpy(dtype=float), b.dropna().to_numpy(dtype=float)
            if len(av) > 0 and len(bv) > 0:
                row["ks"] = float(ks_2samp(av, bv, method="asymp").statistic)
                row["mean_a"], row["mean_b"] = float(av.mean()), float(bv.mean())
        rows.append(row)
    out = pd.DataFrame(rows)
    out["null_diff"] = out["null_b"] - out["null_a"]
    return out


def adversarial(a: pd.DataFrame, b: pd.DataFrame, drop: list[str] | None = None) -> dict:
    """a（ラベル0）と b（ラベル1）を見分ける分類器の OOF AUC と、列ごとの gain・SHAP・KS。"""
    # カテゴリ列の水準を揃えるため、2群をつないでから特徴量行列を作る
    X = feature_matrix(pd.concat([a, b], ignore_index=True))
    if drop:
        X = X.drop(columns=[c for c in drop if c in X.columns])
    xa, xb = X.iloc[: len(a)], X.iloc[len(a):]
    y = np.r_[np.zeros(len(xa)), np.ones(len(xb))]
    groups = np.r_[a["race_date"].to_numpy(), b["race_date"].to_numpy()]
    cats = [c for c in X.columns if isinstance(X[c].dtype, pd.CategoricalDtype)]

    oof = np.zeros(len(X))
    gain = np.zeros(X.shape[1])
    shap_sum, shap_n = np.zeros(X.shape[1]), 0
    rng = np.random.default_rng(0)
    for tr, va in GroupKFold(N_FOLDS).split(X, y, groups):
        m = lgb.train(ADV_PARAMS, lgb.Dataset(X.iloc[tr], y[tr], categorical_feature=cats or "auto"), N_ROUNDS)
        oof[va] = m.predict(X.iloc[va])
        gain += m.feature_importance("gain")
        sv = rng.choice(va, min(len(va), SHAP_ROWS // N_FOLDS), replace=False)
        contrib = m.predict(X.iloc[sv], pred_contrib=True)[:, :-1]  # 最後の列は bias
        shap_sum += np.abs(contrib).sum(axis=0)
        shap_n += len(sv)
    imp = pd.DataFrame({"feature": X.columns, "gain": gain / gain.sum(), "shap": shap_sum / shap_n})
    imp = imp.merge(column_drift(xa, xb), on="feature", how="left").sort_values("shap", ascending=False)
    return {"auc": float(roc_auc_score(y, oof)), "n_a": len(xa), "n_b": len(xb),
            "races_a": int(a.race_id.nunique()), "races_b": int(b.race_id.nunique()), "importance": imp}


def load(path: str) -> pd.DataFrame:
    df = pd.read_parquet(path)
    df["race_date"] = pd.to_datetime(df["race_date"])
    return df


def run_periods(df: pd.DataFrame, out: Path) -> None:
    vm = load_config()["model"]["training"]["validation_months"]
    summary = []
    for ve in VALID_ENDS:
        b = compute_validation_boundaries(datetime.date.fromisoformat(ve), vm)
        vs, vend = pd.Timestamp(b["valid_start"]), pd.Timestamp(b["valid_end"])
        valid = df[(df.race_date >= vs) & (df.race_date <= vend)]
        train = df[df.race_date < vs]
        # 季節の違いを除くため、1年前の同じ時期とも比べる
        prev = df[(df.race_date >= vs - pd.DateOffset(years=1)) & (df.race_date <= vend - pd.DateOffset(years=1))]
        n = valid.race_id.nunique()
        for name, a in [("train_all", sample_races(train, n)), ("prev_year", prev)]:
            r = adversarial(a, valid)
            r["importance"].to_csv(out / f"av_{ve}_{name}.csv", index=False)
            row = {"valid_end": ve, "compare": name, "valid": f"{vs.date()}〜{vend.date()}", "auc": round(r["auc"], 4),
                   "rows_a": r["n_a"], "rows_b": r["n_b"], "races_a": r["races_a"], "races_b": r["races_b"],
                   "top5_shap": ", ".join(r["importance"].feature.head(5))}
            print(row, flush=True)
            summary.append(row)
    pd.DataFrame(summary).to_csv(out / "av_periods_summary.csv", index=False)


def run_rolling(df: pd.DataFrame, out: Path) -> None:
    """6か月窓（12月〜5月 / 6月〜11月）を、1年前の同じ窓と見分ける（季節の違いを除くため前年同期と比べる）。"""
    starts = pd.date_range("2016-12-01", "2026-06-01", freq="6MS")
    rows, imps = [], []
    for s1 in starts:
        s0 = s1 - pd.DateOffset(years=1)
        a = df[(df.race_date >= s0) & (df.race_date < s0 + pd.DateOffset(months=6))]
        b = df[(df.race_date >= s1) & (df.race_date < s1 + pd.DateOffset(months=6))]
        if a.empty or b.empty:
            continue
        r = adversarial(a, b)
        imp = r["importance"].head(30).assign(window_b=str(s1.date()))
        imps.append(imp)
        row = {"window_a": str(s0.date()), "window_b": str(s1.date()), "auc": round(r["auc"], 4),
               "races_a": r["races_a"], "races_b": r["races_b"], "top5_shap": ", ".join(r["importance"].feature.head(5))}
        print(row, flush=True)
        rows.append(row)
    pd.DataFrame(rows).to_csv(out / "av_rolling_summary.csv", index=False)
    pd.concat(imps).to_csv(out / "av_rolling_top30.csv", index=False)


def run_drop(df: pd.DataFrame, out: Path, ve: str, cols: list[str]) -> None:
    vm = load_config()["model"]["training"]["validation_months"]
    b = compute_validation_boundaries(datetime.date.fromisoformat(ve), vm)
    vs, vend = pd.Timestamp(b["valid_start"]), pd.Timestamp(b["valid_end"])
    valid = df[(df.race_date >= vs) & (df.race_date <= vend)]
    train = sample_races(df[df.race_date < vs], valid.race_id.nunique())
    r = adversarial(train, valid, drop=cols)
    print(json.dumps({"valid_end": ve, "dropped": len(cols), "auc": round(r["auc"], 4),
                      "top10_shap": list(r["importance"].feature.head(10))}, ensure_ascii=False), flush=True)
    r["importance"].to_csv(out / f"av_{ve}_drop{len(cols)}.csv", index=False)


def main() -> None:
    path, out, mode = sys.argv[1], Path(sys.argv[2]), sys.argv[3]
    out.mkdir(parents=True, exist_ok=True)
    df = load(path)
    if mode == "periods":
        run_periods(df, out)
    elif mode == "rolling":
        run_rolling(df, out)
    elif mode == "drop":
        run_drop(df, out, sys.argv[4], sys.argv[5].split(","))
    else:
        raise SystemExit(f"unknown mode: {mode}")


if __name__ == "__main__":
    main()
