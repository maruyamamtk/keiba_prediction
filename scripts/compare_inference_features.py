"""推論時の特徴量と学習データ（features.training_data）のずれを調べる（Issue #488）。

1. scores: 本番が保存した pred_score（predictions.daily_predictions）と、同じモデルを training_data の同じ行に
   当てたスコアを比べる。特徴量が同じならスコアは一致する。
2. columns: 指定日について本番の推論パス（entity_te_daily を使う軽量クエリ）を今のデータで再実行し、
   training_data と列ごとに突き合わせる（一致しない行の割合・平均絶対差）。

usage:
  .venv/bin/python scripts/compare_inference_features.py <training_data.parquet> <出力フォルダ> <model.txt> scores <開始日>
  .venv/bin/python scripts/compare_inference_features.py <training_data.parquet> <出力フォルダ> <model.txt> columns <日付1,日付2,...>
  .venv/bin/python scripts/compare_inference_features.py <training_data.parquet> <出力フォルダ> <model.txt> skew <開始日>,<終了日>
3. skew: 推論時に定数になる列（INFERENCE_CONSTANTS）を学習データでその定数に置き換え、精度の変化を測る。
model.txt と同じフォルダに .meta.json を置く（gs://<PROJECT>-keiba-models/lgbm_ranker_multi/20260927/ から取得）。
"""
from __future__ import annotations

import sys
from pathlib import Path

import db_dtypes  # noqa: F401
import numpy as np
import pandas as pd
from google.cloud import bigquery

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.ml.features.feature_pipeline import FeaturePipeline  # noqa: E402
from src.models.lgbm_ranker_multi import LGBMRankerMulti  # noqa: E402
from src.models.train import build_feature_matrix, load_config  # noqa: E402

P = "keiba-prediction-1768734113"
KEY = ["race_id", "horse_id"]
# 推論パス（1日分だけの軽量クエリ）では「前日までの行」を参照するウィンドウ関数が空になり、補完値の定数になる列
INFERENCE_CONSTANTS = {
    "finish_time_normalized": 0.0, "last_3f_normalized": 0.0, "course_pace_score": 2.5,
    "gate_style_advantage_score": 0.0, "gate_style_advantage_flag": None, "gate_style_course_te": 0.22,
}


def score(df: pd.DataFrame, ranker: LGBMRankerMulti) -> np.ndarray:
    dc = load_config()["data"]
    return ranker.predict(build_feature_matrix(df, dc["exclude_columns"], dc.get("categorical_columns", [])))


def compare_scores(td: pd.DataFrame, ranker: LGBMRankerMulti, start: str, out: Path) -> None:
    prod = bigquery.Client(project=P).query(f"""
        SELECT race_date, race_id, horse_id, pred_score, rank_in_race
        FROM `{P}.predictions.daily_predictions` WHERE race_date >= DATE('{start}')""").to_dataframe()
    prod["race_date"] = pd.to_datetime(prod["race_date"])
    rows = td[td.race_date.isin(prod.race_date.unique())].copy()
    rows["score_td"] = score(rows, ranker)
    m = prod.merge(rows[KEY + ["score_td", "finish_position"]], on=KEY, how="inner")
    m["abs_diff"] = (m.pred_score - m.score_td).abs()
    m["rank_td"] = m.groupby("race_id").score_td.rank(ascending=False, method="min")
    m["rank_prod"] = m.groupby("race_id").pred_score.rank(ascending=False, method="min")
    m.to_csv(out / "inference_scores.csv", index=False)
    top_prod = m[m.rank_prod == 1].set_index("race_id").horse_id
    top_td = m[m.rank_td == 1].set_index("race_id").horse_id
    common = top_prod.index.intersection(top_td.index)
    by_day = m.groupby(m.race_date.dt.date).agg(
        rows=("abs_diff", "size"), mean_abs=("abs_diff", "mean"), max_abs=("abs_diff", "max"),
        exact=("abs_diff", lambda s: float((s < 1e-6).mean())),
        corr=("pred_score", lambda s: float(np.corrcoef(s, m.loc[s.index, "score_td"])[0, 1])))
    print(by_day.round(4).to_string())
    print(f"rows prod={len(prod)} matched={len(m)} / 本命一致 {float((top_prod[common] == top_td[common]).mean()):.4f} "
          f"({len(common)} races) / 完全一致 {float((m.abs_diff < 1e-6).mean()):.4f}")
    by_day.to_csv(out / "inference_scores_by_day.csv")


def fetch_inference_rows(dates: list[str], out: Path) -> None:
    """推論パスの軽量クエリを日付ごとに実行し、out/inference_<日付>.parquet に保存する（保存済みなら飛ばす）。"""
    pipe, client = FeaturePipeline(P), bigquery.Client(project=P)
    for d in dates:
        f = out / f"inference_{d}.parquet"
        if f.exists():
            continue
        job = client.query(pipe.generate_predict_query(d))
        job.result(timeout=1800)
        df = client.list_rows(job.destination).to_dataframe(create_bqstorage_client=True)
        df["race_date"] = pd.to_datetime(df["race_date"])
        df[df.race_date == pd.Timestamp(d)].to_parquet(f)
        print(d, "inference rows", int((df.race_date == pd.Timestamp(d)).sum()), flush=True)


def _mean(s: pd.Series) -> float:
    """全欠損の nullable 列でも落ちない平均。数値でなければ NaN。"""
    if not pd.api.types.is_numeric_dtype(s):
        return np.nan
    v = s.astype("Float64").mean()
    return float(v) if pd.notna(v) else np.nan


def compare_columns(td: pd.DataFrame, dates: list[str], out: Path, ranker: LGBMRankerMulti) -> None:
    rows = []
    for d in dates:
        inf = pd.read_parquet(out / f"inference_{d}.parquet")
        inf = inf[inf.race_date == pd.Timestamp(d)].drop_duplicates(KEY)
        tr = td[td.race_date == pd.Timestamp(d)].drop_duplicates(KEY)
        m = tr.merge(inf, on=KEY, suffixes=("_td", "_inf"))
        print(d, "training_data", len(tr), "inference", len(inf), "matched", len(m), flush=True)
        s_td, s_inf = score(tr.set_index(KEY).loc[m.set_index(KEY).index].reset_index(), ranker), score(
            inf.set_index(KEY).loc[m.set_index(KEY).index].reset_index(), ranker)
        print(f"  再実行した推論パスとのスコア差 mean_abs={np.abs(s_td - s_inf).mean():.5f}", flush=True)
        for c in tr.columns:
            if c in KEY or c + "_inf" not in m.columns:
                continue
            a, b = m[c + "_td"], m[c + "_inf"]
            both_na = a.isna() & b.isna()
            if pd.api.types.is_numeric_dtype(a) and pd.api.types.is_numeric_dtype(b):
                diff = (a.astype("Float64") - b.astype("Float64")).abs().astype(float)
                neq = ~both_na & ~(diff <= 1e-6)
                mad = float(diff.mean()) if diff.notna().any() else np.nan
            else:
                neq = ~both_na & (a.astype(str) != b.astype(str))
                mad = np.nan
            rows.append({"date": d, "feature": c, "neq_rate": float(neq.mean()), "mean_abs_diff": mad,
                         "null_td": float(a.isna().mean()), "null_inf": float(b.isna().mean()),
                         "mean_td": _mean(a), "mean_inf": _mean(b)})
        only = sorted(set(tr.columns) ^ set(inf.columns))
        if only:
            print("  片方にしかない列:", only, flush=True)
    res = pd.DataFrame(rows)
    res.to_csv(out / "inference_columns.csv", index=False)
    agg = res.groupby("feature").agg(neq_rate=("neq_rate", "mean"), mean_abs_diff=("mean_abs_diff", "mean"),
                                     null_td=("null_td", "mean"), null_inf=("null_inf", "mean"))
    agg = agg[agg.neq_rate > 0].sort_values("neq_rate", ascending=False)
    print(f"一致しない列: {len(agg)} / {res.feature.nunique()}")
    print(agg.head(60).round(4).to_string())


def measure_skew(td: pd.DataFrame, ranker: LGBMRankerMulti, start: str, end: str, out: Path) -> None:
    from src.models.train import evaluate_predictions
    rows = td[(td.race_date >= pd.Timestamp(start)) & (td.race_date <= pd.Timestamp(end))]
    rows = rows.sort_values(["race_date", "race_id", "horse_number"]).reset_index(drop=True)
    groups = rows.groupby("race_id", sort=False).size().tolist()
    fp = rows["finish_position"].fillna(0).values.astype(int)
    res = []
    variants = {"学習データのまま": {}, "推論時の定数に置換（6列）": INFERENCE_CONSTANTS}
    variants |= {f"{c} のみ置換": {c: v} for c, v in INFERENCE_CONSTANTS.items()}
    for name, repl in variants.items():
        x = rows.copy()
        for c, v in repl.items():
            x[c] = np.nan if v is None else v
        m = evaluate_predictions(fp, score(x, ranker), groups)
        res.append({"variant": name, **{k: round(v, 5) for k, v in m.items()}})
        print(res[-1], flush=True)
    pd.DataFrame(res).to_csv(out / f"inference_skew_{start}_{end}.csv", index=False)


def main() -> None:
    path, out, model_path, mode, arg = sys.argv[1], Path(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5]
    out.mkdir(parents=True, exist_ok=True)
    if mode == "columns":
        fetch_inference_rows(arg.split(","), out)  # 重い学習データを読む前に BigQuery から取得しておく
    td = pd.read_parquet(path)
    td["race_date"] = pd.to_datetime(td["race_date"])
    ranker = LGBMRankerMulti()
    ranker.load(model_path)
    if mode == "scores":
        compare_scores(td, ranker, arg, out)
    elif mode == "columns":
        compare_columns(td, arg.split(","), out, ranker)
    elif mode == "skew":
        measure_skew(td, ranker, *arg.split(","), out)
    else:
        raise SystemExit(f"unknown mode: {mode}")


if __name__ == "__main__":
    main()
