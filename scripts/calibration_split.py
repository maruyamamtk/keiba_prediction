"""校正器のフィット期間と、戦略の数値を選ぶ期間を分けた確率を作る（Issue #531）。

旧モデル 20260927 の校正器は 2026-05-02〜07-30 でフィットされていて、戦略の数値を選ぶ期間と重なる。
重ならない校正の確率を2通り作り、#512 と同じ形のキャッシュに保存する（walk_forward.py でそのまま使える）。

  prior4  : 各月の確率を、その月より前の4か月の結果だけでフィットした校正器で出す（2026-01〜04 の予測も使う）
  crossfit: 奇数月と偶数月に分け、相手側の月でフィットした校正器を当てる

再正規化は本番の旧校正器と同じ比例配分（renorm キーなし）にそろえる。

usage:
  .venv/bin/python scripts/calibration_split.py prior-preds <out>   # 2026-01〜04 の予測（BigQuery の training_data）
  .venv/bin/python scripts/calibration_split.py build <out>         # prior4 / crossfit のキャッシュを作る
"""

import os
import shutil
import sys
from pathlib import Path

import db_dtypes  # noqa: F401  BQ の dbdate 型を parquet から読むため
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

PROJECT = "keiba-prediction-1768734113"
SRC = Path(os.environ.get("SRC", str(Path.home() / ".cache/keiba_prediction/issue512")))
MODEL = SRC / "lgbm_ranker_multi_20260927.txt"
PRIOR_START, PRIOR_END = "2026-01-01", "2026-05-01"


def run_prior_preds(out: Path) -> None:
    import datetime

    from src.models.lgbm_ranker_multi import LGBMRankerMulti
    from src.models.train import build_feature_matrix, load_config

    sys.path.insert(0, str(ROOT / "scripts"))
    from run_backtest import fetch_historical_features, fetch_historical_results

    out.mkdir(parents=True, exist_ok=True)
    td = fetch_historical_features(project_id=PROJECT, dataset="features", table="training_data",
                                   start_date=datetime.date.fromisoformat(PRIOR_START),
                                   end_date=datetime.date.fromisoformat(PRIOR_END))
    ranker = LGBMRankerMulti()
    ranker.load(str(MODEL))
    cfg = load_config()["data"]
    X = build_feature_matrix(td, exclude_columns=cfg["exclude_columns"],
                             categorical_columns=cfg.get("categorical_columns", []))
    pred = td[["race_id", "race_date", "horse_id", "horse_number"]].copy()
    pred["pred_score"] = ranker.predict(X)
    res = fetch_historical_results(PROJECT, datetime.date.fromisoformat(PRIOR_START),
                                   datetime.date.fromisoformat(PRIOR_END))
    pred = pred.merge(res[["race_id", "horse_id", "finish_position"]], on=["race_id", "horse_id"], how="left")
    pred["race_id"] = pred["race_id"].astype(str)
    pred.to_parquet(out / "prior_preds.parquet", index=False)
    print("prior preds", len(pred), pred["race_id"].nunique(), flush=True)


def _label(d: pd.DataFrame) -> pd.DataFrame:
    d = d[d["finish_position"].fillna(0) > 0].copy()
    d["is_place"] = (d["finish_position"] <= 3).astype(int)
    d["month"] = pd.to_datetime(d["race_date"]).dt.to_period("M").astype(str)
    return d


def _calibrate(fit_df: pd.DataFrame, apply_df: pd.DataFrame) -> np.ndarray:
    from src.models.calibration import apply_isotonic_calibration, fit_calibration_isotonic

    cal = fit_calibration_isotonic(fit_df, label_col="is_place", score_col="pred_score")
    cal.pop("renorm", None)  # 本番の旧校正器と同じ比例配分にそろえる
    return apply_isotonic_calibration(apply_df, cal)["win_place_prob"].to_numpy()


def build(out: Path) -> None:
    cache = _label(pd.read_parquet(SRC / "preds.parquet").assign(race_id=lambda x: x["race_id"].astype(str)))
    prior = _label(pd.read_parquet(out / "prior_preds.parquet"))
    allp = pd.concat([prior, cache], ignore_index=True)
    months = sorted(cache["month"].unique())
    versions = {"prior4": [], "crossfit": []}
    for m in months:
        target = cache[cache["month"] == m]
        all_months = sorted(allp["month"].unique())
        k = all_months.index(m)
        fit = allp[allp["month"].isin(all_months[max(0, k - 4):k])]
        versions["prior4"].append(target.assign(p_prop=_calibrate(fit, target)))
        parity = int(m[-2:]) % 2
        other = cache[cache["month"].map(lambda x: int(x[-2:]) % 2 != parity)]
        versions["crossfit"].append(target.assign(p_prop=_calibrate(other, target)))
    for name, parts in versions.items():
        d = out / name
        d.mkdir(parents=True, exist_ok=True)
        p = pd.concat(parts, ignore_index=True)
        orig = pd.read_parquet(SRC / "preds.parquet").assign(race_id=lambda x: x["race_id"].astype(str))
        # 取消・除外の馬も元の行として残す（p_prop は校正した値で置き換え、出走していない馬は元の値のまま）
        keep = orig.drop(columns=["p_prop"]).merge(p[["race_id", "horse_number", "p_prop"]],
                                                   on=["race_id", "horse_number"], how="left")
        keep["p_prop"] = keep["p_prop"].fillna(orig["p_prop"])
        keep.to_parquet(d / "preds.parquet", index=False)
        for f in ("place_odds.parquet", "combo_odds.parquet", "payouts.parquet"):
            shutil.copy(SRC / f, d / f)
        diff = (keep["p_prop"] - orig["p_prop"]).abs()
        print(name, "rows", len(keep), "mean |diff| vs 本番の校正", round(float(diff.mean()), 4), flush=True)
    # 校正の当てはまり（月ごとの平均予測と実際）
    rows = []
    for name in ("orig", "prior4", "crossfit"):
        p = pd.read_parquet((SRC if name == "orig" else out / name) / "preds.parquet")
        p = _label(p.assign(race_id=p["race_id"].astype(str)))
        for m, g in p.groupby("month"):
            top = g[g["p_prop"] >= 0.3]
            rows.append({"version": name, "month": m, "brier": float(((g["p_prop"] - g["is_place"]) ** 2).mean()),
                         "pred_top": float(top["p_prop"].mean()), "act_top": float(top["is_place"].mean()),
                         "n_top": len(top)})
    r = pd.DataFrame(rows)
    r.to_csv(out / "calibration_fit.csv", index=False)
    pd.set_option("display.width", 200)
    print(r.round(4).to_string(index=False), flush=True)


def main() -> None:
    cmd, out = sys.argv[1], Path(sys.argv[2])
    if cmd == "prior-preds":
        run_prior_preds(out)
    elif cmd == "build":
        build(out)
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
