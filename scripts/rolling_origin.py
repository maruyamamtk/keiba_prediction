"""時点ごとにモデルを作り直し、学習に使っていない予測を約2年分つくる（Issue #532）。

各時点 c（2024-01-01 から3か月ごと）について:
  1. c の3か月前までのデータで学習する（本番 20260927 のパラメータ・木の数 227 で固定。早期終了なし）
  2. c の直前3か月（学習に使っていない）を予測し、アイソトニック校正器をフィットする（過去だけで校正）
  3. c から3か月を予測し、校正した複勝率を出す
つないだ予測は、#512 と同じ形のキャッシュ（preds / place_odds / combo_odds / payouts）にして walk_forward.py で使う。

usage:
  .venv/bin/python scripts/rolling_origin.py fetch <out>     # training_data（着順つき）を取得
  .venv/bin/python scripts/rolling_origin.py train <out>     # 12時点の学習・校正・予測
  .venv/bin/python scripts/rolling_origin.py market <out>    # オッズ・払戻（JRDB の前日オッズを含む）
  .venv/bin/python scripts/rolling_origin.py eval <out>      # 時点ごとの精度（上位5頭の並びの正確さ・市場比）
"""

import gc
import json
import sys
from pathlib import Path

import db_dtypes  # noqa: F401  BQ の dbdate 型を parquet から読むため
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

PROJECT = "keiba-prediction-1768734113"
META = Path.home() / ".cache/keiba_prediction/issue512/lgbm_ranker_multi_20260927.meta.json"
CUTOFFS = pd.date_range("2024-01-01", "2026-10-01", freq="3MS")
END = pd.Timestamp("2026-11-30")


def run_fetch(out: Path) -> None:
    from src.models.train import fetch_training_data

    out.mkdir(parents=True, exist_ok=True)
    df = fetch_training_data(PROJECT, "features", "training_data")
    df.to_parquet(out / "training_data.parquet", index=False)
    print(len(df), df.shape[1], df["race_date"].min(), df["race_date"].max(), flush=True)


def run_train(out: Path) -> None:
    import lightgbm as lgb

    from src.models.calibration import apply_isotonic_calibration, fit_calibration_isotonic
    from src.models.lgbm_ranker_multi import JRA_PRIZE_WEIGHTS, LGBMRankerMultiConfig
    from src.models.train import build_feature_matrix, load_config

    meta = json.load(open(META))
    params = {**LGBMRankerMultiConfig().params, **meta["params"]}
    rounds = int(meta["best_iteration"])
    dc = load_config()["data"]
    df = pd.read_parquet(out / "training_data.parquet")
    df["race_date"] = pd.to_datetime(df["race_date"])
    df = df.sort_values(["race_date", "race_id", "horse_number"]).reset_index(drop=True)
    cats = [c for c in dc.get("categorical_columns", [])]
    X = build_feature_matrix(df, dc["exclude_columns"], cats).reset_index(drop=True)
    cats = [c for c in cats if c in X.columns]
    keep = df[["race_id", "race_date", "horse_id", "horse_number", "finish_position"]].copy()
    del df
    gc.collect()
    pos = keep["finish_position"].fillna(0).astype(int).to_numpy()
    y = np.array([JRA_PRIZE_WEIGHTS.get(int(p), 0) for p in pos], dtype=int)
    frames, log = [], []
    for c in CUTOFFS:
        cal_start = c - pd.DateOffset(months=3)
        nxt = min(c + pd.DateOffset(months=3), END + pd.Timedelta(days=1))
        tr = (keep["race_date"] < cal_start).to_numpy()
        ca = ((keep["race_date"] >= cal_start) & (keep["race_date"] < c)).to_numpy()
        te = ((keep["race_date"] >= c) & (keep["race_date"] < nxt)).to_numpy()
        groups = keep.loc[tr].groupby("race_id", sort=False).size().tolist()
        ds = lgb.Dataset(X.loc[tr], label=y[tr], group=groups, categorical_feature=cats or "auto")
        booster = lgb.train(params, ds, num_boost_round=rounds)
        cal_df = keep.loc[ca, ["race_id"]].assign(pred_score=booster.predict(X.loc[ca]),
                                                  is_place=((pos[ca] >= 1) & (pos[ca] <= 3)).astype(int))
        cal_df = cal_df[pos[ca] > 0]
        calib = fit_calibration_isotonic(cal_df, label_col="is_place", score_col="pred_score")
        t = keep.loc[te].copy()
        t["pred_score"] = booster.predict(X.loc[te])
        t["p_prop"] = apply_isotonic_calibration(t[["race_id", "pred_score"]], calib)["win_place_prob"].to_numpy()
        t["cutoff"] = c.date().isoformat()
        frames.append(t)
        log.append({"cutoff": c.date().isoformat(), "train_rows": int(tr.sum()), "cal_rows": int(ca.sum()),
                    "test_rows": int(te.sum()), "test_races": int(t["race_id"].nunique())})
        print(log[-1], flush=True)
        del booster, ds
        gc.collect()
    p = pd.concat(frames, ignore_index=True)
    p["race_id"] = p["race_id"].astype(str)
    p.to_parquet(out / "preds.parquet", index=False)
    pd.DataFrame(log).to_csv(out / "cutoffs.csv", index=False)


def run_market(out: Path) -> None:
    import datetime

    from run_backtest import _fetch_all_payouts, fetch_combo_odds, fetch_place_odds

    p = pd.read_parquet(out / "preds.parquet")
    race_ids = p["race_id"].astype(str).unique().tolist()
    fetch_place_odds(PROJECT, race_ids).to_parquet(out / "place_odds.parquet", index=False)
    combo = fetch_combo_odds(PROJECT, race_ids)
    combo = combo[combo["bet_type"].isin(["wide", "umaren"])]
    combo.to_parquet(out / "combo_odds.parquet", index=False)
    _fetch_all_payouts(PROJECT, datetime.date(2024, 1, 1), END.date()).to_parquet(out / "payouts.parquet",
                                                                                  index=False)
    print("market saved", len(race_ids), flush=True)


def run_jrdb(out: Path) -> None:
    """2026-05 以降のレースで、JRDB の基準オッズだけのキャッシュ（jrdb26）と、今のキャッシュの同じレース（nk26）を作る。
    同じレース・同じ予測で、オッズの時点の違いが回収率にどれだけ効くかを比べるため"""
    from google.cloud import bigquery

    p = pd.read_parquet(out / "preds.parquet")
    p = p[pd.to_datetime(p["race_date"]) >= "2026-05-01"]
    ids = sorted(p["race_id"].astype(str).unique())
    q = ", ".join(f"'{r}'" for r in ids)
    bq = bigquery.Client(project=PROJECT)
    odds = bq.query(f"""
        SELECT race_id, horse_number,
               MAX(CASE WHEN odds_type = 'place' THEN odds_value END) AS place_odds,
               MAX(CASE WHEN odds_type = 'win' THEN odds_value END) AS win_odds
        FROM (SELECT race_id, horse_number, odds_type, odds_value,
                     ROW_NUMBER() OVER (PARTITION BY race_id, horse_number, odds_type
                                        ORDER BY odds_timestamp DESC) AS rn
              FROM `{PROJECT}.raw.odds` WHERE odds_type IN ('place', 'win') AND race_id IN ({q}))
        WHERE rn = 1 GROUP BY race_id, horse_number""").to_dataframe()
    combo = bq.query(f"""
        SELECT race_id, bet_type, horse_number_1, horse_number_2, horse_number_3, odds_value
        FROM `{PROJECT}.raw.combo_odds` WHERE bet_type IN ('wide', 'umaren') AND race_id IN ({q})""").to_dataframe()
    for name, (o, c) in {"jrdb26": (odds, combo),
                         "nk26": (pd.read_parquet(out / "place_odds.parquet"),
                                  pd.read_parquet(out / "combo_odds.parquet"))}.items():
        d = out / name
        d.mkdir(parents=True, exist_ok=True)
        for x in (o, c):
            x["race_id"] = x["race_id"].astype(str)
        common = set(ids) & set(odds["race_id"].astype(str)) & set(combo["race_id"].astype(str))
        p[p["race_id"].astype(str).isin(common)].to_parquet(d / "preds.parquet", index=False)
        o[o["race_id"].isin(common)].to_parquet(d / "place_odds.parquet", index=False)
        c[c["race_id"].isin(common)].to_parquet(d / "combo_odds.parquet", index=False)
        pay = pd.read_parquet(out / "payouts.parquet")
        pay[pay["race_id"].astype(str).isin(common)].to_parquet(d / "payouts.parquet", index=False)
        print(name, "races", len(common), flush=True)


def _ndcg5(pos: np.ndarray, score: np.ndarray) -> float:
    from src.models.lgbm_ranker_multi import JRA_PRIZE_WEIGHTS

    gain = np.array([JRA_PRIZE_WEIGHTS.get(int(x), 0) for x in pos], dtype=float)
    order = np.argsort(-score)[:5]
    ideal = np.sort(gain)[::-1][:5]
    disc = 1 / np.log2(np.arange(2, 7))
    # 本番の評価（LightGBM の ndcg・label_gain = ラベルの値そのもの）と同じく、利得は重みをそのまま使う
    dcg = (gain[order] * disc[:len(order)]).sum()
    idcg = (ideal * disc[:len(ideal)]).sum()
    return dcg / idcg if idcg > 0 else np.nan


def run_eval(out: Path) -> None:
    p = pd.read_parquet(out / "preds.parquet")
    o = pd.read_parquet(out / "place_odds.parquet")
    o["race_id"] = o["race_id"].astype(str)
    p = p.merge(o[["race_id", "horse_number", "win_odds"]], on=["race_id", "horse_number"], how="left")
    p = p[p["finish_position"].fillna(0) > 0]
    rows = []
    for c, g in p.groupby("cutoff"):
        m, k = [], []
        for _, r in g.groupby("race_id"):
            pos = r["finish_position"].to_numpy()
            m.append(_ndcg5(pos, r["pred_score"].to_numpy()))
            if r["win_odds"].notna().all():
                k.append(_ndcg5(pos, -r["win_odds"].to_numpy()))
        rows.append({"cutoff": c, "races": g["race_id"].nunique(), "ndcg5_model": np.nanmean(m),
                     "ndcg5_market": np.nanmean(k) if k else np.nan, "odds_coverage": len(k) / len(m)})
    e = pd.DataFrame(rows)
    e["vs_market"] = e["ndcg5_model"] - e["ndcg5_market"]
    e.to_csv(out / "accuracy.csv", index=False)
    print(e.round(4).to_string(index=False), flush=True)


def main() -> None:
    cmd, out = sys.argv[1], Path(sys.argv[2])
    out.mkdir(parents=True, exist_ok=True)
    {"fetch": run_fetch, "train": run_train, "market": run_market, "eval": run_eval, "jrdb": run_jrdb}[cmd](out)


if __name__ == "__main__":
    main()
