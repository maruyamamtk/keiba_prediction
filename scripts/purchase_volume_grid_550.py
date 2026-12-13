"""
Issue #550: 回収率と購入数のグリッド（直近期間・本番相当の直前オッズ）

確率の構成（#549 のアンサンブルを含む）:
  p0927: 20260927 単体 / p1207: 20261207 単体 / p_ens: 2本の平均 /
  p_min: 2本の小さい方（モデルの意見が割れた馬ほど期待値を低く見積もる＝確信度で閾値を変える案）
期間は 2026-07-18〜12-06（1207 の学習期間 〜07-12 を除く）。選択 07-18〜10-15 / ホールドアウト 10-16〜12-06。

レースごと・券種ごとの賭け金と払戻を保存する（精算は raw.payouts の確定払戻・1レース 2,000円）。

usage: .venv/bin/python scripts/purchase_volume_grid_550.py [--workers 6]
出力: ~/.cache/keiba_prediction/issue550/grid_recent.parquet
"""

import argparse
import sys
from itertools import product
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

SRC = Path.home() / ".cache/keiba_prediction/issue550/recent"
OUT = Path.home() / ".cache/keiba_prediction/issue550"
START = "2026-07-18"
SPLIT = "2026-10-16"
BUDGET = 2000
VARIANTS = ("p0927", "p1207", "p_ens", "p_min")
ERS = [1.2, 1.3, 1.4, 1.5, 1.6, 1.7, 1.8, 1.8826, 1.9, 2.0, 2.1, 2.2]
MPS = [0.16, 0.19, 0.22, 0.2472, 0.28, 0.31, 0.34, 0.37]
TNS = [3, 4, 5, 6]
ENABLED = ["place", "wide", "umaren"]


def load(variant: str):
    p = pd.read_parquet(SRC / "preds.parquet")
    p = p[p.race_date >= START].copy()
    p["race_id"] = p["race_id"].astype(str)
    p["p_min"] = np.minimum(p["p0927"], p["p1207"])
    odds = pd.read_parquet(SRC / "place_odds.parquet")
    odds["race_id"] = odds["race_id"].astype(str)
    combo = pd.read_parquet(SRC / "combo_odds.parquet")
    combo["race_id"] = combo["race_id"].astype(str)
    combo = combo[combo.bet_type.isin(["wide", "umaren"]) & combo.race_id.isin(set(p.race_id))].reset_index(drop=True)
    combo["race_id"] = combo["race_id"].astype("category")
    payouts = pd.read_parquet(SRC / "payouts.parquet")
    payouts["race_id"] = payouts["race_id"].astype(str)
    d = p.assign(win_place_prob=p[variant]).merge(odds, on=["race_id", "horse_number"], how="left")
    return d, combo, payouts


def task(args: tuple[str, float]) -> pd.DataFrame:
    from src.backtest.strategy_optimizer import StrategyOptimizer

    variant, er = args
    d, combo, payouts = load(variant)
    opt = StrategyOptimizer(predictions_df=d, payouts_df=payouts, combo_odds_df=combo, budget_per_race=BUDGET,
                            enabled_bet_types=ENABLED, use_harville=False)
    frames = []
    for mp, tn in product(MPS, TNS):
        hist, _ = opt._run_simulation(expected_return_threshold=er, min_prob_threshold=mp, prob_weight_r=1.0,
                                      top_n=tn, max_wide_odds=None, gamma=1.0, min_bet_amount=100)
        if len(hist) == 0:
            continue
        g = (hist.groupby(["race_id", "bet_type"])
             .agg(race_date=("race_date", "first"), stake=("bet_amount", "sum"), ret=("return_amount", "sum"),
                  bets=("bet_amount", "size"), odds_mean=("odds", "mean"))
             .reset_index())
        frames.append(g.assign(variant=variant, er=er, mp=mp, top_n=tn))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def main() -> None:
    from concurrent.futures import ProcessPoolExecutor

    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=6)
    a = ap.parse_args()
    jobs = list(product(VARIANTS, ERS))
    with ProcessPoolExecutor(a.workers) as ex:
        frames = [f for f in ex.map(task, jobs) if len(f)]
    out = pd.concat(frames, ignore_index=True)
    out["race_date"] = pd.to_datetime(out["race_date"])
    out["period"] = np.where(out.race_date >= SPLIT, "holdout", "search")
    out.to_parquet(OUT / "grid_recent.parquet", index=False)
    print("saved", len(out), flush=True)


if __name__ == "__main__":
    main()
