"""戦略パラメータを「近傍の中央値」で選ぶ（Issue #521）。

Optuna で回収率が最大の1点を選ぶと、最適化期間に過剰適合してホールドアウトで崩れる（#521 で確認）。
固定グリッドの全点を最適化期間で回し、各点の周り（期待値の閾値 ±1段・確率の下限 ±1段・候補頭数 ±1）の
回収率の中央値が最も高い点を選ぶ。賭け数の下限を満たす点だけを候補にする。

データは SRC のキャッシュ（`reoptimize_check.py fetch` か #512 のもの）。SPLIT 以降がホールドアウト。

usage:
  SRC=<cache> SPLIT=<日付> .venv/bin/python scripts/robust_grid.py <out> [--harville] [--min-bets 300] [--workers 6]
"""

import argparse
import sys
from itertools import product
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from role_strategy_ab import BUDGET, SPLIT, _load  # noqa: E402

ERS = [round(1.3 + 0.1 * i, 2) for i in range(10)]   # 1.3〜2.2
MPS = [round(0.18 + 0.02 * i, 2) for i in range(7)]  # 0.18〜0.30
TNS = [3, 4, 5, 6]
ENABLED = ["place", "wide", "umaren"]


def task(er: float, use_harville: bool) -> pd.DataFrame:
    from src.backtest.strategy_optimizer import StrategyOptimizer

    p, combo, payouts = _load()
    combo = combo[combo["bet_type"].isin(ENABLED)].reset_index(drop=True)
    combo["race_id"] = combo["race_id"].astype("category")
    opt = StrategyOptimizer(predictions_df=p, payouts_df=payouts, combo_odds_df=combo, budget_per_race=BUDGET,
                            enabled_bet_types=ENABLED, use_harville=use_harville)
    rows = []
    for mp, tn in product(MPS, TNS):
        hist, _ = opt._run_simulation(expected_return_threshold=er, min_prob_threshold=mp, prob_weight_r=1.0,
                                      top_n=tn, max_wide_odds=None, gamma=1.0, min_bet_amount=100)
        if len(hist) == 0:
            continue
        hist = hist.assign(period=np.where(pd.to_datetime(hist["race_date"]) >= pd.Timestamp(SPLIT),
                                           "holdout", "search"))
        for period, x in hist.groupby("period"):
            g = x.groupby("race_id").agg(s=("bet_amount", "sum"), r=("return_amount", "sum"),
                                         d=("race_date", "first")).sort_values("d")
            pnl = np.cumsum(g["r"].to_numpy() - g["s"].to_numpy())
            dd = float((np.maximum.accumulate(np.concatenate([[0], pnl]))[1:] - pnl).max())
            rows.append({"er": er, "mp": mp, "top_n": tn, "period": period, "bets": len(x), "races": len(g),
                         "stake": g["s"].sum(), "ret": g["r"].sum(), "roi": g["r"].sum() / g["s"].sum() * 100,
                         "max_dd_yen": dd})
    return pd.DataFrame(rows)


def smooth(grid: pd.DataFrame, period: str) -> pd.DataFrame:
    """各点の近傍（自分を含む er ±1段 × mp ±1段 × top_n ±1 の最大27点）の回収率の中央値"""
    g = grid[grid["period"] == period].set_index(["er", "mp", "top_n"])
    out = []
    for (er, mp, tn), r in g.iterrows():
        i, j = ERS.index(er), MPS.index(mp)
        keys = [(ERS[a], MPS[b], t) for a in range(max(0, i - 1), min(len(ERS), i + 2))
                for b in range(max(0, j - 1), min(len(MPS), j + 2)) for t in (tn - 1, tn, tn + 1)]
        vals = [g.loc[k, "roi"] for k in keys if k in g.index]
        out.append({"er": er, "mp": mp, "top_n": tn, "smooth": float(np.median(vals)), "n_nb": len(vals)})
    return pd.DataFrame(out)


def main() -> None:
    from concurrent.futures import ProcessPoolExecutor

    ap = argparse.ArgumentParser()
    ap.add_argument("out")
    ap.add_argument("--harville", action="store_true")
    ap.add_argument("--min-bets", type=int, default=300)
    ap.add_argument("--workers", type=int, default=6)
    a = ap.parse_args()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    with ProcessPoolExecutor(max_workers=a.workers) as ex:
        grid = pd.concat(list(ex.map(task, ERS, [a.harville] * len(ERS))), ignore_index=True)
    grid.to_csv(out / "grid.csv", index=False)
    sm = smooth(grid, "search").merge(
        grid[grid["period"] == "search"][["er", "mp", "top_n", "roi", "bets", "races"]], on=["er", "mp", "top_n"])
    hold = grid[grid["period"] == "holdout"][["er", "mp", "top_n", "roi", "bets", "races", "max_dd_yen"]]
    sm = sm.merge(hold, on=["er", "mp", "top_n"], how="left", suffixes=("", "_hold"))
    sm = sm.merge(smooth(grid, "holdout").rename(columns={"smooth": "smooth_hold"})[["er", "mp", "top_n",
                                                                                   "smooth_hold"]],
                  on=["er", "mp", "top_n"], how="left")
    sm.to_csv(out / "smoothed.csv", index=False)
    elig = sm[sm["bets"] >= a.min_bets].sort_values("smooth", ascending=False)
    pd.set_option("display.width", 250)
    print("近傍の中央値（探索）の上位:")
    print(elig.head(10).round(2).to_string(index=False))
    best = elig.iloc[0]
    print("\n選んだ点:", best[["er", "mp", "top_n"]].to_dict())
    print(f"  探索 roi={best['roi']:.1f}（近傍 {best['smooth']:.1f}）bets={best['bets']:.0f} races={best['races']:.0f}")
    print(f"  ホールドアウト roi={best['roi_hold']:.1f}（近傍 {best['smooth_hold']:.1f}）bets={best['bets_hold']:.0f} "
          f"races={best['races_hold']:.0f} max_dd={best['max_dd_yen']:.0f}")
    raw = sm[sm["bets"] >= a.min_bets].sort_values("roi", ascending=False).iloc[0]
    print(f"参考: 探索の1点最大 {raw[['er', 'mp', 'top_n']].to_dict()} 探索 {raw['roi']:.1f} → ホールドアウト "
          f"{raw['roi_hold']:.1f}")
    print(f"全点のホールドアウト中央値: {sm['roi_hold'].median():.1f}")


if __name__ == "__main__":
    main()
