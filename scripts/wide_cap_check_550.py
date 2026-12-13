"""Issue #550: ワイドのオッズ上限（max_wide_odds）と期待値の閾値の組み合わせを、約2年（#532 の前進型予測）と直近で確かめる。

直近グリッドで「オッズ10倍超のワイドは回収率が低い」と見えたため（結果を見てからの仮説）、
それを作っていない約2年のデータで再現するかを確認する。
出力: ~/.cache/keiba_prediction/issue550/wide_cap.csv
"""

import sys
from itertools import product
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

C = Path.home() / ".cache/keiba_prediction"
OUT = C / "issue550"
ERS = [1.6, 1.7, 1.8, 1.8826]
CAPS = [None, 10.0, 12.0, 15.0, 20.0]
TNS = [4, 6]
MP = 0.2472


def load(which: str):
    if which == "long":
        src = C / "issue532"
        p = pd.read_parquet(src / "preds.parquet").assign(win_place_prob=lambda x: x.p_prop)
        variant_col = None
    else:
        src = OUT / "recent"
        p = pd.read_parquet(src / "preds.parquet")
        p = p[p.race_date >= "2026-07-18"]
        variant_col = which
        p = p.assign(win_place_prob=p[variant_col])
    p["race_id"] = p["race_id"].astype(str)
    odds = pd.read_parquet(src / "place_odds.parquet")
    odds["race_id"] = odds["race_id"].astype(str)
    combo = pd.read_parquet(src / "combo_odds.parquet")
    combo["race_id"] = combo["race_id"].astype(str)
    combo = combo[combo.bet_type.isin(["wide", "umaren"]) & combo.race_id.isin(set(p.race_id))].reset_index(drop=True)
    combo["race_id"] = combo["race_id"].astype("category")
    pay = pd.read_parquet(src / "payouts.parquet")
    pay["race_id"] = pay["race_id"].astype(str)
    d = p.merge(odds[["race_id", "horse_number", "place_odds", "win_odds"]], on=["race_id", "horse_number"], how="left")
    return d, combo, pay


def task(args):
    from src.backtest.strategy_optimizer import StrategyOptimizer

    which, er = args
    d, combo, pay = load(which)
    opt = StrategyOptimizer(predictions_df=d, payouts_df=pay, combo_odds_df=combo, budget_per_race=2000,
                            enabled_bet_types=["place", "wide", "umaren"], use_harville=False)
    rows = []
    for cap, tn in product(CAPS, TNS):
        h, _ = opt._run_simulation(expected_return_threshold=er, min_prob_threshold=MP, prob_weight_r=1.0, top_n=tn,
                                   max_wide_odds=cap, gamma=1.0, min_bet_amount=100)
        if len(h) == 0:
            continue
        h["race_date"] = pd.to_datetime(h["race_date"])
        h["year"] = h.race_date.dt.year.astype(str)
        if which != "long":
            h["year"] = np.where(h.race_date >= "2026-10-16", "holdout", "search")
        for y, x in [("all", h), *h.groupby("year")]:
            g = x.groupby("race_id").agg(s=("bet_amount", "sum"), r=("return_amount", "sum"), d=("race_date", "first"))
            rows.append({"data": which, "er": er, "cap": cap if cap else 0, "top_n": tn, "part": y, "races": len(g),
                         "days": g.d.nunique(), "roi": g.r.sum() / g.s.sum() * 100})
    return pd.DataFrame(rows)


def main() -> None:
    from concurrent.futures import ProcessPoolExecutor

    jobs = list(product(["long", "p0927", "p1207", "p_ens"], ERS))
    with ProcessPoolExecutor(7) as ex:
        t = pd.concat(list(ex.map(task, jobs)), ignore_index=True)
    t.to_csv(OUT / "wide_cap.csv", index=False)
    pd.set_option("display.width", 250)
    for data, x in t.groupby("data"):
        print(data)
        print(x[x.top_n == 4].pivot_table(index=["er", "cap"], columns="part", values="roi").round(1).to_string())


if __name__ == "__main__":
    main()
