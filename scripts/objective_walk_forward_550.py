"""
Issue #550 改善1・2: 回収率と購入数のパレート曲線、最適化の目的関数の比較

入力は2つ（どちらもレースごとの賭け金・払戻を点ごとに持つグリッド）:
  long  : #532 の前進型予測のグリッド（~/.cache/keiba_prediction/issue532/wf/race_grid.parquet・2024-01〜2026-11）。
          オッズは 2026-04 まで JRDB の前日基準、2026-05 以降は直前オッズ（netkeiba）
  recent: purchase_volume_grid_550.py の出力（2026-07-18〜12-06・本番相当の直前オッズ・4つの確率）

1. パレート曲線: 点ごとに 回収率・1日あたりの購入レース数・回収率の下側信頼限界（デルタ法 5%）
2. 目的関数の比較（long・前進型）: 毎月、それより前の全期間で点を選び、その月で確かめる。
   fixed（今の本番）/ roi（回収率の最大・賭け数の下限つき＝今の方法）/
   ① roi_vol（1日あたり V レース以上の点の中で回収率の最大）/ ② profit（期待利益＝払戻−賭け金の最大）/
   ③ lcb（回収率の下側信頼限界の最大）
   確かめた月をつないだ回収率と1日あたりの購入数、fixed との差の区間（レース単位のブートストラップ）

usage: .venv/bin/python scripts/objective_walk_forward_550.py [long|recent]
"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd

C = Path.home() / ".cache/keiba_prediction"
OUT = C / "issue550"
PROD = (1.8826, 0.2472, 4)
N_BOOT = 2000
Z = 1.645
MIN_TRAIN_MONTHS = 6


def race_days() -> pd.Series:
    """月ごとの開催日数（予測がある日）"""
    p = pd.read_parquet(C / "issue532/preds.parquet", columns=["race_date"])
    d = pd.to_datetime(p.race_date.astype(str)).drop_duplicates()
    return d.groupby(d.dt.to_period("M").astype(str)).size()


def point_stats(g: pd.DataFrame, days: int) -> dict:
    """1点の成績。回収率の下側信頼限界はデルタ法（レース単位）"""
    s, r = g.stake.to_numpy(float), g.ret.to_numpy(float)
    S, R = s.sum(), r.sum()
    if S <= 0:
        return {"races": 0, "roi": np.nan, "lcb": np.nan, "profit": 0.0, "perday": 0.0}
    roi = R / S
    se = np.sqrt(((r - roi * s) ** 2).sum()) / S
    return {"races": len(g), "roi": roi * 100, "lcb": (roi - Z * se) * 100, "profit": R - S, "perday": len(g) / days}


def pareto(grid: pd.DataFrame, days: int, keys: list[str]) -> pd.DataFrame:
    rows = [{**dict(zip(keys, k)), **point_stats(g, days)} for k, g in grid.groupby(keys)]
    t = pd.DataFrame(rows)
    # パレート最適（購入数が多く、回収率も高い点。どちらも上回る点がない）
    t = t.sort_values("perday", ascending=False)
    best = -np.inf
    flags = []
    for v in t.roi:
        flags.append(v > best)
        best = max(best, v)
    t["pareto"] = flags
    return t.sort_values(keys)


def choose(t: pd.DataFrame, method: str, min_races: int, vol: float) -> tuple | None:
    t = t[t.races >= min_races]
    if method == "roi_vol":
        t = t[t.perday >= vol]
    if len(t) == 0:
        return None
    col = {"roi": "roi", "roi_vol": "roi", "profit": "profit", "lcb": "lcb"}[method]
    r = t.sort_values(col, ascending=False).iloc[0]
    return float(r.er), float(r.mp), int(r.top_n)


def walk_forward(grid: pd.DataFrame, days_by_month: pd.Series, vol: float) -> pd.DataFrame:
    months = sorted(grid.month.unique())
    pts = grid.groupby(["er", "mp", "top_n", "month"]).agg(stake=("stake", "sum"), ret=("ret", "sum"),
                                                           races=("race_id", "size")).reset_index()
    out = []
    for i, m in enumerate(months):
        if i < MIN_TRAIN_MONTHS:
            continue
        past = months[:i]
        days = int(days_by_month.reindex(past).sum())
        sel = grid[grid.month.isin(past)]
        # 点ごとの選択期間の成績（下側信頼限界はレース単位）
        rows = []
        for k, g in sel.groupby(["er", "mp", "top_n"]):
            rows.append({"er": k[0], "mp": k[1], "top_n": k[2], **point_stats(g, days)})
        t = pd.DataFrame(rows)
        min_races = int(10 * len(past))  # 月あたり10レース以上（極端に少ない点を除く）
        for method in ("fixed", "roi", "roi_vol", "profit", "lcb"):
            pt = PROD if method == "fixed" else choose(t, method, min_races, vol)
            if pt is None:
                continue
            g = grid[(grid.month == m) & (grid.er == pt[0]) & (grid.mp == pt[1]) & (grid.top_n == pt[2])]
            out.append(g[["race_id", "month", "stake", "ret"]].assign(method=method, er=pt[0], mp=pt[1], top_n=pt[2]))
    return pd.concat(out, ignore_index=True)


def summarize_wf(o: pd.DataFrame, days_by_month: pd.Series) -> pd.DataFrame:
    rng = np.random.default_rng(550)
    months = sorted(o.month.unique())
    days = int(days_by_month.reindex(months).sum())
    rows = []
    fixed = o[o.method == "fixed"].groupby("race_id")[["stake", "ret"]].sum()
    for method, g in o.groupby("method"):
        x = g.groupby("race_id")[["stake", "ret"]].sum()
        allr = x.index.union(fixed.index)
        a = x.reindex(allr, fill_value=0)
        f = fixed.reindex(allr, fill_value=0)
        idx = rng.integers(0, len(allr), size=(N_BOOT, len(allr)))
        roi_b = a.ret.to_numpy()[idx].sum(1) / np.maximum(a.stake.to_numpy()[idx].sum(1), 1) * 100
        fix_b = f.ret.to_numpy()[idx].sum(1) / np.maximum(f.stake.to_numpy()[idx].sum(1), 1) * 100
        d = roi_b - fix_b
        rows.append({"method": method, "races": len(x), "perday": len(x) / days,
                     "roi": x.ret.sum() / x.stake.sum() * 100,
                     "roi_ci": np.percentile(roi_b, [2.5, 97.5]).round(1).tolist(),
                     "diff_vs_fixed_ci": np.percentile(d, [2.5, 97.5]).round(1).tolist(),
                     "profit": x.ret.sum() - x.stake.sum()})
    return pd.DataFrame(rows)


def main() -> None:
    which = sys.argv[1] if len(sys.argv) > 1 else "long"
    pd.set_option("display.width", 250)
    if which == "long":
        grid = pd.read_parquet(C / "issue532/wf/race_grid.parquet")
        grid["race_id"] = grid["race_id"].astype(str)
        dbm = race_days()
        months = sorted(grid.month.unique())
        par = pareto(grid, int(dbm.reindex(months).sum()), ["er", "mp", "top_n"])
        par.to_csv(OUT / "pareto_long.csv", index=False)
        print("約2年（全期間固定）のパレート上の点:")
        print(par[par.pareto].sort_values("perday").round(3).to_string(index=False))
        print("今の本番:", par[(par.er == PROD[0]) & (par.mp == PROD[1])].round(3).to_string(index=False))
        for vol in (5.0, 6.0):
            o = walk_forward(grid, dbm, vol)
            o.to_parquet(OUT / f"wf_objectives_vol{vol}.parquet", index=False)
            s = summarize_wf(o, dbm)
            s.to_csv(OUT / f"wf_objectives_vol{vol}.csv", index=False)
            print(f"\n前進型（購入数の下限 {vol}/日は roi_vol のみ）")
            print(s.round(2).to_string(index=False))
    else:
        grid = pd.read_parquet(OUT / "grid_recent.parquet")
        race = grid.groupby(["variant", "er", "mp", "top_n", "period", "race_id"]).agg(
            stake=("stake", "sum"), ret=("ret", "sum"), race_date=("race_date", "first")).reset_index()
        days = race.groupby("period").race_date.nunique().to_dict()
        rows = []
        for k, g in race.groupby(["variant", "er", "mp", "top_n", "period"]):
            rows.append({**dict(zip(["variant", "er", "mp", "top_n", "period"], k)), **point_stats(g, days[k[4]])})
        t = pd.DataFrame(rows)
        t.to_csv(OUT / "pareto_recent.csv", index=False)
        print("開催日数:", days)


if __name__ == "__main__":
    main()
