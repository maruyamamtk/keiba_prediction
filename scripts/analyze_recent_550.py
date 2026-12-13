"""
Issue #550 調査4・改善1・3: 直近期間（2026-07-18〜12-06・本番相当の直前オッズ）の集計

入力: ~/.cache/keiba_prediction/issue550/grid_recent.parquet（purchase_volume_grid_550.py）,
      prod_daily.csv（本番の購入数・開催構成）, model_diff_1207/race_info.parquet（クラス・頭数）
1. 減少の分解: 本番の1日あたり購入レース数を
   1日のレース数（開催場の数）× 1レースあたりの購入率 に分け、購入率の変化を
   レース構成（頭数・クラス）/ 同じモデル（0927 固定）での変化（市場とオッズ）/ モデルの入れ替え（1207）/
   本番の実行（オッズ取得の失敗・購入時点のずれ）に分ける
2. パレート: 4つの確率 × グリッドの、選択期間とホールドアウトの回収率・1日あたりの購入数・下側信頼限界
3. 閾値を一律にしない: 券種別（複勝／ワイド＋馬連）・オッズ帯別の成績、モデル間のばらつき（p_min）
"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from objective_walk_forward_550 import point_stats  # noqa: E402

C = Path.home() / ".cache/keiba_prediction"
OUT = C / "issue550"
PROD = (1.8826, 0.2472, 4)


def load_grid() -> pd.DataFrame:
    g = pd.read_parquet(OUT / "grid_recent.parquet")
    g["race_id"] = g["race_id"].astype(str)
    g["month"] = g.race_date.dt.to_period("M").astype(str)
    return g


def race_info() -> pd.DataFrame:
    t = pq.read_table(C / "model_diff_1207/race_info.parquet")
    d = pd.DataFrame({c: t.column(c).to_pylist() for c in t.schema.names})
    d["race_id"] = d["race_id"].astype(str)
    d["race_date"] = pd.to_datetime(d["race_date"].astype(str))
    d["month"] = d.race_date.dt.to_period("M").astype(str)
    # 頭数は出走した馬の数（race_info.num_horses は欠けている）
    m = pd.read_parquet(OUT / "market_raw.parquet", columns=["race_id", "finish_position"])
    m = m[m.finish_position.fillna(0) >= 1]
    d["num_horses"] = d.race_id.map(m.groupby(m.race_id.astype(str)).size())
    return d


def decomposition(g: pd.DataFrame) -> pd.DataFrame:
    prod = pd.read_csv(OUT / "prod_daily.csv")
    prod["month"] = prod.race_date.str[:7]
    ri = race_info()
    ri = ri[(ri.race_date >= "2026-07-18") & (ri.race_date <= "2026-12-06")]
    # 本番の購入は土日だけ（Cloud Scheduler の cron が土日）。平日の祝日開催は本番の分母に入らないので除く
    ri = ri[ri.race_date.isin(pd.to_datetime(prod.race_date))]
    at = g[(g.er == PROD[0]) & (g.mp == PROD[1]) & (g.top_n == PROD[2])]
    bought = {v: set(x.race_id) for v, x in at.groupby("variant")}
    for v, s in bought.items():
        ri[f"buy_{v}"] = ri.race_id.isin(s)
    rows = []
    for m, x in ri.groupby("month"):
        days = x.race_date.nunique()
        pm = prod[(prod.month == m) & (prod.race_date >= "2026-07-18") & (prod.race_date <= "2026-12-06")]
        row = {"month": m, "days": days, "races_per_day": len(x) / days, "field": x.num_horses.mean(),
               "actual_perday": pm.bought.sum() / max(len(pm), 1), "actual_rate": pm.bought.sum() / max(pm.races.sum(), 1)}
        for v in ("p0927", "p1207", "p_ens"):
            row[f"sim_rate_{v}"] = x[f"buy_{v}"].mean()
            row[f"sim_perday_{v}"] = x[f"buy_{v}"].sum() / days
        rows.append(row)
    t = pd.DataFrame(rows)

    # レース構成の影響: 7〜8月の「頭数帯×クラス」ごとの購入率（0927 固定）を各月の構成に当てた予想購入率
    ri["fb"] = pd.cut(ri.num_horses, [0, 10, 13, 15, 18], labels=["≤10", "11-13", "14-15", "16-18"])
    base = ri[ri.month.isin(["2026-07", "2026-08"])].groupby(["fb", "race_class"], observed=True).buy_p0927.mean()
    overall = ri[ri.month.isin(["2026-07", "2026-08"])].buy_p0927.mean()
    exp = ri.set_index(["fb", "race_class"]).index.map(lambda k: base.get(k, overall))
    ri["exp_rate"] = np.asarray(exp, dtype=float)
    t["composition_rate"] = t.month.map(ri.groupby("month").exp_rate.mean())
    return t


def shares(t: pd.DataFrame, a: list[str], b: list[str]) -> dict:
    """a（基準の月）→ b（比較の月）の1日あたり購入数の変化を要因に分ける（順に置き換える）"""
    A, B = t[t.month.isin(a)], t[t.month.isin(b)]
    w = lambda x, c: np.average(x[c], weights=x.days)  # noqa: E731
    nA, nB = w(A, "races_per_day"), w(B, "races_per_day")
    rA_act, rB_act = w(A, "actual_rate"), w(B, "actual_rate")
    rA_sim, rB_sim = w(A, "sim_rate_p0927"), w(B, "sim_rate_p0927")
    cA, cB = w(A, "composition_rate"), w(B, "composition_rate")
    total = nB * rB_act - nA * rA_act
    out = {
        "from": "+".join(a), "to": "+".join(b), "actual_perday_from": nA * rA_act, "actual_perday_to": nB * rB_act,
        "total_change": total,
        "1_開催のレース数": (nB - nA) * rA_act,
        # 9/28 まではモデル（20260627〜0908）も購入ルール（確率の下限 0.13〜0.24 など）も今と違った。
        # 基準の月を今のルール・0927 で買い直した場合との差
        "2_9/28のルールとモデルの切り替え": nB * (rA_sim - rA_act),
        "3_頭数とクラス": nB * (cB - cA),
        "4_同じモデル・同じルールでの変化（市場・オッズ）": nB * ((rB_sim - rA_sim) - (cB - cA)),
        # オッズ取得の失敗（発走前のオッズが記録されず朝のオッズのまま）・購入時点のずれ・購入エラー
        "5_本番の実行": nB * (rB_act - rB_sim),
    }
    return out


def pareto_recent(g: pd.DataFrame) -> pd.DataFrame:
    race = g.groupby(["variant", "er", "mp", "top_n", "period", "race_id"]).agg(
        stake=("stake", "sum"), ret=("ret", "sum"), race_date=("race_date", "first")).reset_index()
    days = g.groupby("period").race_date.nunique().to_dict()
    rows = [{**dict(zip(["variant", "er", "mp", "top_n", "period"], k)), **point_stats(x, days[k[4]])}
            for k, x in race.groupby(["variant", "er", "mp", "top_n", "period"])]
    t = pd.DataFrame(rows)
    w = t.pivot_table(index=["variant", "er", "mp", "top_n"], columns="period",
                      values=["roi", "perday", "lcb", "races"]).reset_index()
    w.columns = ["_".join([c for c in col if c]) for col in w.columns]
    return w


def by_type(g: pd.DataFrame) -> pd.DataFrame:
    """券種別・ワイドのオッズ帯別の成績（期待値の閾値ごと、確率の下限・候補頭数は本番の値）"""
    x = g[(g.mp == PROD[1]) & (g.top_n == PROD[2])].copy()
    x["kind"] = np.where(x.bet_type == "place", "place", "wide+umaren")
    rows = []
    for (v, er, kind, period), y in x.groupby(["variant", "er", "kind", "period"]):
        rows.append({"variant": v, "er": er, "kind": kind, "period": period, "races": y.race_id.nunique(),
                     "stake": y.stake.sum(), "roi": y.ret.sum() / y.stake.sum() * 100})
    return pd.DataFrame(rows)


def main() -> None:
    pd.set_option("display.width", 250)
    g = load_grid()
    t = decomposition(g)
    t.to_csv(OUT / "decomposition_monthly.csv", index=False)
    print(t.round(3).to_string(index=False))
    sh = pd.DataFrame([shares(t, ["2026-07", "2026-08"], ["2026-10", "2026-11"]),
                       shares(t, ["2026-07", "2026-08"], ["2026-09", "2026-10", "2026-11"])])
    sh.to_csv(OUT / "decomposition_shares.csv", index=False)
    print(sh.round(3).T.to_string())

    w = pareto_recent(g)
    w.to_csv(OUT / "pareto_recent.csv", index=False)
    prod = w[(w.er == PROD[0]) & (w.mp == PROD[1]) & (w.top_n == PROD[2])]
    print("\n本番の点（4つの確率）:")
    print(prod.round(2).to_string(index=False))
    bt = by_type(g)
    bt.to_csv(OUT / "by_type_recent.csv", index=False)


if __name__ == "__main__":
    main()
