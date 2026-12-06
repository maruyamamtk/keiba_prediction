"""人気と過小評価の分類を、今の本番の買い方に組み合わせる（Issue #518）。

`select_bets_for_race(role_options=...)` の ①〜③・⑤ と、④ 上乗せ（今の買い目は残し、過小評価の人気馬 A と
過小評価の穴馬 E のワイドを別の予算で足す）を、今の本番の買い方（role_options=None）と同じレースで比べる。

データは #512 のキャッシュ（本番モデル 20260927・本番の校正・単複/組み合わせオッズ・払戻）。
期間: search 2026-05-02〜07-30（参考） / holdout 2026-07-31〜11-30（採否はこちら）

usage:
  .venv/bin/python scripts/role_strategy_ab.py run <out> [<workers>]
  .venv/bin/python scripts/role_strategy_ab.py summary <out>
キャッシュの場所は環境変数 SRC（既定 ~/.cache/keiba_prediction/issue512）。
"""

import os
import sys
from pathlib import Path

import db_dtypes  # noqa: F401  BQ の dbdate 型を parquet から読むため
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

SPLIT = os.environ.get("SPLIT", "2026-07-31")  # この日以降がホールドアウト
SRC = Path(os.environ.get("SRC", str(Path.home() / ".cache/keiba_prediction/issue512")))
BUDGET = 2000.0
ADDON_BUDGET = 1000.0

VARIANTS: dict[str, dict | None] = {
    "base": None,
    "f_any": {"combo_require_uv": "any", "place_require_uv": True},
    "f_any_t0": {"combo_require_uv": "any", "place_require_uv": True, "uv_threshold": 0.0},
    "f_any_t05": {"combo_require_uv": "any", "place_require_uv": True, "uv_threshold": 0.5},
    "f_all": {"combo_require_uv": "all", "place_require_uv": True},
    "th_uv0.85": {"er_mult_uv": 0.85},
    "th_non1.2": {"er_mult_non_uv": 1.2},
    "th_both": {"er_mult_uv": 0.85, "er_mult_non_uv": 1.2},
    "prio": {"prioritize_uv": True},
    "needA": {"race_filter": "need_A"},
    "needAE": {"race_filter": "need_A_or_E"},
}
GRID = [{"name": "prod", "er": 1.8826, "mp": 0.2472, "top_n": 4}] + [
    {"name": f"er{er}_mp{mp}", "er": er, "mp": mp, "top_n": 4} for er in (1.2, 1.5, 1.9) for mp in (0.1, 0.2)]
METHODS = {"indep": False, "harville": True}


def _load():
    pred = pd.read_parquet(SRC / "preds.parquet")
    pred["race_id"] = pred["race_id"].astype(str)
    odds = pd.read_parquet(SRC / "place_odds.parquet")
    odds["race_id"] = odds["race_id"].astype(str)
    combo = pd.read_parquet(SRC / "combo_odds.parquet")
    combo["race_id"] = combo["race_id"].astype(str)
    payouts = pd.read_parquet(SRC / "payouts.parquet")
    payouts["race_id"] = payouts["race_id"].astype(str)
    p = pred.assign(win_place_prob=pred["p_prop"]).merge(
        odds[["race_id", "horse_number", "place_odds", "win_odds"]], on=["race_id", "horse_number"], how="left")
    return p, combo, payouts


def task(method: str, variant: str) -> pd.DataFrame:
    from src.backtest.strategy_optimizer import StrategyOptimizer

    p, combo, payouts = _load()
    combo = combo[combo["bet_type"].isin(["wide", "umaren"])].reset_index(drop=True)
    combo["race_id"] = combo["race_id"].astype("category")
    opt = StrategyOptimizer(predictions_df=p, payouts_df=payouts, combo_odds_df=combo, budget_per_race=BUDGET,
                            enabled_bet_types=["place", "wide", "umaren"], use_harville=METHODS[method],
                            role_options=VARIANTS[variant])
    frames = []
    for g in GRID:
        hist, _ = opt._run_simulation(expected_return_threshold=g["er"], min_prob_threshold=g["mp"],
                                      prob_weight_r=1.0, top_n=g["top_n"], max_wide_odds=None, gamma=1.0,
                                      min_bet_amount=100)
        if len(hist):
            frames.append(hist[["race_id", "race_date", "bet_type", "bet_amount", "return_amount"]]
                          .assign(method=method, variant=variant, point=g["name"]))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def addon_bets() -> pd.DataFrame:
    """④ 上乗せ: 過小評価の人気馬（A）と過小評価の穴馬（E）のワイドのうち、Harville の期待値 > 1.0 の組を
    均等配分で買う（1レース 1,000円）。確率の下限 0.1（頭数補正つき）を両馬に課す"""
    from src.backtest.combo_probability import invert_win_probabilities
    from src.backtest.strategy import compute_roles
    from src.backtest.ticket_builder import prob_tables

    p, combo, payouts = _load()
    w = combo[combo["bet_type"] == "wide"]
    wmap = {(r, min(a, b), max(a, b)): v for r, a, b, v in
            zip(w["race_id"], w["horse_number_1"].astype(int), w["horse_number_2"].astype(int), w["odds_value"])}
    pw = payouts[payouts["bet_type"] == "wide"]
    pmap = {(r, min(a, b), max(a, b)): v for r, a, b, v in
            zip(pw["race_id"], pw["horse_number_1"].astype(int), pw["horse_number_2"].astype(int),
                pw["payout_amount"])}
    rows = []
    for rid, g in p.groupby("race_id", sort=False):
        g = g[(g["finish_position"].fillna(0) > 0) & (g["place_odds"] > 0)]
        if len(g) < 5 or rid not in set(pw["race_id"]):
            continue
        rd = g.rename(columns={"place_odds": "odds"})
        roles = compute_roles(rd, 0.25)
        pr = rd["win_place_prob"].to_numpy(dtype=float)
        ok = pr * len(rd) / 18 >= 0.1
        hn = rd["horse_number"].astype(int).to_numpy()
        a = [h for h, r, o in zip(hn, roles["role"], ok) if r == "A" and o]
        e = [h for h, r, o in zip(hn, roles["role"], ok) if r == "E" and o]
        if not a or not e:
            continue
        tb = prob_tables(invert_win_probabilities(np.clip(pr * 3 / pr.sum(), None, 0.99)))
        pos = {h: i for i, h in enumerate(hn)}
        tickets = []
        for x in a:
            for y in e:
                k = (rid, min(x, y), max(x, y))
                if k in wmap and tb["wide"][pos[x], pos[y]] * wmap[k] > 1.0:
                    tickets.append(k)
        for k in tickets:
            amt = ADDON_BUDGET / len(tickets)
            rows.append({"race_id": rid, "race_date": g["race_date"].iloc[0], "bet_type": "wide",
                         "bet_amount": amt, "return_amount": amt * pmap.get(k, 0.0) / 100})
    return pd.DataFrame(rows)


def run(out: Path, workers: int) -> None:
    from concurrent.futures import ProcessPoolExecutor, as_completed

    out.mkdir(parents=True, exist_ok=True)
    frames = []
    with ProcessPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(task, m, v): (m, v) for m in METHODS for v in VARIANTS}
        for f in as_completed(futs):
            frames.append(f.result())
            print(*futs[f], len(frames[-1]), flush=True)
    pd.concat(frames, ignore_index=True).to_parquet(out / "bets.parquet", index=False)
    addon_bets().to_parquet(out / "addon.parquet", index=False)


def _period(d: pd.Series) -> np.ndarray:
    return np.where(pd.to_datetime(d) >= pd.Timestamp(SPLIT), "holdout", "search")


def summary(out: Path, n_boot: int = 2000) -> None:
    b = pd.read_parquet(out / "bets.parquet")
    b["period"] = _period(b["race_date"])
    add = pd.read_parquet(out / "addon.parquet")
    add["period"] = _period(add["race_date"])
    p, _, payouts = _load()
    races_all = p[p["race_id"].isin(set(payouts["race_id"]))][["race_id", "race_date"]].drop_duplicates()
    races_all["period"] = _period(races_all["race_date"])
    rng = np.random.default_rng(0)
    rows = []
    for period in ("search", "holdout"):
        races = pd.Index(sorted(races_all.loc[races_all["period"] == period, "race_id"]))
        idx = rng.integers(0, len(races), size=(n_boot, len(races)))

        def sums(x):
            g = x.groupby("race_id").agg(s=("bet_amount", "sum"), r=("return_amount", "sum")).reindex(races)
            return g["s"].fillna(0).to_numpy(), g["r"].fillna(0).to_numpy()

        ad_s, ad_r = sums(add[add["period"] == period])
        for (method, point), g in b[b["period"] == period].groupby(["method", "point"]):
            bs, br = sums(g[g["variant"] == "base"])
            variants = [(v, *sums(g[g["variant"] == v])) for v in VARIANTS]
            # ④ 上乗せ（予算そのまま足す）と、合計予算を今と同じにそろえた版（本番 2/3 + 上乗せ 1/3 の重み）
            variants.append(("addon", bs + ad_s, br + ad_r))
            scale = BUDGET / (BUDGET + ADDON_BUDGET)
            variants.append(("addon_same_budget", (bs + ad_s) * scale, (br + ad_r) * scale))
            for v, s, r in variants:
                with np.errstate(invalid="ignore", divide="ignore"):
                    dist = (r[idx].sum(1) / s[idx].sum(1) - br[idx].sum(1) / bs[idx].sum(1)) * 100
                dist = dist[np.isfinite(dist)]
                pnl = np.cumsum(r - s)
                dd = float((np.maximum.accumulate(np.concatenate([[0], pnl]))[1:] - pnl).max())
                rows.append({"period": period, "method": method, "point": point, "variant": v,
                             "races": int((s > 0).sum()), "stake": s.sum(),
                             "roi": r.sum() / s.sum() * 100 if s.sum() else np.nan,
                             "diff": (r.sum() / s.sum() - br.sum() / bs.sum()) * 100 if s.sum() else np.nan,
                             "lo": np.percentile(dist, 2.5) if len(dist) else np.nan,
                             "hi": np.percentile(dist, 97.5) if len(dist) else np.nan, "max_dd": dd})
        rows.append({"period": period, "method": "-", "point": "-", "variant": "addon_only",
                     "races": int((ad_s > 0).sum()), "stake": ad_s.sum(),
                     "roi": ad_r.sum() / ad_s.sum() * 100 if ad_s.sum() else np.nan})
    s = pd.DataFrame(rows)
    s.to_csv(out / "summary.csv", index=False)
    pd.set_option("display.width", 250)
    x = s[s["variant"] != "base"].copy()
    agg = x.groupby(["method", "variant", "period"]).agg(
        mean_diff=("diff", "mean"), pos=("diff", lambda d: (d > 0).mean()), med_races=("races", "median"))
    print(agg.unstack("period").round(2).to_string())
    print(s[s["point"] == "prod"].round(1).to_string())
    print(s[s["variant"] == "addon_only"].round(1).to_string())


def main() -> None:
    cmd, out = sys.argv[1], Path(sys.argv[2])
    if cmd == "run":
        run(out, int(sys.argv[3]) if len(sys.argv) > 3 else 6)
    elif cmd == "summary":
        summary(out)
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
