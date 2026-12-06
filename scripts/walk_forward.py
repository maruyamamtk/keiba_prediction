"""戦略の数値の「選び方」を、前進型の検証（ウォークフォワード）で評価する（Issue #530）。

1. grid: 固定グリッド（期待値の閾値 × 確率の下限 × 候補頭数）＋今の本番の点について、レースごとの
   賭け金・払戻（raw.payouts の確定払戻）・点数を1回だけ計算して保存する
2. wf: 月ごとに「その月より前のデータで数値を選び、その月で確かめる」をくり返し、確かめた月をつなげる。
   選び方: fixed（今の本番の数値）/ max1（回収率が最大の1点・Optuna 相当）/ robust（近傍の中央値）
   選ぶ期間: expanding（それより前の全期間）/ rolling3（直前3か月）
3. つないだ回収率の95%区間、fixed との差の区間（どちらもレース単位のブートストラップ）、
   払戻の大きい上位5レースを除いた回収率を出す

データは SRC のキャッシュ（#512 のもの、または reoptimize_check.py fetch で作ったもの）。

usage:
  SRC=<cache> .venv/bin/python scripts/walk_forward.py grid <out> [--workers 6]
  .venv/bin/python scripts/walk_forward.py wf <out> [--min-train-months 2] [--min-bets-per-month 100]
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

from role_strategy_ab import BUDGET, _load  # noqa: E402

ERS = [round(1.3 + 0.1 * i, 2) for i in range(10)]   # 1.3〜2.2
MPS = [round(0.18 + 0.02 * i, 2) for i in range(7)]  # 0.18〜0.30
TNS = [3, 4, 5, 6]
PROD = (1.8826, 0.2472, 4)  # 今の本番の数値（config/strategy_config.yaml）
ENABLED = ["place", "wide", "umaren"]
N_BOOT = 2000
# fixed: 今の本番の数値 / optuna: 今の最適化方法（Optuna で回収率が最大の1回）/ optuna_marginal: Optuna の試行に案 D を当てる
# marginal: 案 D（グリッド全点のパラメータごとの平均回収率）/ max1・robust: グリッドの1点最大・近傍の中央値（参考）
METHODS = ("fixed", "optuna", "optuna_marginal", "marginal", "max1", "robust")
OPTUNA_TRIALS = 500


def _sim(opt, er: float, mp: float, tn: int) -> pd.DataFrame:
    hist, _ = opt._run_simulation(expected_return_threshold=er, min_prob_threshold=mp, prob_weight_r=1.0,
                                  top_n=tn, max_wide_odds=None, gamma=1.0, min_bet_amount=100)
    if len(hist) == 0:
        return pd.DataFrame()
    g = hist.groupby("race_id").agg(race_date=("race_date", "first"), stake=("bet_amount", "sum"),
                                    ret=("return_amount", "sum"), bets=("bet_amount", "size")).reset_index()
    return g.assign(er=er, mp=mp, top_n=tn)


def task(er: float) -> pd.DataFrame:
    from src.backtest.strategy_optimizer import StrategyOptimizer

    p, combo, payouts = _load()
    combo = combo[combo["bet_type"].isin(ENABLED)].reset_index(drop=True)
    combo["race_id"] = combo["race_id"].astype("category")
    opt = StrategyOptimizer(predictions_df=p, payouts_df=payouts, combo_odds_df=combo, budget_per_race=BUDGET,
                            enabled_bet_types=ENABLED, use_harville=False)
    pts = list(product(MPS, TNS)) if er != PROD[0] else [(PROD[1], PROD[2])]
    frames = [_sim(opt, er, mp, tn) for mp, tn in pts]
    return pd.concat([f for f in frames if len(f)], ignore_index=True)


def run_grid(out: Path, workers: int) -> None:
    from concurrent.futures import ProcessPoolExecutor

    out.mkdir(parents=True, exist_ok=True)
    with ProcessPoolExecutor(max_workers=workers) as ex:
        frames = list(ex.map(task, ERS + [PROD[0]]))
    d = pd.concat(frames, ignore_index=True)
    d["month"] = pd.to_datetime(d["race_date"]).dt.to_period("M").astype(str)
    d.to_parquet(out / "race_grid.parquet", index=False)
    p, _, payouts = _load()
    races = p[p["race_id"].isin(set(payouts["race_id"]))][["race_id", "race_date"]].drop_duplicates()
    races["month"] = pd.to_datetime(races["race_date"]).dt.to_period("M").astype(str)
    races.to_parquet(out / "races.parquet", index=False)
    print("rows", len(d), "points", d[["er", "mp", "top_n"]].drop_duplicates().shape[0],
          "races", races.shape[0], flush=True)


# ---------------------------------------------------------------------------
# 前進型の検証
# ---------------------------------------------------------------------------

def _point_table(sel: pd.DataFrame) -> pd.DataFrame:
    """選ぶ期間の各点の回収率と賭け数"""
    t = sel.groupby(["er", "mp", "top_n"]).agg(stake=("stake", "sum"), ret=("ret", "sum"),
                                               bets=("bets", "sum")).reset_index()
    t["roi"] = t["ret"] / t["stake"] * 100
    return t


def _neighbor_median(t: pd.DataFrame) -> pd.Series:
    """各点の近傍（期待値の閾値 ±1段・確率の下限 ±1段・候補頭数 ±1、自分を含む）の回収率の中央値"""
    idx = t.set_index(["er", "mp", "top_n"])["roi"]
    out = []
    for er, mp, tn in zip(t["er"], t["mp"], t["top_n"]):
        i, j = ERS.index(er), MPS.index(mp)
        keys = [(ERS[a], MPS[b], k) for a in range(max(0, i - 1), min(len(ERS), i + 2))
                for b in range(max(0, j - 1), min(len(MPS), j + 2)) for k in (tn - 1, tn, tn + 1)]
        vals = [idx[k] for k in keys if k in idx.index]
        out.append(float(np.median(vals)))
    return pd.Series(out, index=t.index)


def choose(sel: pd.DataFrame, method: str, min_bets: int) -> tuple[float, float, int] | None:
    if method == "fixed":
        return PROD
    t = _point_table(sel[~((sel["er"] == PROD[0]) & (sel["mp"] == PROD[1]))])
    elig = t["bets"] >= min_bets
    if not elig.any():
        return None
    if method == "max1":
        r = t[elig].sort_values("roi", ascending=False).iloc[0]
    elif method == "robust":
        t["smooth"] = _neighbor_median(t)
        r = t[elig].sort_values("smooth", ascending=False).iloc[0]
    elif method == "marginal":
        return choose_marginal(t[elig])
    elif method in ("optuna", "optuna_marginal"):
        trials = optuna_trials(t, min_bets)
        if method == "optuna":
            r = trials.sort_values("value", ascending=False).iloc[0]
            return float(r["er"]), float(r["mp"]), int(r["top_n"])
        return choose_marginal(trials[trials["eligible"]].rename(columns={"value": "roi"}))
    else:
        raise ValueError(method)
    return float(r["er"]), float(r["mp"]), int(r["top_n"])


def optuna_trials(t: pd.DataFrame, min_bets: int, seed: int = 0) -> pd.DataFrame:
    """今の最適化方法の再現: Optuna（TPE）でグリッドの値から OPTUNA_TRIALS 回試す。
    目的関数は回収率。賭け数が下限に届かない点は optimize_strategy と同じく大きく減点する"""
    import optuna

    optuna.logging.set_verbosity(optuna.logging.WARNING)
    tab = t.set_index(["er", "mp", "top_n"])

    def objective(trial):
        key = (trial.suggest_categorical("er", ERS), trial.suggest_categorical("mp", MPS),
               trial.suggest_categorical("top_n", TNS))
        if key not in tab.index:
            return -1000.0
        row = tab.loc[key]
        return float(row["roi"]) if row["bets"] >= min_bets else float(row["roi"]) - 1000.0

    study = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=seed))
    study.optimize(objective, n_trials=OPTUNA_TRIALS)
    rows = [{"er": tr.params["er"], "mp": tr.params["mp"], "top_n": tr.params["top_n"], "value": tr.value,
             "eligible": tr.value > -500} for tr in study.trials]
    return pd.DataFrame(rows)


def choose_marginal(t: pd.DataFrame) -> tuple[float, float, int]:
    """案 D: パラメータごとに、その値をとる点の回収率の平均（ほかのパラメータについて平均）を出し、
    平均が最も高い値をそれぞれ選んで組み合わせる。各パラメータの効果が独立なら、1点の偶然に左右されにくい"""
    er = t.groupby("er")["roi"].mean().idxmax()
    mp = t.groupby("mp")["roi"].mean().idxmax()
    tn = t.groupby("top_n")["roi"].mean().idxmax()
    return float(er), float(mp), int(tn)


def run_wf(out: Path, min_train_months: int, min_bets_per_month: int) -> None:
    d = pd.read_parquet(out / "race_grid.parquet")
    races = pd.read_parquet(out / "races.parquet")
    months = sorted(races["month"].unique())
    folds, oos = [], []
    for window in ("expanding", "rolling3"):
        for method in METHODS:
            for k, m in enumerate(months):
                if k < min_train_months:
                    continue
                prev = months[:k] if window == "expanding" else months[max(0, k - 3):k]
                sel = d[d["month"].isin(prev)]
                pt = choose(sel, method, min_bets_per_month * len(prev))
                if pt is None:
                    continue
                test = d[(d["month"] == m) & np.isclose(d["er"], pt[0]) & np.isclose(d["mp"], pt[1])
                         & (d["top_n"] == pt[2])]
                in_sel = _point_table(sel[np.isclose(sel["er"], pt[0]) & np.isclose(sel["mp"], pt[1])
                                          & (sel["top_n"] == pt[2])])
                folds.append({"window": window, "method": method, "month": m, "er": pt[0], "mp": pt[1],
                              "top_n": pt[2], "sel_roi": in_sel["roi"].iloc[0] if len(in_sel) else np.nan,
                              "test_roi": test["ret"].sum() / test["stake"].sum() * 100 if len(test) else np.nan,
                              "test_races": len(test), "test_bets": int(test["bets"].sum())})
                oos.append(test.assign(window=window, method=method))
    f = pd.DataFrame(folds)
    f.to_csv(out / "folds.csv", index=False)
    o = pd.concat(oos, ignore_index=True)
    o.to_parquet(out / "oos.parquet", index=False)
    summarize(out, o, races, f)


def summarize(out: Path, o: pd.DataFrame, races: pd.DataFrame, f: pd.DataFrame) -> None:
    rng = np.random.default_rng(0)
    rows = []
    for window in ("expanding", "rolling3"):
        tm = sorted(f.loc[f["window"] == window, "month"].unique())
        rid = pd.Index(sorted(races.loc[races["month"].isin(tm), "race_id"]))
        idx = rng.integers(0, len(rid), size=(N_BOOT, len(rid)))

        def vec(method):
            x = o[(o["window"] == window) & (o["method"] == method)].set_index("race_id").reindex(rid)
            return x["stake"].fillna(0).to_numpy(), x["ret"].fillna(0).to_numpy()

        s0, r0 = vec("fixed")
        for method in METHODS:
            s, r = vec(method)
            with np.errstate(all="ignore"):
                boot = r[idx].sum(1) / s[idx].sum(1) * 100
                diff = boot - r0[idx].sum(1) / s0[idx].sum(1) * 100
            top = np.argsort(r)[::-1][:5]
            keep = np.ones(len(r), bool)
            keep[top] = False
            ff = f[(f["window"] == window) & (f["method"] == method)]
            rows.append({"window": window, "method": method, "months": len(tm), "races_bet": int((s > 0).sum()),
                         "stake": s.sum(), "roi": r.sum() / s.sum() * 100,
                         "roi_lo": np.nanpercentile(boot, 2.5), "roi_hi": np.nanpercentile(boot, 97.5),
                         "diff_vs_fixed": (r.sum() / s.sum() - r0.sum() / s0.sum()) * 100,
                         "diff_lo": np.nanpercentile(diff, 2.5), "diff_hi": np.nanpercentile(diff, 97.5),
                         "roi_wo_top5": r[keep].sum() / s[keep].sum() * 100,
                         "sel_roi_mean": ff["sel_roi"].mean(), "test_roi_mean": ff["test_roi"].mean()})
    s = pd.DataFrame(rows)
    s.to_csv(out / "summary.csv", index=False)
    pd.set_option("display.width", 250)
    print(f.round(2).to_string(index=False), flush=True)
    print(s.round(1).to_string(index=False), flush=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["grid", "wf"])
    ap.add_argument("out")
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--min-train-months", type=int, default=2)
    ap.add_argument("--min-bets-per-month", type=int, default=100)
    a = ap.parse_args()
    if a.cmd == "grid":
        run_grid(Path(a.out), a.workers)
    else:
        run_wf(Path(a.out), a.min_train_months, a.min_bets_per_month)


if __name__ == "__main__":
    main()
