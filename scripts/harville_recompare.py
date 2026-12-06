"""Harville モデルと独立積を今の構成で比べ直す（Issue #512）。

PR #429（2026-09-06）では「再最適化どうし」で比べ、独立積が回収率で 6〜12pt 上回った。
#471 で分かったとおり再最適化どうしの比較は Optuna のぶれで結論が逆転しうるため、
本番モデル・本番の戦略パラメータの周りの固定グリッドで、同じレース集合の対応比較をやり直す。

期間（本番モデル lgbm_ranker_multi/20260927）:
  search  : 2026-05-02〜2026-07-30  校正器のフィットと本番戦略の最適化に使った期間（参考値）
  holdout : 2026-07-31〜2026-11-30  どちらにも使っていない期間（採否はこちらで判断）
校正器は本番のもの（meta.json）をそのまま使う。holdout には校正のリークがないので cross-fit は不要。

usage:
  .venv/bin/python scripts/harville_recompare.py fetch <出力フォルダ> <training_data.parquet> <model.txt>
      予測（本番の比例配分 / ロジットシフトの2通りの校正）と、単複オッズ・組み合わせオッズ・払戻を保存する
  .venv/bin/python scripts/harville_recompare.py probfit <出力フォルダ>
      1着確率の逆算・ワイド・馬連の同時確率の当てはまり（Brier・LogLoss・信頼性曲線）を払戻なしで評価する
  .venv/bin/python scripts/harville_recompare.py backtest <出力フォルダ> [<workers>]
      校正2通り × 確率の出し方2通り（独立積・Harville）× 固定グリッドで回収率を出す
  .venv/bin/python scripts/harville_recompare.py summary <出力フォルダ>
      独立積との対応比較（レース単位のブートストラップ 95% 区間つき）を集計する
"""
from __future__ import annotations

import datetime
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

PROJECT_ID = "keiba-prediction-1768734113"
START, SPLIT, END = "2026-05-02", "2026-07-31", "2026-11-30"  # SPLIT 以降が holdout
CALIBS = ("prop", "logit")  # prop=本番の比例配分（旧校正器）、logit=#471 のロジットシフト
# Henery の γ は、複勝率から1着確率を逆算する今の経路では結果に効かない（q^γ を正規化した値しか
# 使わないため、どの γ でも逆算は同じ q^γ に行き着く。tests/test_harville_recompare.py で確認）。
# 比較は γ=1 の Harville と独立積の2通りにする
METHODS = {"indep": (False, 1.0), "harville": (True, 1.0)}
GAMMAS = (1.0,)
WIDE_PAYBACK = 0.775  # ワイド・馬連の払戻率（控除率 22.5%）。市場の目安確率 = 払戻率 / オッズ
PROB_BINS = [0, 0.02, 0.05, 0.1, 0.15, 0.2, 0.3, 0.4, 0.5, 0.7, 1.0001]


def period_of(dates: pd.Series) -> np.ndarray:
    return np.where(pd.to_datetime(dates) >= pd.Timestamp(SPLIT), "holdout", "search")


# ---------------------------------------------------------------------------
# fetch
# ---------------------------------------------------------------------------

def run_fetch(out: Path, td_path: str, model_path: str) -> None:
    import db_dtypes  # noqa: F401  BQ の dbdate 型を parquet から読むため

    from run_backtest import _fetch_all_payouts, fetch_combo_odds, fetch_place_odds
    from src.models.calibration import apply_isotonic_calibration
    from src.models.lgbm_ranker_multi import LGBMRankerMulti
    from src.models.train import build_feature_matrix, load_config

    out.mkdir(parents=True, exist_ok=True)
    td = pd.read_parquet(td_path)
    td["race_date"] = pd.to_datetime(td["race_date"])
    td = td[(td["race_date"] >= START) & (td["race_date"] <= END)].reset_index(drop=True)

    ranker = LGBMRankerMulti()
    ranker.load(model_path)
    data_cfg = load_config()["data"]
    X = build_feature_matrix(td, exclude_columns=data_cfg["exclude_columns"],
                             categorical_columns=data_cfg.get("categorical_columns", []))
    pred = td[["race_id", "race_date", "horse_id", "horse_number", "finish_position"]].copy()
    pred["race_id"] = pred["race_id"].astype(str)
    pred["pred_score"] = ranker.predict(X)
    calib = ranker.calibration_isotonic
    assert calib and "renorm" not in calib, "本番の校正器（renorm キーなし＝比例配分）を想定している"
    pred["p_prop"] = apply_isotonic_calibration(pred, calib)["win_place_prob"].values
    pred["p_logit"] = apply_isotonic_calibration(pred, {**calib, "renorm": "logit"})["win_place_prob"].values
    pred.to_parquet(out / "preds.parquet", index=False)
    print("preds", len(pred), pred["race_id"].nunique(), flush=True)

    race_ids = pred["race_id"].unique().tolist()
    fetch_place_odds(PROJECT_ID, race_ids).to_parquet(out / "place_odds.parquet", index=False)
    fetch_combo_odds(PROJECT_ID, race_ids).to_parquet(out / "combo_odds.parquet", index=False)
    _fetch_all_payouts(PROJECT_ID, datetime.date.fromisoformat(START),
                       datetime.date.fromisoformat(END)).to_parquet(out / "payouts.parquet", index=False)
    print("market saved", flush=True)


# ---------------------------------------------------------------------------
# 確率の当てはまり（払戻を使わない）
# ---------------------------------------------------------------------------

def harville_tensors(q: np.ndarray, gamma: float) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Henery 補正つき Harville の (1着確率, P(a1着,b2着), P(a1着,b2着,c3着)) を行列で返す"""
    w = np.clip(q, 1e-12, None) ** gamma
    w = w / w.sum()
    n = len(w)
    win = w.copy()
    rem1 = np.clip(1.0 - w, 1e-12, None)
    p12 = w[:, None] * w[None, :] / rem1[:, None]
    np.fill_diagonal(p12, 0.0)
    rem2 = np.clip(1.0 - w[:, None] - w[None, :], 1e-12, None)
    p123 = p12[:, :, None] * w[None, None, :] / rem2[:, :, None]
    idx = np.arange(n)
    # 3着の馬 c は 1着 a・2着 b と別の馬（a≠b は p12 の対角 0 で保証済み）
    p123 *= (idx[None, None, :] != idx[:, None, None]) & (idx[None, None, :] != idx[None, :, None])
    return win, p12, p123


def pair_tables(q: np.ndarray, gamma: float) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """(1着確率, ワイド的中確率 P(i,j とも3着内), 馬連的中確率 P({i,j}=1・2着)) を n×n で返す"""
    win, p12, p123 = harville_tensors(q, gamma)
    # 3頭の集合 {a,b,c} が上位3頭になる確率は6通りの並びの和。ペア {i,j} は全ての c で足す
    s = p123 + p123.transpose(0, 2, 1) + p123.transpose(1, 0, 2) + p123.transpose(1, 2, 0) \
        + p123.transpose(2, 0, 1) + p123.transpose(2, 1, 0)
    wide = s.sum(axis=2)
    np.fill_diagonal(wide, 0.0)
    umaren = p12 + p12.T
    return win, wide, umaren


def _bin_table(prob: np.ndarray, y: np.ndarray) -> list[dict]:
    b = pd.cut(prob, PROB_BINS)
    g = pd.DataFrame({"b": b, "p": prob, "y": y}).groupby("b", observed=True).agg(
        n=("y", "size"), pred=("p", "mean"), actual=("y", "mean"))
    return [{"bin": str(i), "n": int(r.n), "pred": float(r.pred), "actual": float(r.actual)}
            for i, r in g.iterrows()]


def _scores(prob: np.ndarray, y: np.ndarray) -> dict:
    p = np.clip(prob, 1e-6, 1 - 1e-6)
    return {"n": int(len(y)), "brier": float(np.mean((p - y) ** 2)),
            "logloss": float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p))),
            "mean_pred": float(p.mean()), "mean_actual": float(y.mean())}


def probfit_rows(pred: pd.DataFrame, odds: pd.DataFrame, combo: pd.DataFrame, top_n: int) -> dict:
    """レースごとに 馬単位（1着）・ペア単位（ワイド・馬連）の予測と結果の行を作る"""
    from src.backtest.combo_probability import invert_win_probabilities

    wo = odds.set_index(["race_id", "horse_number"])["win_odds"] if "win_odds" in odds else None
    co = combo[combo["bet_type"].isin(["wide", "umaren"])].copy()
    co["key"] = list(zip(co["race_id"].astype(str), co["bet_type"],
                         np.minimum(co["horse_number_1"], co["horse_number_2"]).astype(int),
                         np.maximum(co["horse_number_1"], co["horse_number_2"]).astype(int)))
    co_map = dict(zip(co["key"], co["odds_value"].astype(float)))
    horses, pairs = [], []
    for race_id, g in pred.groupby("race_id", sort=False):
        g = g[g["finish_position"].fillna(0) > 0]  # 取消・除外は出走していない
        n = len(g)
        if n < 5:
            continue
        hn = g["horse_number"].astype(int).values
        fp = g["finish_position"].astype(int).values
        period = period_of(g["race_date"].iloc[:1])[0]
        rank = (-g["p_prop"].values).argsort().argsort() + 1
        # 市場の勝率（単勝オッズの逆数を正規化。控除率を除く）
        mwin = np.full(n, np.nan)
        if wo is not None:
            v = np.array([wo.get((race_id, h), np.nan) for h in hn], dtype=float)
            if np.all(v > 0):
                mwin = (1 / v) / np.sum(1 / v)
        for calib in CALIBS:
            p = g[f"p_{calib}"].values.astype(float)
            # 取消馬を除いた出走馬で sum=3 にそろえる（strategy.py の Harville 経路と同じ近似）
            p = np.clip(p * 3.0 / p.sum(), None, 0.99)
            for gamma in GAMMAS:
                q = invert_win_probabilities(p, gamma=gamma)
                win, wide, umaren = pair_tables(q, gamma)
                for k in range(n):
                    horses.append((race_id, period, calib, gamma, rank[k], win[k], mwin[k], p[k] / 3.0,
                                   int(fp[k] == 1)))
                for i in range(n):
                    for j in range(i + 1, n):
                        top = rank[i] <= top_n and rank[j] <= top_n
                        y_w = int(fp[i] <= 3 and fp[j] <= 3)
                        y_u = int(fp[i] <= 2 and fp[j] <= 2)
                        a, b = min(hn[i], hn[j]), max(hn[i], hn[j])
                        ow = co_map.get((race_id, "wide", a, b), np.nan)
                        ou = co_map.get((race_id, "umaren", a, b), np.nan)
                        pairs.append((race_id, period, calib, gamma, top, p[i] * p[j], wide[i, j], umaren[i, j],
                                      WIDE_PAYBACK / ow if ow > 0 else np.nan,
                                      WIDE_PAYBACK / ou if ou > 0 else np.nan, y_w, y_u))
    h = pd.DataFrame(horses, columns=["race_id", "period", "calib", "gamma", "rank", "p_win", "p_mkt", "p_naive",
                                      "y_win"])
    pr = pd.DataFrame(pairs, columns=["race_id", "period", "calib", "gamma", "top", "p_indep", "p_wide",
                                      "p_umaren", "p_mkt_wide", "p_mkt_umaren", "y_wide", "y_umaren"])
    return {"horses": h, "pairs": pr}


def run_probfit(out: Path) -> None:
    import yaml

    cfg = yaml.safe_load(open(ROOT / "config" / "strategy_config.yaml"))
    pred = pd.read_parquet(out / "preds.parquet")
    odds = pd.read_parquet(out / "place_odds.parquet")
    combo = pd.read_parquet(out / "combo_odds.parquet")
    odds["race_id"] = odds["race_id"].astype(str)
    rows = probfit_rows(pred, odds, combo, int(cfg["top_n"]))
    rows["horses"].to_parquet(out / "probfit_horses.parquet", index=False)
    rows["pairs"].to_parquet(out / "probfit_pairs.parquet", index=False)
    summarize_probfit(out)


def summarize_probfit(out: Path) -> None:
    h = pd.read_parquet(out / "probfit_horses.parquet")
    pr = pd.read_parquet(out / "probfit_pairs.parquet")
    res: dict = {"win": [], "pair": [], "reliability": {}, "race_sum": []}
    for (period, calib, gamma), g in h.groupby(["period", "calib", "gamma"]):
        y = g["y_win"].values
        rows = {"harville_q": g["p_win"].values, "naive_p/3": g["p_naive"].values}
        ok = g["p_mkt"].notna().values
        for name, p in rows.items():
            res["win"].append({"period": period, "calib": calib, "gamma": gamma, "prob": name, **_scores(p, y),
                               **{f"mkt_rows_{k}": v for k, v in _scores(p[ok], y[ok]).items() if k == "brier"}})
        if gamma == 1.0:
            res["win"].append({"period": period, "calib": calib, "gamma": None, "prob": "market",
                               **_scores(g.loc[ok, "p_mkt"].values, y[ok])})
            top1 = g[g["rank"] == 1]
            res["reliability"][f"win_top1|{period}|{calib}"] = {
                "pred": float(top1["p_win"].mean()), "actual": float(top1["y_win"].mean()), "n": int(len(top1))}
        res["reliability"][f"win|{period}|{calib}|{gamma}"] = _bin_table(g["p_win"].values, y)
    for (period, calib, gamma), g in pr.groupby(["period", "calib", "gamma"]):
        for scope, s in (("all", g), ("top_n", g[g["top"]])):
            yw, yu = s["y_wide"].values, s["y_umaren"].values
            cand = {"wide|harville": (s["p_wide"].values, yw), "umaren|harville": (s["p_umaren"].values, yu)}
            if gamma == 1.0:
                cand["wide|indep"] = (s["p_indep"].values, yw)
                okw, oku = s["p_mkt_wide"].notna().values, s["p_mkt_umaren"].notna().values
                cand["wide|market"] = (s.loc[okw, "p_mkt_wide"].values, yw[okw])
                cand["umaren|market"] = (s.loc[oku, "p_mkt_umaren"].values, yu[oku])
            for name, (p, y) in cand.items():
                res["pair"].append({"period": period, "calib": calib, "gamma": gamma, "scope": scope,
                                    "prob": name, **_scores(p, y)})
                if scope == "top_n":
                    res["reliability"][f"{name}|{period}|{calib}|{gamma}"] = _bin_table(p, y)
        if gamma == 1.0:
            rs = g.groupby("race_id").agg(indep=("p_indep", "sum"), harville=("p_wide", "sum"))
            res["race_sum"].append({"period": period, "calib": calib, "indep_mean": float(rs["indep"].mean()),
                                    "harville_mean": float(rs["harville"].mean()), "theory": 3.0})
    (out / "probfit.json").write_text(json.dumps(res, ensure_ascii=False, indent=2))
    with pd.option_context("display.width", 200, "display.max_rows", 200):
        print(pd.DataFrame(res["win"]).round(5).to_string())
        print(pd.DataFrame(res["pair"]).round(5).to_string())
        print(pd.DataFrame(res["race_sum"]).round(3).to_string())


# ---------------------------------------------------------------------------
# バックテスト（固定グリッド・対応比較）
# ---------------------------------------------------------------------------

def strategy_grid(cfg: dict) -> list[dict]:
    """本番パラメータ・閾値 5×3・候補頭数の前後（再最適化どうしの比較はぶれが大きいため・#471）

    独立積はワイドの確率を高めに出すので、同じ閾値でも Harville より多く買う。買う量をそろえて
    比べられるよう、期待値の閾値は広め（1.0〜2.4）に振る"""
    er0, mp0, tn0 = cfg["expected_return_threshold"], cfg["min_prob_threshold"], int(cfg["top_n"])
    grid = [{"name": "prod", "er": er0, "mp": mp0, "top_n": tn0}]
    grid += [{"name": f"er{er}_mp{mp}", "er": er, "mp": mp, "top_n": tn0}
             for er in (1.0, 1.2, 1.5, 1.9, 2.4) for mp in (0.1, 0.2, 0.3)]
    grid += [{"name": f"prod_top{tn}", "er": er0, "mp": mp0, "top_n": tn} for tn in (3, 6) if tn != tn0]
    return grid


def backtest_task(out: str, calib: str, method: str) -> pd.DataFrame:
    import yaml

    from src.backtest.strategy_optimizer import StrategyOptimizer

    cfg = yaml.safe_load(open(ROOT / "config" / "strategy_config.yaml"))
    o = Path(out)
    pred = pd.read_parquet(o / "preds.parquet")
    odds = pd.read_parquet(o / "place_odds.parquet")
    odds["race_id"] = odds["race_id"].astype(str)
    combo = pd.read_parquet(o / "combo_odds.parquet")
    combo = combo[combo["bet_type"].isin(cfg["enabled_bet_types"])].reset_index(drop=True)
    combo["race_id"] = combo["race_id"].astype(str).astype("category")
    payouts = pd.read_parquet(o / "payouts.parquet")
    p = pred.assign(win_place_prob=pred[f"p_{calib}"])
    ocols = ["race_id", "horse_number", "place_odds"] + (["win_odds"] if "win_odds" in odds else [])
    p = p.merge(odds[ocols], on=["race_id", "horse_number"], how="left")
    use_h, gamma = METHODS[method]
    opt = StrategyOptimizer(predictions_df=p, payouts_df=payouts, combo_odds_df=combo,
                            budget_per_race=cfg["budget_per_race"], enabled_bet_types=cfg["enabled_bet_types"],
                            use_harville=use_h)
    frames = []
    for g in strategy_grid(cfg):
        hist, _ = opt._run_simulation(expected_return_threshold=g["er"], min_prob_threshold=g["mp"],
                                      prob_weight_r=1.0, top_n=g["top_n"], max_wide_odds=cfg.get("max_wide_odds"),
                                      gamma=gamma, min_bet_amount=cfg.get("min_bet_amount", 100))
        if len(hist) == 0:
            continue
        frames.append(hist[["race_id", "race_date", "bet_type", "horse_numbers", "bet_amount", "return_amount",
                            "is_hit"]].assign(calib=calib, method=method, strategy=g["name"]))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def run_backtest(out: Path, workers: int) -> None:
    from concurrent.futures import ProcessPoolExecutor, as_completed

    tasks = [(c, m) for c in CALIBS for m in METHODS]
    frames = []
    with ProcessPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(backtest_task, str(out), c, m): (c, m) for c, m in tasks}
        for fut in as_completed(futs):
            df = fut.result()
            frames.append(df)
            print(*futs[fut], len(df), flush=True)
    pd.concat(frames, ignore_index=True).to_parquet(out / "bets.parquet", index=False)


def _rr(bet: np.ndarray, ret: np.ndarray) -> float:
    return 100.0 * ret.sum() / bet.sum() if bet.sum() > 0 else np.nan


def run_summary(out: Path, n_boot: int = 2000) -> None:
    import yaml

    cfg = yaml.safe_load(open(ROOT / "config" / "strategy_config.yaml"))
    order = [g["name"] for g in strategy_grid(cfg)]
    bets = pd.read_parquet(out / "bets.parquet")
    bets["period"] = period_of(bets["race_date"])
    # レース単位に集計（ブートストラップの単位）
    per_race = bets.groupby(["period", "calib", "method", "strategy", "race_id"]).agg(
        bet=("bet_amount", "sum"), ret=("return_amount", "sum"), n=("bet_amount", "size")).reset_index()
    rng = np.random.default_rng(0)
    rows = []
    for (period, calib, strategy), g in per_race.groupby(["period", "calib", "strategy"]):
        races = np.array(sorted(g["race_id"].unique()))
        wide = g.pivot_table(index="race_id", columns="method", values=["bet", "ret"], fill_value=0.0).reindex(races,
                                                                                                             fill_value=0.0)
        boot_idx = rng.integers(0, len(races), size=(n_boot, len(races)))
        for method in METHODS:
            if ("bet", method) not in wide:
                continue
            b, r = wide[("bet", method)].values, wide[("ret", method)].values
            row = {"period": period, "calib": calib, "strategy": strategy, "method": method,
                   "rr": _rr(b, r), "bet": float(b.sum()), "races": int((b > 0).sum()),
                   "bets": int(g.loc[g["method"] == method, "n"].sum())}
            if method != "indep" and ("bet", "indep") in wide:
                b0, r0 = wide[("bet", "indep")].values, wide[("ret", "indep")].values
                row["d_rr"] = row["rr"] - _rr(b0, r0)
                bs = [_rr(b[ix], r[ix]) - _rr(b0[ix], r0[ix]) for ix in boot_idx]
                row["d_lo"], row["d_hi"] = np.nanpercentile(bs, [2.5, 97.5])
            rows.append(row)
    s = pd.DataFrame(rows)
    s["strategy"] = pd.Categorical(s["strategy"], order, ordered=True)
    s = s.sort_values(["period", "calib", "strategy", "method"])
    s.to_csv(out / "backtest_summary.csv", index=False)
    # 券種別の内訳（本番パラメータ）
    bt = bets[bets["strategy"] == "prod"].groupby(["period", "calib", "method", "bet_type"]).agg(
        bets=("bet_amount", "size"), bet=("bet_amount", "sum"), ret=("return_amount", "sum"),
        hit=("is_hit", "mean")).reset_index()
    bt["rr"] = 100 * bt["ret"] / bt["bet"]
    bt.to_csv(out / "backtest_by_type.csv", index=False)
    # 固定グリッド全体（prod 以外の 11 点）の対応差の平均
    agg = s[(s["method"] != "indep")].groupby(["period", "calib", "method"]).agg(
        d_rr_mean=("d_rr", "mean"), d_rr_median=("d_rr", "median"), n_pos=("d_rr", lambda x: int((x > 0).sum())),
        n=("d_rr", "size")).reset_index()
    agg.to_csv(out / "backtest_paired.csv", index=False)
    matched = volume_matched(s)
    matched.to_csv(out / "backtest_volume_matched.csv", index=False)
    with pd.option_context("display.width", 220, "display.max_rows", 400):
        print(s.round(2).to_string(index=False))
        print(bt.round(2).to_string(index=False))
        print(agg.round(2).to_string(index=False))
        print(matched.round(2).to_string(index=False))


def volume_matched(s: pd.DataFrame) -> pd.DataFrame:
    """買う量をそろえた比較: Harville の各グリッド点に、同じ min_prob で賭け金総額が最も近い独立積の点を対応させる

    同じ閾値どうしの比較では、独立積がワイドの確率を高めに出すぶん多く買うため、回収率の差に
    「買う量の違い」が混ざる。賭け金総額をそろえると、確率の出し方そのものの差に近づく。
    """
    rows = []
    grid = s[s["strategy"].astype(str).str.startswith("er")].copy()
    grid["mp"] = grid["strategy"].astype(str).str.extract(r"_mp([\d.]+)")[0].astype(float)
    for (period, calib, mp), g in grid.groupby(["period", "calib", "mp"]):
        ind = g[g["method"] == "indep"]
        for _, h in g[g["method"] == "harville"].iterrows():
            j = ind.iloc[(ind["bet"] - h["bet"]).abs().argsort().iloc[0]]
            rows.append({"period": period, "calib": calib, "harville": h["strategy"], "indep": j["strategy"],
                         "bet_h": h["bet"], "bet_i": j["bet"], "rr_h": h["rr"], "rr_i": j["rr"],
                         "d_rr": h["rr"] - j["rr"]})
    m = pd.DataFrame(rows)
    # 賭け金の差が 2 割を超える組は「そろっていない」ので集計から外す
    m["matched"] = (m["bet_h"] / m["bet_i"]).between(0.8, 1.25)
    return m


def main() -> None:
    cmd, out = sys.argv[1], Path(sys.argv[2])
    if cmd == "fetch":
        run_fetch(out, sys.argv[3], sys.argv[4])
    elif cmd == "probfit":
        run_probfit(out)
    elif cmd == "probfit-summary":
        summarize_probfit(out)
    elif cmd == "backtest":
        run_backtest(out, int(sys.argv[3]) if len(sys.argv) > 3 else 8)
    elif cmd == "summary":
        run_summary(out)
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
