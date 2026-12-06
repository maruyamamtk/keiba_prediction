"""再最適化した戦略パラメータを、最適化期間とホールドアウトで確かめる（Issue #521）。

#512 のキャッシュ（本番モデル 20260927・本番の校正・単複/組み合わせオッズ・払戻）で、
`StrategyOptimizer._run_simulation`（#519 修正後の精算）を回す。BigQuery の training_data は使わない。

各候補について、パラメータの周り（期待値の閾値 ×0.9〜1.1、確率の下限 ±0.03、候補頭数 ±1）の点も回し、
1点だけ突出していないか（近傍の回収率の中央値・100% を超える点の割合）を見る。

usage:
  .venv/bin/python scripts/reoptimize_check.py <out> <name>=<strategy_config.yaml>[:harville] ...
  .venv/bin/python scripts/reoptimize_check.py fetch <cache> <model_path> <start> <end>
      新しいモデル・期間で、#512 と同じ形のキャッシュ（preds / place_odds / combo_odds / payouts）を作る。
      使うときは SRC=<cache> SPLIT=<ホールドアウトの開始日> を環境変数で渡す
"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from role_strategy_ab import BUDGET, SPLIT, _load  # noqa: E402



def fetch(cache: Path, model_path: str, start: str, end: str) -> None:
    import datetime

    from optimize_strategy import build_optimizer_inputs
    from run_backtest import _fetch_all_payouts

    project = "keiba-prediction-1768734113"
    s, e = datetime.date.fromisoformat(start), datetime.date.fromisoformat(end)
    cache.mkdir(parents=True, exist_ok=True)
    pred, _, combo = build_optimizer_inputs(project, model_path, s, e)
    pred["race_id"] = pred["race_id"].astype(str)
    pred.assign(p_prop=pred["win_place_prob"])[
        ["race_id", "race_date", "horse_id", "horse_number", "finish_position", "p_prop"]
    ].to_parquet(cache / "preds.parquet", index=False)
    pred[["race_id", "horse_number", "place_odds", "win_odds"]].to_parquet(cache / "place_odds.parquet", index=False)
    combo.to_parquet(cache / "combo_odds.parquet", index=False)
    _fetch_all_payouts(project, s, e).to_parquet(cache / "payouts.parquet", index=False)
    print("cache", len(pred), pred["race_id"].nunique(), flush=True)


def neighbors(er: float, mp: float, tn: int) -> list[tuple[str, float, float, int]]:
    pts = [("center", er, mp, tn)]
    for f in (0.9, 0.95, 1.05, 1.1):
        for dm in (-0.03, 0.0, 0.03):
            for dt in (-1, 0, 1):
                pts.append((f"er{f}_mp{dm:+}_tn{dt:+}", er * f, max(0.1, mp + dm), max(2, tn + dt)))
    for dm in (-0.03, 0.03):
        for dt in (-1, 0, 1):
            pts.append((f"er1.0_mp{dm:+}_tn{dt:+}", er, max(0.1, mp + dm), max(2, tn + dt)))
    for dt in (-1, 1):
        pts.append((f"er1.0_mp+0.0_tn{dt:+}", er, mp, max(2, tn + dt)))
    return pts


def task(name: str, cfg: dict, use_harville: bool) -> pd.DataFrame:
    from src.backtest.strategy_optimizer import StrategyOptimizer

    p, combo, payouts = _load()
    combo = combo[combo["bet_type"].isin(cfg["enabled_bet_types"])].reset_index(drop=True)
    combo["race_id"] = combo["race_id"].astype("category")
    opt = StrategyOptimizer(predictions_df=p, payouts_df=payouts, combo_odds_df=combo,
                            budget_per_race=cfg.get("budget_per_race", BUDGET),
                            enabled_bet_types=cfg["enabled_bet_types"], use_harville=use_harville)
    frames = []
    for pt, er, mp, tn in neighbors(cfg["expected_return_threshold"], cfg["min_prob_threshold"], int(cfg["top_n"])):
        hist, _ = opt._run_simulation(expected_return_threshold=er, min_prob_threshold=mp, prob_weight_r=1.0,
                                      top_n=tn, max_wide_odds=cfg.get("max_wide_odds"), gamma=1.0,
                                      min_bet_amount=cfg.get("min_bet_amount", 100))
        if len(hist):
            frames.append(hist[["race_id", "race_date", "bet_type", "bet_amount", "return_amount"]]
                          .assign(config=name, point=pt, er=er, mp=mp, top_n=tn))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def _metrics(x: pd.DataFrame) -> dict:
    g = x.groupby("race_id", sort=True).agg(s=("bet_amount", "sum"), r=("return_amount", "sum"),
                                            d=("race_date", "first")).sort_values("d")
    pnl = np.cumsum(g["r"].to_numpy() - g["s"].to_numpy())
    dd = float((np.maximum.accumulate(np.concatenate([[0], pnl]))[1:] - pnl).max()) if len(pnl) else 0.0
    return {"bets": len(x), "races": len(g), "stake": g["s"].sum(),
            "roi": g["r"].sum() / g["s"].sum() * 100 if g["s"].sum() else np.nan,
            "hit_rate": float((x["return_amount"] > 0).mean() * 100) if len(x) else np.nan, "max_dd_yen": dd}


def main() -> None:
    from concurrent.futures import ProcessPoolExecutor

    if sys.argv[1] == "fetch":
        fetch(Path(sys.argv[2]), *sys.argv[3:6])
        return
    out = Path(sys.argv[1])
    out.mkdir(parents=True, exist_ok=True)
    specs = []
    for a in sys.argv[2:]:
        if a.startswith("--"):
            continue
        name, rest = a.split("=", 1)
        path, _, mode = rest.partition(":")
        cfg = yaml.safe_load(open(path))
        specs.append((name, cfg, mode == "harville" or bool(cfg.get("use_harville"))))
    with ProcessPoolExecutor(max_workers=min(6, len(specs))) as ex:
        frames = list(ex.map(task, *zip(*specs)))
    b = pd.concat(frames, ignore_index=True)
    b["period"] = np.where(pd.to_datetime(b["race_date"]) >= pd.Timestamp(SPLIT), "holdout", "search")
    b.to_parquet(out / "bets.parquet", index=False)
    rows = []
    for (name, pt, period), x in b.groupby(["config", "point", "period"]):
        rows.append({"config": name, "point": pt, "period": period, "er": x["er"].iloc[0], "mp": x["mp"].iloc[0],
                     "top_n": x["top_n"].iloc[0], **_metrics(x)})
        for bt, y in x.groupby("bet_type"):
            rows.append({"config": name, "point": pt + f"|{bt}", "period": period, **_metrics(y)})
    s = pd.DataFrame(rows)
    s.to_csv(out / "summary.csv", index=False)
    pd.set_option("display.width", 250)
    c = s[s["point"].str.startswith("center")]
    print(c.round(2).to_string())
    nb = s[~s["point"].str.contains(r"\|")]
    agg = nb.groupby(["config", "period"]).agg(n=("roi", "size"), median=("roi", "median"),
                                               q25=("roi", lambda v: v.quantile(0.25)),
                                               gt100=("roi", lambda v: (v > 100).mean()))
    print(agg.round(2).to_string())


if __name__ == "__main__":
    main()
