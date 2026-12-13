"""Issue #550: 直近期間の 0927・1207 の予測と本番相当のオッズ・払戻をキャッシュする。

出力（~/.cache/keiba_prediction/issue550/recent）:
  preds.parquet      race_id, race_date, horse_id, horse_number, finish_position, p0927, p1207, p_ens
  place_odds.parquet race_id, horse_number, place_odds, win_odds（predictions.daily_odds → raw.odds）
  combo_odds.parquet ワイド・馬連（daily_odds_combo → raw.combo_odds。払戻のフォールバックは除く）
  payouts.parquet    raw.payouts の確定払戻

usage: .venv/bin/python scripts/fetch_issue550.py <start> <end>
"""

import datetime

import pandas as pd
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from optimize_strategy import build_optimizer_inputs  # noqa: E402
from run_backtest import _fetch_all_payouts  # noqa: E402

PROJECT = "keiba-prediction-1768734113"
MODELS = Path.home() / ".cache/keiba_prediction/model_diff_1207"
OUT = Path.home() / ".cache/keiba_prediction/issue550/recent"


def main() -> None:
    s, e = (datetime.date.fromisoformat(x) for x in sys.argv[1:3])
    OUT.mkdir(parents=True, exist_ok=True)
    preds = {}
    combo = None
    for v in ("20260927", "20261207"):
        pred, _, c = build_optimizer_inputs(PROJECT, str(MODELS / v / f"lgbm_ranker_multi_{v}.txt"), s, e)
        pred["race_id"] = pred["race_id"].astype(str)
        preds[v] = pred
        combo = c
    base = preds["20260927"]
    out = base[["race_id", "race_date", "horse_id", "horse_number", "finish_position"]].copy()
    out["p0927"] = base["win_place_prob"].to_numpy()
    p12 = preds["20261207"].set_index(["race_id", "horse_number"])["win_place_prob"]
    out["p1207"] = p12.reindex(list(zip(out.race_id, out.horse_number))).to_numpy()
    out["p_ens"] = (out["p0927"] + out["p1207"]) / 2
    out["race_date"] = pd.to_datetime(out["race_date"].astype(str))
    out.to_parquet(OUT / "preds.parquet", index=False)
    base[["race_id", "horse_number", "place_odds", "win_odds"]].to_parquet(OUT / "place_odds.parquet", index=False)
    combo.to_parquet(OUT / "combo_odds.parquet", index=False)
    _fetch_all_payouts(PROJECT, s, e).to_parquet(OUT / "payouts.parquet", index=False)
    print("cache", len(out), out.race_id.nunique(), out[["p0927", "p1207"]].isna().sum().to_dict(), flush=True)


if __name__ == "__main__":
    main()
