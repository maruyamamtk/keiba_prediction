"""
Issue #549: 再学習版モデル（20260927・20261207）の複勝率アンサンブルの A/B

入力（scripts/analyze_model_diff*.py と run_backtest.py の出力）:
  ~/.cache/keiba_prediction/model_diff_1207/pred_both.parquet  … 両モデルの校正後確率（p0927_nan は 6列 NaN の本番相当）
  ~/.cache/keiba_prediction/model_diff_1207/td.parquet         … training_data（07-18〜12-13）
  ~/.cache/keiba_prediction/model_diff_1207/bt_2026*.csv       … 10-16〜12-06 の単体バックテスト
  ~/.cache/keiba_prediction/issue549/bt_*.csv                   … アンサンブルと 07-18〜10-15 のバックテスト

やること:
  1. 実装（src/models/ensemble.py）で両モデルの確率を作り直し、キャッシュの p0927_nan・p1207 と一致するか確かめる
  2. 期間 B（10-16〜12-06・両モデル未見）と A（07-18〜10-15・1207 の校正期間）で
     0927 単体・1207 単体・平均の Brier・logloss・NDCG@5・AUC・ECE・信頼性曲線を比べ、
     差にレース単位のブートストラップ区間（2000回）を付ける
  3. バックテスト: 回収率（区間）・買い目の数・モデルを入れ替えたときの買い目の入れ替わり率

出力: ~/.cache/keiba_prediction/issue549/ab.json（docs/ensemble_issue549/results/ にコピーする）

Usage:
    .venv/bin/python scripts/analyze_ensemble_549.py
"""

import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.models.ensemble import load_rankers, predict_ensemble  # noqa: E402
from src.models.train import evaluate_predictions, load_config  # noqa: E402

SRC = Path.home() / ".cache/keiba_prediction/model_diff_1207"
OUT = Path.home() / ".cache/keiba_prediction/issue549"
PERIODS = {
    "B": ("2026-10-16", "2026-12-06", "両モデル未見"),
    "A": ("2026-07-18", "2026-10-15", "1207 の校正期間・0927 の test 期間（参考）"),
}
N_BOOT = 2000
EPS = 1e-6


def read_parquet(path: Path, columns: list[str] | None = None) -> pd.DataFrame:
    """dbdate 型の列を文字列にして読む（pandas が dbdate を解釈できないため）"""
    table = pq.read_table(path, columns=columns)
    for i, f in enumerate(table.schema):
        if f.type.equals(__import__("pyarrow").date32()):
            table = table.set_column(i, f.name, table.column(i).cast("string"))
    df = table.to_pandas()
    if "race_date" in df.columns:
        df["race_date"] = df["race_date"].astype(str)
    return df


def check_reproduction(config: dict) -> dict:
    """実装の predict_ensemble でキャッシュの確率を再現できるか（10-16〜12-06）"""
    td = read_parquet(SRC / "td.parquet")
    td = td[(td.race_date >= "2026-10-16") & (td.race_date <= "2026-12-06")].reset_index(drop=True)
    paths = [str(SRC / v / f"lgbm_ranker_multi_{v}.txt") for v in ("20260927", "20261207")]
    rankers = load_rankers(paths, "", "")
    ens = predict_ensemble(td, rankers, config)
    single = predict_ensemble(td, rankers[1:], config)
    got = td[["race_id", "horse_number"]].join(ens)
    got["p1207_single"] = single["win_place_prob"]
    pb = read_parquet(SRC / "pred_both.parquet", ["race_id", "horse_number", "p0927_nan", "p1207"])
    m = got.merge(pb, on=["race_id", "horse_number"], how="inner")
    return {
        "rows": int(len(m)),
        "max_abs_diff_0927": float((m.prob_20260927 - m.p0927_nan).abs().max()),
        "max_abs_diff_1207": float((m.prob_20261207 - m.p1207).abs().max()),
        "max_abs_diff_1207_single": float((m.p1207_single - m.p1207).abs().max()),
        "max_abs_diff_mean": float((m.win_place_prob - (m.p0927_nan + m.p1207) / 2).abs().max()),
    }


def per_race_stats(d: pd.DataFrame, col: str) -> pd.DataFrame:
    """レースごとの Brier・logloss の合計と NDCG@5（ブートストラップ用）"""
    y = d["y"].to_numpy(float)
    p = d[col].to_numpy(float)
    pc = np.clip(p, EPS, 1 - EPS)
    tmp = pd.DataFrame({
        "race_id": d["race_id"].to_numpy(),
        "brier": (p - y) ** 2,
        "ll": -(y * np.log(pc) + (1 - y) * np.log(1 - pc)),
    })
    agg = tmp.groupby("race_id", sort=False).sum()
    agg["n"] = tmp.groupby("race_id", sort=False).size()
    ndcg = {}
    for rid, g in d.groupby("race_id", sort=False):
        ndcg[rid] = evaluate_predictions(g["finish_position"].to_numpy(int), g[col].to_numpy(float), [len(g)], ks=(5,))["ndcg@5"]
    agg["ndcg5"] = pd.Series(ndcg)
    return agg


def ece(p: np.ndarray, y: np.ndarray, bins: int = 20) -> float:
    edges = np.quantile(p, np.linspace(0, 1, bins + 1))
    idx = np.clip(np.searchsorted(edges, p, side="right") - 1, 0, bins - 1)
    total = 0.0
    for b in range(bins):
        m = idx == b
        if m.any():
            total += m.sum() * abs(p[m].mean() - y[m].mean())
    return total / len(p)


def reliability(p: np.ndarray, y: np.ndarray) -> list[dict]:
    bins = [0, 0.05, 0.1, 0.15, 0.2, 0.3, 0.4, 0.5, 0.6, 0.8, 1.0]
    cut = pd.cut(p, bins, include_lowest=True)
    df = pd.DataFrame({"bin": cut, "p": p, "y": y}).groupby("bin", observed=True).agg(n=("y", "size"), pred=("p", "mean"), obs=("y", "mean"))
    return [{"bin": str(k), **{c: float(v) for c, v in r.items()}} for k, r in df.iterrows()]


def evaluate_period(pb: pd.DataFrame, start: str, end: str, rng: np.random.Generator) -> dict:
    d = pb[(pb.race_date >= start) & (pb.race_date <= end)].copy()
    d = d[d.finish_position.notna()]
    d["finish_position"] = d["finish_position"].astype(int)
    d = d[d.finish_position >= 1]  # 取消・除外（着順0）は除く（Issue #472）
    d["y"] = (d.finish_position <= 3).astype(float)
    d = d.sort_values(["race_id", "horse_number"]).reset_index(drop=True)

    cols = {"0927": "p0927_nan", "1207": "p1207", "ensemble": "p_ens"}
    out: dict = {"races": int(d.race_id.nunique()), "horses": int(len(d)), "models": {}}
    stats = {}
    for name, col in cols.items():
        s = per_race_stats(d, col)
        stats[name] = s
        groups = d.groupby("race_id", sort=False).size().tolist()
        auc = evaluate_predictions(d["finish_position"].to_numpy(int), d[col].to_numpy(float), groups, ks=(5,))["auc"]
        p = d[col].to_numpy(float)
        out["models"][name] = {
            "brier": float(s.brier.sum() / s.n.sum()),
            "logloss": float(s.ll.sum() / s.n.sum()),
            "ndcg5": float(s.ndcg5.mean()),
            "auc": auc,
            "ece": ece(p, d["y"].to_numpy()),
            "prob_std": float(p.std()),
            "reliability": reliability(p, d["y"].to_numpy()),
        }

    races = stats["ensemble"].index.to_numpy()
    boot_idx = rng.integers(0, len(races), size=(N_BOOT, len(races)))
    out["diff"] = {}
    for base in ("1207", "0927"):
        a, b = stats["ensemble"].loc[races], stats[base].loc[races]
        res = {}
        for metric in ("brier", "ll", "ndcg5"):
            if metric == "ndcg5":
                point = float(a.ndcg5.mean() - b.ndcg5.mean())
                diffs = (a.ndcg5.to_numpy() - b.ndcg5.to_numpy())[boot_idx].mean(axis=1)
            else:
                na = a.n.to_numpy()
                da = a[metric].to_numpy() - b[metric].to_numpy()
                point = float(da.sum() / na.sum())
                diffs = da[boot_idx].sum(axis=1) / na[boot_idx].sum(axis=1)
            lo, hi = np.percentile(diffs, [2.5, 97.5])
            res["logloss" if metric == "ll" else metric] = {
                "diff": point, "ci": [float(lo), float(hi)], "p_ens_better": float((diffs < 0).mean() if metric != "ndcg5" else (diffs > 0).mean()),
            }
        out["diff"][f"ensemble_minus_{base}"] = res
    return out


def bet_key(df: pd.DataFrame) -> set:
    return set(zip(df.race_id.astype(str), df.bet_type, df.horse_numbers.astype(str)))


def backtest_summary(path: Path, rng: np.random.Generator) -> dict:
    bt = pd.read_csv(path, dtype={"race_id": str})
    per_race = bt.groupby("race_id").agg(amt=("bet_amount", "sum"), ret=("return_amount", "sum"))
    idx = rng.integers(0, len(per_race), size=(N_BOOT, len(per_race)))
    rr = per_race.ret.to_numpy()[idx].sum(axis=1) / per_race.amt.to_numpy()[idx].sum(axis=1) * 100
    by = bt.groupby("bet_type").agg(n=("bet_amount", "size"), amt=("bet_amount", "sum"), ret=("return_amount", "sum"), hit=("is_hit", "sum"))
    by["rr"] = by.ret / by.amt * 100
    return {
        "races": int(per_race.shape[0]), "bets": int(len(bt)),
        "amt": float(bt.bet_amount.sum()), "ret": float(bt.return_amount.sum()),
        "recovery": float(bt.return_amount.sum() / bt.bet_amount.sum() * 100),
        "ci": [float(x) for x in np.percentile(rr, [2.5, 97.5])],
        "by": {k: {c: float(v) for c, v in r.items()} for k, r in by.iterrows()},
        "_keys": bet_key(bt),
    }


def turnover(a: set, b: set) -> dict:
    union = a | b
    return {"common": len(a & b), "union": len(union), "turnover": 1 - len(a & b) / len(union) if union else 0.0}


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(549)
    config = load_config()

    result: dict = {"reproduction": check_reproduction(config)}
    print("再現チェック:", result["reproduction"])

    pb = read_parquet(SRC / "pred_both.parquet")
    pb["p_ens"] = (pb["p0927_nan"] + pb["p1207"]) / 2
    result["periods"] = {}
    for key, (start, end, label) in PERIODS.items():
        r = evaluate_period(pb, start, end, rng)
        r["label"] = f"{start}〜{end}（{label}）"
        result["periods"][key] = r
        print(key, r["label"], {k: {m: round(v, 5) for m, v in x.items() if m != "reliability"} for k, x in r["models"].items()})
        print("  diff", json.dumps(r["diff"], ensure_ascii=False))

    bt_files = {
        "B": {"0927": SRC / "bt_20260927.csv", "1207": SRC / "bt_20261207.csv", "ensemble": OUT / "bt_ensemble_B.csv"},
        "A": {"0927": OUT / "bt_0927_A.csv", "1207": OUT / "bt_1207_A.csv", "ensemble": OUT / "bt_ensemble_A.csv"},
    }
    result["backtest"] = {}
    for key, files in bt_files.items():
        if not all(f.exists() for f in files.values()):
            print(f"バックテスト {key} のファイルが揃っていないので飛ばす")
            continue
        s = {name: backtest_summary(f, rng) for name, f in files.items()}
        result["backtest"][key] = {
            "models": {n: {k: v for k, v in x.items() if k != "_keys"} for n, x in s.items()},
            # 月次で 0927 単体 → 1207 単体に入れ替えたとき と 0927 単体 → 平均（1207 を加える）にしたときの入れ替わり
            "turnover_single_switch": turnover(s["0927"]["_keys"], s["1207"]["_keys"]),
            "turnover_add_to_ensemble": turnover(s["0927"]["_keys"], s["ensemble"]["_keys"]),
            "turnover_1207_vs_ensemble": turnover(s["1207"]["_keys"], s["ensemble"]["_keys"]),
        }
        print("backtest", key, json.dumps({n: {k: x[k] for k in ("bets", "recovery", "ci")} for n, x in result["backtest"][key]["models"].items()}, ensure_ascii=False))
        print("  turnover", {k: v for k, v in result["backtest"][key].items() if k.startswith("turnover")})

    (OUT / "ab.json").write_text(json.dumps(result, ensure_ascii=False, indent=1))
    print(f"保存: {OUT / 'ab.json'}")


if __name__ == "__main__":
    main()
