"""学習曲線: 学習データの量・新しさ・モデルの複雑さを変えたときの学習誤差と検証誤差（Issue #489）。

usage:
  MODEL_META=<meta.json> VALID_END=YYYY-MM-DD SEEDS=1,2,3,4,5,6 \
    .venv/bin/python scripts/learning_curve.py size <training_data.parquet> <出力フォルダ>
  MODEL_META=<meta.json> VALID_END=YYYY-MM-DD SEEDS=1,2,3 LEAVES=7,15,22,63,127 \
    .venv/bin/python scripts/learning_curve.py complexity <training_data.parquet> <出力フォルダ>
  .venv/bin/python scripts/learning_curve.py plot <出力フォルダ>

size: 学習期間を直近 1年 / 2年 / 4年 / 全期間に変える（recent_*）。あわせて、全期間から同じレース数だけ
  ランダムに間引いた案（thin_*）も学習し、「件数」と「新しさ」の効果を分ける。早期終了は本番と同じ。
complexity: num_leaves を変え、早期終了なしで num_boost_round まで学習し、途中のラウンドごとに評価する。

どちらも 20260927 本番モデルのパラメータで固定（チューニングなし）。指標は学習に使った行（train）と
検証期間（valid）の NDCG@5 / Recall@5 / AUC。同じ行での市場（base_odds 順）の値も出し、
データの難しさの違いを差し引けるようにする。
"""
from __future__ import annotations

import datetime
import gc
import json
import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

YEAR_WINDOWS: tuple[int, ...] = (1, 2, 4)
"""直近の学習期間（年）。これに全期間（all）を加える。"""

CHECKPOINTS: tuple[int, ...] = (10, 25, 50, 100, 150, 200, 300, 500, 750, 1000)
"""complexity で評価するラウンド数。"""

METRIC_KEYS: tuple[str, ...] = ("ndcg@5", "recall@5", "ndcg@3", "auc")


def race_table(race_ids: pd.Series, race_dates: pd.Series) -> pd.DataFrame:
    """行の race_id / race_date からレース単位の表（race_id, race_date）を作る。順序は初出順。"""
    t = pd.DataFrame({"race_id": race_ids.to_numpy(), "race_date": pd.to_datetime(race_dates).to_numpy()})
    return t.drop_duplicates("race_id").reset_index(drop=True)


def recent_races(races: pd.DataFrame, years: int | None) -> set:
    """学習期間の最終日から遡って years 年以内のレースの race_id。None なら全レース。"""
    if years is None:
        return set(races["race_id"])
    end = races["race_date"].max()
    start = end - pd.DateOffset(years=years)
    return set(races.loc[races["race_date"] > start, "race_id"])


def thin_races(races: pd.DataFrame, n: int, seed: int) -> set:
    """全期間からレースを n 件ランダムに選ぶ（期間の始まりは固定のまま件数だけ減らす）。"""
    if n >= len(races):
        return set(races["race_id"])
    rng = np.random.default_rng(seed)
    idx = rng.choice(len(races), size=n, replace=False)
    return set(races["race_id"].iloc[idx])


def size_arms(races: pd.DataFrame, seed: int) -> list[tuple[str, set]]:
    """size で学習する案（名前, 使うレース）の一覧。thin_* は recent_* と同じレース数。"""
    arms = []
    for y in YEAR_WINDOWS:
        arms.append((f"recent_{y}y", recent_races(races, y)))
    arms.append(("all", recent_races(races, None)))
    for y in YEAR_WINDOWS:
        n = len(arms[YEAR_WINDOWS.index(y)][1])
        arms.append((f"thin_{y}y", thin_races(races, n, seed)))
    return arms


def _load(path: str, valid_end: str):
    import db_dtypes  # noqa: F401

    from src.models.train import load_config, prepare_features_multi_label, split_train_valid_predict

    cfg = load_config()
    tr_cfg, dc = cfg["model"]["training"], cfg["data"]
    df = pd.read_parquet(path)
    train_df, valid_df, _ = split_train_valid_predict(
        df, datetime.date.fromisoformat(valid_end), tr_cfg["validation_months"])
    del df
    gc.collect()
    cats = dc.get("categorical_columns", [])
    X_tr, y_tr, g_tr = prepare_features_multi_label(train_df, dc["exclude_columns"], cats)
    X_va, y_va, g_va = prepare_features_multi_label(valid_df, dc["exclude_columns"], cats)
    cats = [c for c in cats if c in X_tr.columns] or None
    print("train", train_df.race_date.min(), train_df.race_date.max(), len(g_tr),
          "valid", valid_df.race_date.min(), valid_df.race_date.max(), len(g_va), flush=True)
    keep = ["race_id", "race_date", "finish_position", "base_odds"]
    return tr_cfg, cats, (X_tr, y_tr, train_df[keep].reset_index(drop=True)), \
        (X_va, y_va, g_va, valid_df[keep].reset_index(drop=True))


def _params(seed: int) -> dict:
    from src.models.lgbm_ranker_multi import LGBMRankerMultiConfig

    params = {**LGBMRankerMultiConfig().params, **json.load(open(os.environ["MODEL_META"]))["params"]}
    return {**params, "seed": seed, "bagging_seed": seed, "feature_fraction_seed": seed}


def _groups(meta: pd.DataFrame) -> list[int]:
    return meta.groupby("race_id", sort=False).size().tolist()


def _eval(meta: pd.DataFrame, pred: np.ndarray, groups: list[int], prefix: str) -> dict:
    from src.models.train import evaluate_predictions

    m = evaluate_predictions(meta["finish_position"].fillna(0).to_numpy(dtype=int), pred, groups)
    return {f"{prefix}_{k}": round(m[k], 5) for k in METRIC_KEYS}


def _market(meta: pd.DataFrame, groups: list[int], prefix: str) -> dict:
    from src.models.train import compute_market_metrics

    m = compute_market_metrics(meta, groups)
    return {f"{prefix}_market_{k}": round(m[k], 5) for k in METRIC_KEYS}


def run_size(path: str, out: Path) -> None:
    from src.models.lgbm_ranker_multi import LGBMRankerMulti, LGBMRankerMultiConfig

    valid_end = os.environ.get("VALID_END", "2026-11-29")
    seeds = [int(s) for s in os.environ.get("SEEDS", "1,2,3").split(",")]
    tr_cfg, cats, (X_tr, y_tr, m_tr), (X_va, y_va, g_va, m_va) = _load(path, valid_end)
    races = race_table(m_tr["race_id"], m_tr["race_date"])
    va_market = _market(m_va, g_va, "valid")
    rows = []
    for seed in seeds:
        for name, ids in size_arms(races, seed):
            mask = m_tr["race_id"].isin(ids).to_numpy()
            X, y, meta = X_tr[mask], y_tr[mask], m_tr[mask].reset_index(drop=True)
            g = _groups(meta)
            r = LGBMRankerMulti(LGBMRankerMultiConfig(
                params=_params(seed), num_boost_round=tr_cfg["num_boost_round"],
                early_stopping_rounds=tr_cfg["early_stopping_rounds"], log_evaluation=0))
            r.train(X, y, g, X_va, y_va, g_va, categorical_feature=cats)
            row = {"valid_end": valid_end, "arm": name, "seed": seed, "train_races": len(g),
                   "train_start": meta["race_date"].min(), "train_end": meta["race_date"].max(),
                   "best_iter": r.model.best_iteration,
                   **_eval(meta, r.predict(X), g, "train"), **_market(meta, g, "train"),
                   **_eval(m_va, r.predict(X_va), g_va, "valid"), **va_market}
            print(row, flush=True)
            rows.append(row)
            del X, y, meta, r
            gc.collect()
            pd.DataFrame(rows).to_csv(out / f"size_{valid_end}.csv", index=False)


def run_complexity(path: str, out: Path) -> None:
    from src.models.lgbm_ranker_multi import LGBMRankerMulti, LGBMRankerMultiConfig

    valid_end = os.environ.get("VALID_END", "2026-11-29")
    seeds = [int(s) for s in os.environ.get("SEEDS", "1,2,3").split(",")]
    leaves = [int(s) for s in os.environ.get("LEAVES", "7,15,22,63,127").split(",")]
    tr_cfg, cats, (X_tr, y_tr, m_tr), (X_va, y_va, g_va, m_va) = _load(path, valid_end)
    g_tr = _groups(m_tr)
    rounds = max(CHECKPOINTS)
    rows = []
    for seed in seeds:
        for nl in leaves:
            # 検証データを渡さずに rounds まで固定で学習し、途中のラウンドで評価する。
            # 検証データを渡すと早期終了コールバックが働き、学習後にモデルが best_iteration で
            # 切り詰められて、それより後のラウンドが評価できなくなる
            r = LGBMRankerMulti(LGBMRankerMultiConfig(
                params={**_params(seed), "num_leaves": nl}, num_boost_round=rounds, log_evaluation=0))
            r.train(X_tr, y_tr, g_tr, categorical_feature=cats)
            if r.model.num_trees() != rounds:
                raise RuntimeError(f"木の数 {r.model.num_trees()} != {rounds}")
            Xp_tr, Xp_va = r._prepare_prediction_data(X_tr), r._prepare_prediction_data(X_va)
            for k in CHECKPOINTS:
                row = {"valid_end": valid_end, "num_leaves": nl, "seed": seed, "rounds": k,
                       **_eval(m_tr, r.model.predict(Xp_tr, num_iteration=k), g_tr, "train"),
                       **_eval(m_va, r.model.predict(Xp_va, num_iteration=k), g_va, "valid")}
                print(row, flush=True)
                rows.append(row)
            del r, Xp_tr, Xp_va
            gc.collect()
            pd.DataFrame(rows).to_csv(out / f"complexity_{valid_end}.csv", index=False)


def run_plot(out: Path) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams["font.family"] = ["Hiragino Sans", "sans-serif"]
    size = pd.concat([pd.read_csv(p) for p in sorted(out.glob("size_*.csv"))])
    comp = pd.concat([pd.read_csv(p) for p in sorted(out.glob("complexity_*.csv"))])
    periods = sorted(size["valid_end"].unique())

    # 1) データ量: 直近N年 と 全期間から間引き（x = 学習レース数）
    fig, axes = plt.subplots(2, len(periods), figsize=(5 * len(periods), 8), squeeze=False)
    for j, ve in enumerate(periods):
        s = size[size["valid_end"] == ve].copy()
        s["kind"] = np.where(s["arm"].str.startswith("thin"), "thin", "recent")
        agg = s.groupby(["kind", "arm"]).agg(n=("train_races", "mean"), **{
            f"{p}_{m}": (f"{p}_{m}", "mean") for p in ("train", "valid") for m in ("ndcg@5", "auc")}).reset_index()
        all_row = agg[agg["arm"] == "all"]
        for i, m in enumerate(("ndcg@5", "auc")):
            ax = axes[i][j]
            for kind, style in (("recent", "-o"), ("thin", "--s")):
                a = pd.concat([agg[agg["kind"] == kind], all_row]).drop_duplicates("arm").sort_values("n")
                ax.plot(a["n"], a[f"train_{m}"], style, color="tab:blue", label=f"train ({kind})")
                ax.plot(a["n"], a[f"valid_{m}"], style, color="tab:orange", label=f"valid ({kind})")
            ax.set_title(f"予測日 {ve}: {m}")
            ax.set_xlabel("学習レース数")
            ax.grid(alpha=0.3)
            if i == 0 and j == 0:
                ax.legend(fontsize=8)
    fig.suptitle("学習曲線: 直近N年（実線）と全期間から間引き（破線）")
    fig.tight_layout()
    fig.savefig(out / "learning_curve_size.png", dpi=120)
    plt.close(fig)

    # 2) 複雑さ: num_leaves ごとのラウンド数と NDCG@5 / AUC（3期間平均）
    agg = comp.groupby(["num_leaves", "rounds"])[
        ["train_ndcg@5", "valid_ndcg@5", "train_auc", "valid_auc"]].mean().reset_index()
    fig, axes = plt.subplots(1, 2, figsize=(12, 5))
    cmap = plt.get_cmap("viridis")
    leaves = sorted(agg["num_leaves"].unique())
    for i, m in enumerate(("ndcg@5", "auc")):
        ax = axes[i]
        for c, nl in enumerate(leaves):
            a = agg[agg["num_leaves"] == nl]
            color = cmap(c / max(len(leaves) - 1, 1))
            ax.plot(a["rounds"], a[f"train_{m}"], "--", color=color)
            ax.plot(a["rounds"], a[f"valid_{m}"], "-o", color=color, label=f"num_leaves={nl}")
        ax.set_xscale("log")
        ax.set_xlabel("ブースティング回数")
        ax.set_title(f"{m}（実線=valid, 破線=train, 3期間平均）")
        ax.grid(alpha=0.3)
        ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(out / "learning_curve_complexity.png", dpi=120)
    plt.close(fig)
    print("saved", out / "learning_curve_size.png", out / "learning_curve_complexity.png")


def main() -> None:
    mode = sys.argv[1]
    if mode == "plot":
        run_plot(Path(sys.argv[2]))
        return
    path, out = sys.argv[2], Path(sys.argv[3])
    out.mkdir(parents=True, exist_ok=True)
    {"size": run_size, "complexity": run_complexity}[mode](path, out)


if __name__ == "__main__":
    main()
