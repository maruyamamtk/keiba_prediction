"""適性の高低をキーにした TE（as-of）を作る。旧ロジック ver2（aptitude_v2.py）と新ロジック（aptitude_calibrated.py）の比較用。

1. 月初ごとのスナップショット: その月より前の出走だけで、馬・父馬・母父馬の 9軸の高低とレース展開タイプを判定し、
   その月の出走に付ける（各出走の高低は、その出走より前の情報だけで決まる）
   - ver2: 馬・父馬・母父馬 × カテゴリ（6区分）の高低。出走のカテゴリの値を使う
   - 新: 分類器は全ラベルで 1 回だけ学習し、各スナップショットの特徴量に当てはめる
     （ラベルは全期間の知識をもとにした判定なので、ラベルを付けた 248 件については弱いリークがある）
   - その時点で出走歴のない主体（新馬・初年度産駒の父馬など）は欠損
2. TE: キー = (主体の高低, レース条件)。値 = 過去（前日まで）の同じキーの 3着内率 − 同じ条件全体の 3着内率
   （どちらも擬似カウント M で平滑化）。主体 3 × 変数 10 × 条件 3 = 90 列

使い方:
    .venv/bin/python scripts/aptitude/aptitude_te.py levels --logic v2 --entries <entry parquet> --extra <run_extra parquet> --out <levels parquet>
    .venv/bin/python scripts/aptitude/aptitude_te.py levels --logic new --entries ... --extra ... --labels <claude_llm> --out ...
    .venv/bin/python scripts/aptitude/aptitude_te.py te --entries <entry parquet> --levels <levels parquet> --prefix te_v2 --out <te parquet>
"""

from __future__ import annotations

import argparse
import logging
import sys
import warnings
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from aptitude_types import race_type  # noqa: E402

logger = logging.getLogger(__name__)
warnings.filterwarnings("ignore")

AXES = ["x_growth", "x_surface", "x_distance", "x_agari", "x_lap", "x_time", "x_slope", "x_left", "x_straight"]
VARS = AXES + ["race_type"]
KINDS = {"horse": "horse_id", "sire": "sire_name", "bms": "broodmare_sire_name"}
V2_KINDS = {"horse": "horse", "sire": "sire", "bms": "broodmare_sire"}  # aptitude_v2 の出力のキー
GRANS = {"sv": ["course_type", "venue_code"], "svd": ["course_type", "venue_code", "distance"], "cat": ["category"]}
M = 20.0  # TE の擬似カウント
FIRST_SNAPSHOT = "2017-01-01"

_G: dict = {}  # ワーカー用の共有データ


def level_col(kind: str, var: str) -> str:
    return f"lv_{kind}_{var}"


# ---------------------------------------------------------------- ver2

def _v2_month(cutoff: pd.Timestamp) -> pd.DataFrame:
    import aptitude_v2 as v2

    df = _G["entries"]
    nxt = cutoff + pd.offsets.MonthBegin(1)
    month = df[(df["race_date"] >= cutoff) & (df["race_date"] < nxt)][["race_id", "horse_id", "category"] + list(KINDS.values())[1:]]
    if month.empty:
        return pd.DataFrame()
    logging.disable(logging.INFO)
    out = v2.build(df[df["race_date"] < cutoff], "pct")
    res = month[["race_id", "horse_id"]].copy()
    for kind, col in KINDS.items():
        table = out[V2_KINDS[kind]]
        ids = month[col].astype(str).to_numpy()
        cats = month["category"].to_numpy()
        vals = {v: [] for v in VARS}
        for i, c in zip(ids, cats):
            e = table.get(i, {}).get(c)
            for a in AXES:
                x = None if e is None else e["levels"].get(a)
                vals[a].append(np.nan if x is None else float(x))
            vals["race_type"].append(None if e is None else e["type_key"])
        for v in VARS:
            res[level_col(kind, v)] = vals[v]
    return res


# ---------------------------------------------------------------- 新ロジック

def _new_X(feats: dict, kind: str, ids: np.ndarray, ax: str, ped: pd.DataFrame | None, cols: list[str] | None) -> pd.DataFrame:
    """aptitude_calibrated.evaluate と同じ説明変数の表を作る。"""
    x = feats[kind][ax].reindex(ids).reset_index(drop=True)
    if kind == "horse":
        xs = feats["sire"][ax].reindex(ped["sire_name"].reindex(ids).to_numpy()).reset_index(drop=True).add_prefix("sire_")
        xb = feats["bms"][ax].reindex(ped["broodmare_sire_name"].reindex(ids).to_numpy()).reset_index(drop=True).add_prefix("bms_")
        x = pd.concat([x, xs, xb], axis=1)
    else:
        x["is_bms"] = float(kind == "bms")
    return x if cols is None else x.reindex(columns=cols)


def _all_feats(runs: pd.DataFrame) -> dict:
    import aptitude_calibrated as ac

    return {kind: ac.build_features(runs, col) for kind, col in KINDS.items()}


def fit_new_models(entries: pd.DataFrame, extra: pd.DataFrame, label_dir: Path) -> dict:
    """全ラベルで軸ごとの分類器を学習する（G1 馬と父馬・母父馬で別モデル）。"""
    import aptitude_calibrated as ac

    runs = ac.prepare_runs(entries, extra)
    labels = ac.load_labels(Path(label_dir))
    labels["kind"] = labels["kind"].replace({"broodmare_sire": "bms"})
    feats = _all_feats(runs)
    ped = runs.drop_duplicates("horse_id").set_index("horse_id")[["sire_name", "broodmare_sire_name"]]
    models = {}
    for group, kinds in (("horse", ["horse"]), ("pedigree", ["sire", "bms"])):
        lab = labels[labels["kind"].isin(kinds)]
        for ax in AXES:
            Xs, ys = [], []
            for k in kinds:
                sub = lab[lab["kind"] == k]
                Xs.append(_new_X(feats, k, sub["id"].to_numpy(), ax, ped, None))
                ys.append(sub[ax].astype(int).to_numpy())
            X = pd.concat(Xs, ignore_index=True)
            m = ac.model().fit(X.to_numpy(dtype=float), np.concatenate(ys))
            models[(group, ax)] = (m.best_estimator_, list(X.columns))
            logger.info("fit %s %s: inner CV %.3f %s", group, ax, m.best_score_, m.best_params_.get("sel__k"))
    return models


def _new_month(cutoff: pd.Timestamp) -> pd.DataFrame:
    import aptitude_calibrated as ac

    df, models = _G["entries"], _G["models"]
    nxt = cutoff + pd.offsets.MonthBegin(1)
    month = df[(df["race_date"] >= cutoff) & (df["race_date"] < nxt)]
    if month.empty:
        return pd.DataFrame()
    past = df[df["race_date"] < cutoff]
    runs = ac.prepare_runs(past, _G["extra"])
    feats = _all_feats(runs)
    ped = month.drop_duplicates("horse_id").set_index("horse_id")[["sire_name", "broodmare_sire_name"]]
    res = month[["race_id", "horse_id"]].copy()
    for kind, col in KINDS.items():
        group = "horse" if kind == "horse" else "pedigree"
        uniq = month[col].dropna().unique()
        seen = np.isin(uniq, past[col].dropna().unique())  # 出走歴（産駒の出走）のない主体は欠損
        pred = pd.DataFrame(index=uniq, columns=VARS, dtype=object)
        if seen.any():
            ids = uniq[seen]
            for ax in AXES:
                est, cols = models[(group, ax)]
                pred.loc[ids, ax] = est.predict(_new_X(feats, kind, ids, ax, ped, cols).to_numpy(dtype=float))
            pred.loc[ids, "race_type"] = [race_type(a, l, t, 0.5)["key"] for a, l, t in
                                          pred.loc[ids, ["x_agari", "x_lap", "x_time"]].to_numpy(dtype=float)]
        for v in VARS:
            s = pred[v].reindex(month[col].to_numpy()).to_numpy()
            res[level_col(kind, v)] = s.astype(float) if v != "race_type" else s
    return res


# ---------------------------------------------------------------- 実行

def _init(entries: pd.DataFrame, extra: pd.DataFrame | None, models: dict | None) -> None:
    _G.update(entries=entries, extra=extra, models=models)


def build_levels(entries: pd.DataFrame, extra: pd.DataFrame, logic: str, label_dir: Path | None, workers: int) -> pd.DataFrame:
    models = fit_new_models(entries, extra, label_dir) if logic == "new" else None
    cutoffs = pd.date_range(FIRST_SNAPSHOT, entries["race_date"].max(), freq="MS")
    fn = _v2_month if logic == "v2" else _new_month
    parts = []
    with ProcessPoolExecutor(workers, initializer=_init, initargs=(entries, extra, models)) as ex:
        for c, part in zip(cutoffs, ex.map(fn, cutoffs)):
            parts.append(part)
            logger.info("%s snapshot %s: %d runs", logic, c.date(), len(part))
    return pd.concat(parts, ignore_index=True)


def asof_rate(df: pd.DataFrame, key: pd.Series, y: str = "top3") -> tuple[pd.Series, pd.Series]:
    """キーごとの「前日までの」合計と件数（同じ日の出走は含めない）。"""
    d = pd.DataFrame({"k": key.to_numpy(), "date": df["race_date"].to_numpy(), "y": df[y].to_numpy(dtype=float)})
    agg = d.groupby(["k", "date"], sort=True)["y"].agg(["sum", "size"]).reset_index()
    g = agg.groupby("k")
    agg["cs"] = g["sum"].cumsum() - agg["sum"]
    agg["cn"] = g["size"].cumsum() - agg["size"]
    m = d[["k", "date"]].merge(agg[["k", "date", "cs", "cn"]], on=["k", "date"], how="left")
    return pd.Series(m["cs"].to_numpy(), index=df.index), pd.Series(m["cn"].to_numpy(), index=df.index)


def build_te(entries: pd.DataFrame, levels: pd.DataFrame, prefix: str) -> pd.DataFrame:
    df = entries[["race_id", "horse_id", "race_date", "top3", "category"] + sum(GRANS.values(), [])].copy()
    df = df.loc[:, ~df.columns.duplicated()].merge(levels, on=["race_id", "horse_id"], how="left")
    df["top3"] = df["top3"].astype(float)
    p_all = df["top3"].mean()
    out = df[["race_id", "horse_id"]].copy()
    for g, cols in GRANS.items():
        cond = df[cols].astype(str).agg("|".join, axis=1)
        cs, cn = asof_rate(df, cond)
        p_cond = (cs + M * p_all) / (cn + M)
        for kind in KINDS:
            for v in VARS:
                lv = df[level_col(kind, v)]
                key = lv.astype(str) + "#" + cond
                ks, kn = asof_rate(df, key)
                te = (ks + M * p_cond) / (kn + M) - p_cond
                out[f"{prefix}_{kind}_{v}_{g}"] = te.where(lv.notna()).astype("float32")
        logger.info("%s: %s done", prefix, g)
    return out


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("levels")
    a.add_argument("--logic", choices=["v2", "new"], required=True)
    a.add_argument("--entries", type=Path, required=True)
    a.add_argument("--extra", type=Path, required=True)
    a.add_argument("--labels", type=Path)
    a.add_argument("--workers", type=int, default=6)
    a.add_argument("--out", type=Path, required=True)
    b = sub.add_parser("te")
    b.add_argument("--entries", type=Path, required=True)
    b.add_argument("--levels", type=Path, required=True)
    b.add_argument("--prefix", required=True)
    b.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    entries = pd.read_parquet(args.entries)
    if args.cmd == "levels":
        lv = build_levels(entries, pd.read_parquet(args.extra), args.logic, args.labels, args.workers)
        lv.to_parquet(args.out)
    else:
        build_te(entries, pd.read_parquet(args.levels), args.prefix).to_parquet(args.out)
    logger.info("wrote %s", args.out)


if __name__ == "__main__":
    main()
