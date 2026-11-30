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


# 変数ごとに、意味の対応する今回レースの属性（発走前に分かるもの）をキーにする「対応版」
# 属性の作り方は race_attributes を参照
MATCHED = {
    "x_growth": {"age": ["age6"], "agecat": ["age6", "category"]},
    "x_surface": {"surf": ["course_type"], "surftrk": ["course_type", "track3"]},
    "x_distance": {"band": ["category"], "svd": ["course_type", "venue_code", "distance"]},
    "x_agari": {"expag": ["course_type", "exp_agari3"], "expagtrk": ["course_type", "exp_agari3", "track3"]},
    "x_lap": {"pace": ["course_type", "pace_forecast"], "pacecat": ["category", "pace_forecast"]},
    "x_time": {"trk": ["course_type", "track3"], "trkseason": ["course_type", "track3", "season"],
               "exptm": ["course_type", "exp_time3"]},
    "x_slope": {"slope": ["slope3"], "slopesurf": ["slope3", "course_type"]},
    "x_left": {"turn": ["left"], "turnsurf": ["left", "course_type"]},
    "x_straight": {"str": ["straight3"], "strsurf": ["straight3", "course_type"]},
    "race_type": {"exptype": ["course_type", "exp_type"], "pacetrk": ["course_type", "pace_forecast", "track3"]},
}
TRACK_CODE = {1: "good", 2: "slightly_heavy", 3: "heavy", 4: "heavy"}
TRACK_GROUP = {"good": "good", "slightly_heavy": "slightly_heavy", "heavy": "heavy", "bad": "heavy"}
EXP_K = 10.0  # コースの典型値の擬似カウント（レース数）


def _tertile(s: pd.Series) -> pd.Series:
    q = s.quantile([1 / 3, 2 / 3]).to_numpy()
    return pd.Series(np.where(s.isna(), np.nan, np.digitize(s, q) - 1), index=s.index)  # -1 / 0 / +1


def race_attributes(entries: pd.DataFrame, race_pre: pd.DataFrame, extra: pd.DataFrame) -> pd.DataFrame:
    """出走ごとの、発走前に分かる今回レースの属性。

    - age6: 2歳 / 3歳春（1〜5月）/ 3歳夏以降 / 4歳 / 5歳 / 6歳以上
    - track3: 当日朝の馬場状態（KAA、良 / 稍重 / 重・不良）。KAA の欠けている期間は成績の馬場状態で補う
    - pace_forecast: JRDB のペース予想（H/M/S、レースで1つ）
    - season: 冬（12〜2月）/ 春 / 夏 / 秋
    - slope3 / left / straight3: コースの坂（急坂・ゆるい坂・平坦）/ 回り / 直線の長さ（3分位）
    - exp_agari3 / exp_time3: そのコース（場×芝ダ×距離×内外）× 馬場状態の、前日までのレースの上がり・全体時計の平均
      （カテゴリ×馬場状態の平均へ縮約）の3分位。ラップの形はコースごとに標準化されていてコースの典型値では予測できない
      （3分位の平均がどれも≈0）ので、ペース予想を使う
    - exp_type: 上がり（exp_agari3）・ラップ（ペース予想 H=前傾 / M・S=後傾）・時計（exp_time3）から求めたレース展開タイプ
    """
    df = entries.copy()
    age, month = df["horse_age"].astype(float), df["race_date"].dt.month
    df["age6"] = np.where(age <= 2, "2", np.where(age == 3, np.where(month <= 5, "3s", "3a"),
                          np.where(age >= 6, "6+", age.astype("Int64").astype(str))))
    df["season"] = ((month % 12) // 3).map({0: "win", 1: "spr", 2: "sum", 3: "aut"})
    pre = race_pre[["race_id", "pace_forecast", "turf_condition_code", "dirt_condition_code"]]
    df = df.merge(pre, on="race_id", how="left")
    code = np.where(df["course_type"] == "turf", df["turf_condition_code"], df["dirt_condition_code"])
    trk = pd.Series(code, index=df.index).map(TRACK_CODE)
    fallback = df[["race_id", "horse_id"]].merge(extra[["race_id", "horse_id", "track_cond_group"]],
                                                 on=["race_id", "horse_id"], how="left")["track_cond_group"].map(TRACK_GROUP)
    df["track3"] = trk.fillna(pd.Series(fallback.to_numpy(), index=df.index))
    df["slope3"] = df["x_slope"].astype(str)
    df["left"] = df["x_left"].astype(str)
    df["straight3"] = _tertile(df["x_straight"]).astype(str)
    # コース × 馬場状態の典型的な上がり・全体時計（as-of）
    races = df.drop_duplicates("race_id")[["race_id", "race_date", "category", "venue_code", "course_type", "distance",
                                           "inner_outer", "track3", "pace_forecast", "x_agari", "x_time"]].reset_index(drop=True)
    course = races[["venue_code", "course_type", "distance", "inner_outer", "track3"]].astype(str).agg("|".join, axis=1)
    catk = races[["category", "track3"]].astype(str).agg("|".join, axis=1)
    for ax, name in (("x_agari", "exp_agari3"), ("x_time", "exp_time3")):
        r = races[races[ax].notna()]
        cs, cn = asof_rate(r, course[r.index], ax)
        gs, gn = asof_rate(r, catk[r.index], ax)
        prior = (gs / gn.replace(0, np.nan)).fillna(0.0)
        races.loc[r.index, name + "_v"] = (cs + EXP_K * prior) / (cn + EXP_K)
        races[name] = _tertile(races[name + "_v"])
    lap = races["pace_forecast"].map({"H": 1.0, "M": -1.0, "S": -1.0})
    races["exp_type"] = [race_type(a, l, t, 0.5)["key"] if np.isfinite([a, l, t]).all() else None
                         for a, l, t in np.column_stack([races["exp_agari3"], lap, races["exp_time3"]]).astype(float)]
    keep = ["race_id", "exp_agari3", "exp_time3", "exp_type"]
    df = df.merge(races[keep], on="race_id", how="left")
    return df


def _te_columns(df: pd.DataFrame, specs: list[tuple[str, str, list[str]]], prefix: str) -> pd.DataFrame:
    """specs: [(変数, 条件の名前, 条件の列)]。各主体について TE 列を作る。条件の列が欠損の行は TE も欠損。"""
    p_all = df["top3"].mean()
    out = df[["race_id", "horse_id"]].copy()
    cache: dict[tuple, tuple] = {}
    for v, g, cols in specs:
        if tuple(cols) not in cache:
            ok = df[cols].notna().all(axis=1) & (df[cols].astype(str) != "nan").all(axis=1)
            cond = df[cols].astype(str).agg("|".join, axis=1)
            cs, cn = asof_rate(df, cond)
            cache[tuple(cols)] = (cond, (cs + M * p_all) / (cn + M), ok)
        cond, p_cond, ok = cache[tuple(cols)]
        for kind in KINDS:
            lv = df[level_col(kind, v)]
            ks, kn = asof_rate(df, lv.astype(str) + "#" + cond)
            te = (ks + M * p_cond) / (kn + M) - p_cond
            out[f"{prefix}_{kind}_{v}_{g}"] = te.where(lv.notna() & ok).astype("float32")
    return out


def build_te(entries: pd.DataFrame, levels: pd.DataFrame, prefix: str, matched: bool = False,
             race_pre: pd.DataFrame | None = None, extra: pd.DataFrame | None = None) -> pd.DataFrame:
    """matched=False: 全変数 × 3つの共通条件（GRANS）。matched=True: 変数ごとに意味の対応する条件（MATCHED）。"""
    df = race_attributes(entries, race_pre, extra) if matched else entries.copy()
    df = df.merge(levels, on=["race_id", "horse_id"], how="left")
    df["top3"] = df["top3"].astype(float)
    if matched:
        specs = [(v, g, cols) for v, gs in MATCHED.items() for g, cols in gs.items()]
    else:
        specs = [(v, g, cols) for g, cols in GRANS.items() for v in VARS]
    return _te_columns(df, specs, prefix)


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
    b.add_argument("--matched", action="store_true", help="変数ごとに意味の対応する条件で作る（--race-pre / --extra が必要）")
    b.add_argument("--race-pre", type=Path, help="レース単位のペース予想・当日朝の馬場状態の parquet")
    b.add_argument("--extra", type=Path)
    args = p.parse_args()
    entries = pd.read_parquet(args.entries)
    if args.cmd == "levels":
        lv = build_levels(entries, pd.read_parquet(args.extra), args.logic, args.labels, args.workers)
        lv.to_parquet(args.out)
    else:
        rp = pd.read_parquet(args.race_pre) if args.race_pre else None
        ex = pd.read_parquet(args.extra) if args.extra else None
        build_te(entries, pd.read_parquet(args.levels), args.prefix, args.matched, rp, ex).to_parquet(args.out)
    logger.info("wrote %s", args.out)


if __name__ == "__main__":
    main()
