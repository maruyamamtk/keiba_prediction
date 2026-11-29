"""9変数の高低を、検索付きの判定（Claude）に合わせて推定するロジック（ブランチ feature/aptitude-llm-calibration）。

これまでの方式（条件の傾きを経験ベイズで縮約し、閾値で3区分）は、判定との一致が弱かった。判定は
「どの条件で好走したか（勝った・3着内に入ったレースの条件）」をもとにしていると考えられるので、
1頭（父馬・母父馬は産駒全体）の全出走から、条件ごとの出走・好走の偏りを特徴量にして、軸ごとに
多項ロジスティック回帰で「低 / 中間 / 高」（距離は4つの距離帯）を予測する。

- 正解: Claude のサブエージェントが Web 検索して判定した結果（llm_check.py import で取り込んだもの）
- 評価: 入れ子の交差検証（外側 5 分割 × 3 回、内側で正則化の強さを選ぶ）。外側の採点用データは学習に使わない
- G1 馬（馬自身の出走）と父馬・母父馬（産駒の出走）は別モデル

使い方:
    .venv/bin/python scripts/aptitude/aptitude_calibrated.py --entries <entry parquet> --extra <run_extra parquet> \\
        --labels <llm_check の out-dir> --out-json <出力先>
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import GridSearchCV, RepeatedStratifiedKFold, StratifiedKFold
from sklearn.ensemble import RandomForestClassifier
from sklearn.feature_selection import SelectKBest, f_classif
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, str(Path(__file__).resolve().parent))
from aptitude_types import race_type  # noqa: E402

logger = logging.getLogger(__name__)
warnings.filterwarnings("ignore")

BINARY_AXES = ["x_growth", "x_surface", "x_slope", "x_left"]
CONT_AXES = ["x_agari", "x_lap", "x_time", "x_straight"]
AXES = ["x_growth", "x_surface", "x_distance", "x_agari", "x_lap", "x_time", "x_slope", "x_left", "x_straight"]
DIST_EDGES = [1400, 1800, 2200]  # 1: <1400 / 2: 1400-1799 / 3: 1800-2199 / 4: >=2200
K = 3.0  # 平滑化の強さ（出走数の擬似カウント）
GROUPS = {"horse": "horse_id", "sire": "sire_name", "broodmare_sire": "broodmare_sire_name"}
C_GRID = [0.03, 0.1, 0.3, 1.0, 3.0]


def prepare_runs(entries: pd.DataFrame, extra: pd.DataFrame) -> pd.DataFrame:
    """出走ごとの条件と成績。坂は急坂=1 / 平坦=0（ゆるい坂は除外）、直線は全体平均との差。

    extra: 出走ごとの脚質・自身の上がり・馬場状態（race_id, horse_id, l3_speed_pr, f3_speed_pr, c4_ratio,
           track_cond_group, race_class）。l3_speed_pr / f3_speed_pr はレース内の順位（1 = 最速）
    """
    df = entries.merge(extra, on=["race_id", "horse_id"], how="left").copy()
    df["c_heavy"] = np.where(df["track_cond_group"].isin(["slightly_heavy", "heavy", "bad"]), 1.0,
                             np.where(df["track_cond_group"] == "good", 0.0, np.nan))
    df["win"] = (df["perf_pct"] >= 0.999).astype(float)
    df["graded_top3"] = (df["race_class"].isin(["G1", "G2", "G3"]) & (df["top3"] == 1)).astype(float)
    df["c_growth"] = df["x_growth"]
    df["c_surface"] = df["x_surface"]
    df["c_slope"] = np.where(df["x_slope"] >= 0.99, 1.0, np.where(df["x_slope"] <= 0.01, 0.0, np.nan))
    df["c_left"] = df["x_left"]
    df["c_agari"], df["c_lap"], df["c_time"] = df["x_agari"], df["x_lap"], df["x_time"]
    df["c_straight"] = df["x_straight"] - df["x_straight"].mean()
    df["band"] = np.digitize(df["distance"], DIST_EDGES) + 1
    return df


def _smooth(num: pd.Series, den: pd.Series, prior: float) -> pd.Series:
    return (num + K * prior) / (den + K)


def binary_features(df: pd.DataFrame, key: str, c: str, prefix: str) -> pd.DataFrame:
    d = df[df[c].notna()]
    g = d.groupby(key)
    p_top3, p_pct = df["top3"].mean(), 0.5
    out = pd.DataFrame(index=g.size().index)
    for v in (1, 0):
        s = d[d[c] == v].groupby(key)
        n = s.size().reindex(out.index, fill_value=0)
        out[f"{prefix}_n{v}"] = np.log1p(n)
        out[f"{prefix}_top3_{v}"] = _smooth(s["top3"].sum().reindex(out.index, fill_value=0), n, p_top3)
        out[f"{prefix}_pct_{v}"] = _smooth(s["perf_pct"].sum().reindex(out.index, fill_value=0), n, p_pct)
        out[f"{prefix}_res_{v}"] = _smooth(s["residual"].sum().reindex(out.index, fill_value=0), n, 0.0)
    n_all = g.size()
    share = g[c].mean()
    out[f"{prefix}_share"] = share
    for col in ("top3", "pct", "res"):
        out[f"{prefix}_{col}_diff"] = out[f"{prefix}_{col}_1"] - out[f"{prefix}_{col}_0"]
    for w in ("top3", "win", "graded_top3"):
        hit = d[d[w] == 1].groupby(key)
        nh = hit.size().reindex(out.index, fill_value=0)
        sh = hit[c].sum().reindex(out.index, fill_value=0)
        out[f"{prefix}_{w}_lift"] = (sh + K * share) / (nh + K) - share
        out[f"{prefix}_{w}_n"] = np.log1p(nh)
    out[f"{prefix}_nall"] = np.log1p(n_all)
    return out


def cont_features(df: pd.DataFrame, key: str, c: str, prefix: str) -> pd.DataFrame:
    d = df[df[c].notna()]
    g = d.groupby(key)
    out = pd.DataFrame(index=g.size().index)
    mean_c = g[c].mean()
    out[f"{prefix}_mean"] = mean_c
    for w in ("top3", "win", "graded_top3"):
        hit = d[d[w] == 1].groupby(key)
        nh = hit.size().reindex(out.index, fill_value=0)
        sh = hit[c].sum().reindex(out.index, fill_value=0)
        out[f"{prefix}_{w}_lift"] = (sh + K * mean_c) / (nh + K) - mean_c
    # 着順パーセンタイルの条件に対する傾き（縮約つき）
    dc = d[c] - d.groupby(key)[c].transform("mean")
    dp = d["perf_pct"] - d.groupby(key)["perf_pct"].transform("mean")
    cov = (dc * dp).groupby(d[key]).sum()
    var = (dc * dc).groupby(d[key]).sum()
    out[f"{prefix}_slope"] = cov / (var + 5.0)
    hi, lo = d[d[c] > 0].groupby(key), d[d[c] <= 0].groupby(key)
    p = df["top3"].mean()
    t_hi = _smooth(hi["top3"].sum().reindex(out.index, fill_value=0), hi.size().reindex(out.index, fill_value=0), p)
    t_lo = _smooth(lo["top3"].sum().reindex(out.index, fill_value=0), lo.size().reindex(out.index, fill_value=0), p)
    out[f"{prefix}_top3_diff"] = t_hi - t_lo
    return out


def distance_features(df: pd.DataFrame, key: str) -> pd.DataFrame:
    g = df.groupby(key)
    out = pd.DataFrame(index=g.size().index)
    n_all = g.size()
    p = df["top3"].mean()
    for b in range(1, 5):
        s = df[df["band"] == b].groupby(key)
        n = s.size().reindex(out.index, fill_value=0)
        out[f"d{b}_share"] = n / n_all
        out[f"d{b}_top3"] = _smooth(s["top3"].sum().reindex(out.index, fill_value=0), n, p)
        for w in ("top3", "win", "graded_top3"):
            hit = df[(df[w] == 1)].groupby(key)
            nh = hit.size().reindex(out.index, fill_value=0)
            hb = df[(df[w] == 1) & (df["band"] == b)].groupby(key).size().reindex(out.index, fill_value=0)
            out[f"d{b}_{w}_share"] = (hb + K * out[f"d{b}_share"]) / (nh + K)
    out["dist_mean"] = g["distance"].mean() / 400
    for w in ("top3", "win", "graded_top3"):
        hit = df[df[w] == 1].groupby(key)["distance"].mean().reindex(out.index)
        out[f"dist_{w}_mean"] = hit.fillna(out["dist_mean"] * 400) / 400
    return out


def style_features(df: pd.DataFrame, key: str) -> pd.DataFrame:
    """脚質と自身の脚の使い方（全軸に共通で入れる）。判定の「上がり速い」「ハイペース向き」は、
    レースの流れより「自身の上がりが速い」「先行して粘れる」という脚質を指していることが多いため。"""
    out = pd.DataFrame(index=df.groupby(key).size().index)
    for col in ("l3_speed_pr", "f3_speed_pr", "c4_ratio"):
        d = df[df[col].notna()]
        m = d.groupby(key)[col].mean().reindex(out.index)
        out[f"st_{col}"] = m
        for w in ("top3", "win"):
            hit = d[d[w] == 1].groupby(key)
            nh = hit.size().reindex(out.index, fill_value=0)
            sh = hit[col].sum().reindex(out.index, fill_value=0)
            out[f"st_{col}_{w}"] = (sh + K * m) / (nh + K)
    return out


VENUES = [f"{i:02d}" for i in range(1, 11)]


def venue_features(df: pd.DataFrame, key: str) -> pd.DataFrame:
    """競馬場ごとの出走・好走の偏り。判定の「急坂」「左回り」「直線長い」「時計」は、
    中山・阪神で強い / 東京で強い、といった競馬場ごとの実績から判断されていることが多いため。"""
    out = pd.DataFrame(index=df.groupby(key).size().index)
    n_all = df.groupby(key).size()
    p = df["top3"].mean()
    for v in VENUES:
        s = df[df["venue_code"] == v].groupby(key)
        n = s.size().reindex(out.index, fill_value=0)
        share = n / n_all
        out[f"v{v}_share"] = share
        out[f"v{v}_top3"] = _smooth(s["top3"].sum().reindex(out.index, fill_value=0), n, p)
        out[f"v{v}_pct"] = _smooth(s["perf_pct"].sum().reindex(out.index, fill_value=0), n, 0.5)
        for w in ("top3", "win", "graded_top3"):
            hit = df[df[w] == 1].groupby(key).size().reindex(out.index, fill_value=0)
            hv = df[(df[w] == 1) & (df["venue_code"] == v)].groupby(key).size().reindex(out.index, fill_value=0)
            out[f"v{v}_{w}_lift"] = (hv + K * share) / (hit + K) - share
    return out


def build_features(runs: pd.DataFrame, key: str) -> dict[str, pd.DataFrame]:
    """軸ごとの特徴量の表（index = key）。どの軸にも、脚質と馬場状態の特徴量を共通で加える。"""
    feats = {}
    for ax in BINARY_AXES:
        feats[ax] = binary_features(runs, key, "c_" + ax[2:], ax[2:])
    for ax in CONT_AXES:
        feats[ax] = cont_features(runs, key, "c_" + ax[2:], ax[2:])
    feats["x_distance"] = distance_features(runs, key)
    # 上がり・ラップ・時計は互いに関係するので、3つまとめて使う
    tri = pd.concat([feats[a] for a in ("x_agari", "x_lap", "x_time")], axis=1)
    for a in ("x_agari", "x_lap", "x_time"):
        feats[a] = tri
    common = pd.concat([style_features(runs, key), binary_features(runs, key, "c_heavy", "heavy")], axis=1)
    venue = venue_features(runs, key)
    for a in list(feats):
        parts = [feats[a], common]
        if a in ("x_agari", "x_lap", "x_time", "x_slope", "x_left", "x_straight"):
            parts.append(venue)
        feats[a] = pd.concat(parts, axis=1)
    return feats


def load_labels(label_dir: Path) -> pd.DataFrame:
    rows = []
    for p in sorted((label_dir / "responses").glob("*.json")):
        d = json.loads(p.read_text())
        if d.get("parsed"):
            rows.append({"kind": d["target"]["kind"], "id": d["target"]["id"], "name": d["target"]["name"], **d["parsed"]})
    return pd.DataFrame(rows)


K_GRID = [3, 6, 10, 20, "all"]  # 使う特徴量の数（内側の交差検証で選ぶ）


MODEL_KIND = "logistic"  # "logistic" / "logistic+rf"


def model() -> GridSearchCV:
    """欠損の補完 → 標準化 → 予測に効く上位 k 個に絞る → 分類器。

    分類器は多項ロジスティック回帰（MODEL_KIND="logistic+rf" ならランダムフォレストも候補）。
    分類器の種類・k・正則化の強さ（木の葉の最小件数）は、内側の交差検証で選ぶ。
    """
    from sklearn.pipeline import Pipeline

    pipe = Pipeline([("imp", SimpleImputer(strategy="median")), ("sc", StandardScaler()), ("sel", SelectKBest(f_classif)),
                     ("clf", LogisticRegression(max_iter=2000))])
    grid = [{"clf": [LogisticRegression(max_iter=2000)], "clf__C": C_GRID, "sel__k": K_GRID}]
    if MODEL_KIND == "logistic+rf":
        grid.append({"clf": [RandomForestClassifier(n_estimators=300, random_state=0, class_weight=None)],
                     "clf__min_samples_leaf": [2, 5, 10], "clf__max_features": ["sqrt", 0.3], "sel__k": [10, 20, "all"]})
    return GridSearchCV(pipe, grid, cv=StratifiedKFold(4, shuffle=True, random_state=0), scoring="accuracy", n_jobs=-1)


def nested_cv(X: np.ndarray, y: np.ndarray, seed: int = 0, y_aux: np.ndarray | None = None) -> tuple[float, np.ndarray]:
    """入れ子の交差検証の正解率と、外側の採点用データでの予測（3回の多数決）。

    y_aux: 2人目の判定者（Gemini）のラベル。学習用の側にある対象の分だけ、学習データに加える（採点には使わない）。
    """
    classes, counts = np.unique(y, return_counts=True)
    # 1件しかない答えは層化できないので、層化用のラベルだけ多数派にまとめる（予測と採点は元のラベルのまま）
    strat = y.copy()
    for c, n in zip(classes, counts):
        if n < 5:
            strat[y == c] = classes[np.argmax(counts)]
    rskf = RepeatedStratifiedKFold(n_splits=5, n_repeats=3, random_state=seed)
    votes = [[] for _ in range(len(y))]
    accs = []
    for tr, te in rskf.split(X, strat):
        X_tr, y_tr = X[tr], y[tr]
        if y_aux is not None:
            ok = ~np.isnan(y_aux[tr])
            X_tr = np.vstack([X_tr, X[tr][ok]])
            y_tr = np.concatenate([y_tr, y_aux[tr][ok].astype(int)])
        m = model().fit(X_tr, y_tr)
        pred = m.predict(X[te])
        accs.append((pred == y[te]).mean())
        for i, p in zip(te, pred):
            votes[i].append(p)
    oof = np.array([pd.Series(v).mode().iloc[0] for v in votes])
    return float(np.mean(accs)), oof


def evaluate(runs: pd.DataFrame, labels: pd.DataFrame, aux: pd.DataFrame | None = None) -> tuple[dict, pd.DataFrame]:
    """軸ごとの入れ子の交差検証の正解率と、1件ずつの採点用予測（交差検証の外側での予測）を返す。"""
    report, oof_rows = {}, []
    for group, kinds in (("horse", ["horse"]), ("pedigree", ["sire", "broodmare_sire"])):
        lab = labels[labels["kind"].isin(kinds)].reset_index(drop=True)
        feats_by_kind = {k: build_features(runs, GROUPS[k]) for k in kinds}
        if group == "horse":
            # 判定は血統も材料にしているので、馬のモデルには父馬・母父馬の産駒の特徴量も加える
            sire_f, bms_f = build_features(runs, "sire_name"), build_features(runs, "broodmare_sire_name")
            ped = runs.drop_duplicates("horse_id").set_index("horse_id")[["sire_name", "broodmare_sire_name"]]
        res, oof_all = {}, {}
        for ax in AXES:
            Xs = []
            for k in kinds:
                f = feats_by_kind[k][ax]
                sub = lab[lab["kind"] == k]
                x = f.reindex(sub["id"]).reset_index(drop=True)
                if group == "horse":
                    sn = ped["sire_name"].reindex(sub["id"]).to_numpy()
                    bn = ped["broodmare_sire_name"].reindex(sub["id"]).to_numpy()
                    xs = sire_f[ax].reindex(sn).reset_index(drop=True).add_prefix("sire_")
                    xb = bms_f[ax].reindex(bn).reset_index(drop=True).add_prefix("bms_")
                    x = pd.concat([x, xs, xb], axis=1)
                if len(kinds) > 1:
                    x["is_bms"] = float(k == "broodmare_sire")
                Xs.append(x.set_index(sub.index))
            X = pd.concat(Xs).sort_index()
            y = lab.loc[X.index, ax].astype(int).to_numpy()
            y_aux = None
            if aux is not None and ax != "x_distance":  # Gemini の距離は「向き」で答え方が違うので使わない
                a_map = aux.set_index(["kind", "id"])[ax]
                y_aux = np.array([a_map.get((k, i), np.nan) for k, i in lab.loc[X.index, ["kind", "id"]].itertuples(index=False)], dtype=float)
            acc, oof = nested_cv(X.to_numpy(dtype=float), y, y_aux=y_aux)
            maj = pd.Series(y).value_counts(normalize=True).iloc[0]
            res[ax] = {"n": int(len(y)), "accuracy": round(acc, 3), "majority": round(float(maj), 3)}
            oof_all[ax] = oof
            logger.info("%s %s: accuracy %.3f (majority %.3f, n=%d)", group, ax, acc, maj, len(y))
        # レース展開タイプ: 上がり・ラップ・時計の予測から求めて、正解（判定の3軸から求めたタイプ）と比べる
        true_t = [race_type(a, l, t, 0.5)["key"] for a, l, t in lab[["x_agari", "x_lap", "x_time"]].to_numpy()]
        pred_t = [race_type(a, l, t, 0.5)["key"] for a, l, t in zip(oof_all["x_agari"], oof_all["x_lap"], oof_all["x_time"])]
        acc_t = float(np.mean([p == t for p, t in zip(pred_t, true_t)]))
        res["race_type"] = {"n": len(true_t), "accuracy": round(acc_t, 3),
                            "majority": round(float(pd.Series(true_t).value_counts(normalize=True).iloc[0]), 3)}
        logger.info("%s race_type: accuracy %.3f", group, acc_t)
        report[group] = res
        o = lab[["kind", "id", "name"]].copy()
        for ax in AXES:
            o[ax] = oof_all[ax]
        o["race_type"] = pred_t
        oof_rows.append(o)
    return report, pd.concat(oof_rows, ignore_index=True)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--entries", type=Path, required=True)
    p.add_argument("--extra", type=Path, required=True, help="出走ごとの脚質・上がり順位・馬場状態の parquet")
    p.add_argument("--labels", type=Path, required=True)
    p.add_argument("--out-json", type=Path, required=True)
    p.add_argument("--aux-labels", type=Path, help="2人目の判定者（Gemini、llm_check の out-dir）。学習用の側だけに加える")
    p.add_argument("--model-kind", choices=["logistic", "logistic+rf"], default="logistic")
    args = p.parse_args()
    global MODEL_KIND
    MODEL_KIND = args.model_kind
    runs = prepare_runs(pd.read_parquet(args.entries), pd.read_parquet(args.extra))
    labels = load_labels(args.labels)
    logger.info("labels: %s", labels["kind"].value_counts().to_dict())
    aux = load_labels(args.aux_labels) if args.aux_labels else None
    report, oof = evaluate(runs, labels, aux)
    args.out_json.write_text(json.dumps(report, ensure_ascii=False, indent=1))
    oof.to_json(args.out_json.with_name(args.out_json.stem + "_oof.json"), orient="records", force_ascii=False, indent=1)
    logger.info("wrote %s", args.out_json)


if __name__ == "__main__":
    main()
