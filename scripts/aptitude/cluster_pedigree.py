"""父馬・母父馬の適性スコア算出とクラスタリング（Issue #474）。

出来の物差し: レース後の IDM を馬ごとに中心化した値（同じ馬の中で、条件によって走りがどう変わるか）。
  市場との差（想定オッズ基準）も試したが、オッズに血統の適性がすでに織り込まれているため、信号が弱かった
  （産駒を2つに分けたときの相関: 芝ダ 0.59 → IDM 0.73、距離 0.27 → 0.54、ペース 0.21 → 0.53）。

出力:
  - BigQuery aptitude.pedigree_aptitude: 父馬/母父馬 × カテゴリ（global + 6カテゴリ）ごとの8軸スコアとクラスタ
  - JSON（--out-json）: レビュー用レポートの入力

使い方:
    .venv/bin/python scripts/aptitude/cluster_pedigree.py --project-id <PROJECT_ID> --out-json reports/aptitude/pedigree_clusters.json
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.cluster import KMeans
from sklearn.metrics import adjusted_rand_score
from sklearn.mixture import GaussianMixture

sys.path.insert(0, str(Path(__file__).resolve().parent))
from aptitude_model import (  # noqa: E402
    AXES,
    AXIS_LABELS,
    AXIS_UNITS,
    CONDITION_AXES,
    TARGETS,
    center_within_horse,
    prepare_pooled,
    fit_hierarchy,
    split_half_reliability,
)

logger = logging.getLogger(__name__)

ENTITIES = {
    "sire": ("sire_name", "sire_line_code"),
    "broodmare_sire": ("broodmare_sire_name", "broodmare_sire_line_code"),
}
CATEGORIES = ["turf_sprint", "turf_mile", "turf_intermediate", "turf_long", "dirt_sprint", "dirt_middle_long"]
CATEGORY_LABELS = {
    "global": "カテゴリ共通",
    "turf_sprint": "芝 短距離（<1400m）",
    "turf_mile": "芝 マイル（1400–1799m）",
    "turf_intermediate": "芝 中距離（1800–2199m）",
    "turf_long": "芝 長距離（≥2200m）",
    "dirt_sprint": "ダート 短距離（<1400m）",
    "dirt_middle_long": "ダート 中長距離（≥1400m）",
}
# クラスタリングの学習に使う個体: そのカテゴリで産駒が DEFAULT_MIN_RUNS 走以上
# （馬単位は「そのカテゴリで8走以上」。父馬・母父馬は産駒全体の出走なので多めにする）
MIN_RUNS: dict[str, int] = {}
DEFAULT_MIN_RUNS = 100
K_RANGE = range(3, 7)
LABEL_THRESHOLD = 0.35  # クラスタ名に使う軸の最小値（クラスタリング空間での標準偏差の単位）
MIN_WEIGHT = 0.05  # 信頼性がこれ未満の軸もこの重みで残す
# GMM の分散はクラスタ間で共通（tied）にする。クラスタごとに分散を持たせる（diag）と、ばらつきの大きいクラスタが
# どの向きの外れ値も吸い込み、学習した馬の 27〜48% が「最も近い中心ではないクラスタ」に入っていた（名前と中身の食い違い）
COVARIANCE_TYPE = "tied"
MIN_CLUSTER_SIZE = 5  # どのクラスタも、学習した頭数の MIN_CLUSTER_SHARE 以上かつこの頭数以上
MIN_CLUSTER_SHARE = 0.03
MIN_ARI = 0.7  # 安定性がこれ以上の K の中で BIC 最小を選ぶ（なければ BIC 最小）。馬単位（cluster_horses）と同じ
# カテゴリ内のクラスタリングに使う軸。芝ダ・距離はカテゴリ分けそのものに使った軸なので入れない（馬単位と同じ考え方）。
# 「カテゴリ共通」は8軸すべてを使う
CATEGORY_CLUSTER_AXES = ["x_growth"] + CONDITION_AXES


def cluster_axes_for(category: str) -> list[str]:
    return AXES if category == "global" else CATEGORY_CLUSTER_AXES


def to_effect(df: pd.DataFrame, x_sd: pd.Series, fit_mask: pd.Series) -> pd.DataFrame:
    """傾きを「条件が ±1σ 変わったときの IDM の差」（= 傾き × 2σ）に換算し、平均的な個体を 0 にそろえる。

    推定値には全体に共通する傾向（どの馬も4歳以降は IDM が上がる、など）が含まれているので、
    学習対象（fit_mask）の出走数加重平均を引いて「平均的な父馬と比べてどうか」にする。
    """
    out = df.copy()
    w = out.loc[fit_mask, "n_runs"].to_numpy()
    for a in AXES:
        out[a] = out[a] * 2 * x_sd[a]
        out[f"{a}_se"] = out[f"{a}_se"] * 2 * x_sd[a]
        out[a] = out[a] - np.average(out.loc[fit_mask, a], weights=w)
    return out


def winsorize(x: np.ndarray, fit_mask: np.ndarray, lo: float = 1, hi: float = 99) -> np.ndarray:
    """列ごとに、学習対象の lo〜hi パーセンタイルの範囲に切り詰める。

    GMM は、どの向きに極端な個体でも、ばらつきの最も大きいクラスタに高い確率で割り当てる。
    その結果、クラスタの平均とは逆向きの外れ値が混ざり、名前と中身が食い違う（例: 「スロー向き」に入ったハイペース型）。
    """
    lo_v = np.percentile(x[fit_mask], lo, axis=0)
    hi_v = np.percentile(x[fit_mask], hi, axis=0)
    return np.clip(x, lo_v, hi_v)


def feature_matrix(
    scores: pd.DataFrame, fit_mask: pd.Series, reliability: dict[str, float], axes: list[str] = AXES
) -> tuple[np.ndarray, np.ndarray]:
    """クラスタリング用の特徴量。軸ごとに標準化し、信頼性の平方根で重みを付ける。

    信頼性（産駒を2つに分けたときの相関）≒ 推定値の分散のうち本当の差が占める割合。
    平方根を掛けると、各軸の分散が「本当の差」の大きさに比例する。
    """
    x = winsorize(scores[axes].to_numpy(), fit_mask.to_numpy())
    sd = x[fit_mask.to_numpy()].std(0)
    weight = np.sqrt(np.clip([reliability.get(a, 0.0) for a in axes], MIN_WEIGHT, 1.0))
    return x / sd * weight, weight


def bootstrap_ari(x: np.ndarray, k: int, n_boot: int = 20, seed: int = 0) -> float:
    """ブートストラップ標本で学習したモデルの割り当てが、全体で学習したものとどれだけ一致するか。"""
    ref = GaussianMixture(k, covariance_type=COVARIANCE_TYPE, n_init=5, random_state=seed).fit(x).predict(x)
    rng = np.random.default_rng(seed)
    scores = []
    for b in range(n_boot):
        idx = rng.integers(0, len(x), len(x))
        m = GaussianMixture(k, covariance_type=COVARIANCE_TYPE, n_init=3, random_state=seed + b + 1).fit(x[idx])
        scores.append(adjusted_rand_score(ref, m.predict(x)))
    return float(np.mean(scores))


def choose_k(x: np.ndarray, min_ari: float | None = None) -> tuple[int, list[dict], GaussianMixture]:
    """K=3〜6 の中で BIC 最小の K を選ぶ。安定性（ARI）は参考として記録する。

    父馬の適性は連続的に広がっており、どの K でも ARI は 0.3〜0.6 にとどまる（くっきり分かれた型はない）。
    そのため父馬では ARI で K を絞らず、境界のあいまいさは所属確率で示す。
    min_ari を指定すると、ARI がそれ以上の K の中で BIC 最小を選ぶ（該当がなければ BIC 最小）。
    どれかのクラスタが小さすぎる（MIN_CLUSTER_SHARE・MIN_CLUSTER_SIZE 未満）K は候補から外す。
    """
    rows, models = [], {}
    min_size = max(MIN_CLUSTER_SIZE, int(np.ceil(MIN_CLUSTER_SHARE * len(x))))
    for k in K_RANGE:
        if len(x) < k * 8:
            break
        gm = GaussianMixture(k, covariance_type=COVARIANCE_TYPE, n_init=10, random_state=0).fit(x)
        models[k] = gm
        smallest = int(np.bincount(gm.predict(x), minlength=k).min())
        rows.append({"k": k, "bic": float(gm.bic(x)), "ari": round(bootstrap_ari(x, k), 3), "smallest": smallest})
    # 外れ値1〜数頭だけのクラスタができる K は除く（なければ K=3 などの最小 K を候補に残す）
    sized = [r for r in rows if r["smallest"] >= min_size] or rows[:1]
    pool = [r for r in sized if min_ari is None or r["ari"] >= min_ari] or sized
    best = min(pool, key=lambda r: r["bic"])["k"]
    # 選んだ K のモデルをそのまま返す（学習し直すと分かれ方が変わり、大きさの条件が崩れることがある）
    return best, rows, models[best]


def label_cluster(center: dict[str, float]) -> str:
    """平均値の大きい軸（|値| ≥ LABEL_THRESHOLD）を2つまで使って仮の名前を付ける。

    どの軸も閾値に届かなければ「平均的」とし、最も大きい軸が LABEL_THRESHOLD / 2 以上なら「（やや○○）」を添える。
    同じカテゴリに「平均的」が2つ並んでも見分けられるようにするため。
    """
    items = sorted(center.items(), key=lambda kv: -abs(kv[1]))
    parts = [AXIS_LABELS[a][1 if v > 0 else 0] for a, v in items[:2] if abs(v) >= LABEL_THRESHOLD]
    if parts:
        return "・".join(parts)
    a, v = items[0]
    return f"平均的（やや{AXIS_LABELS[a][1 if v > 0 else 0]}）" if abs(v) >= LABEL_THRESHOLD / 2 else "平均的"


def cluster_distribution(fitted: pd.DataFrame, k: int) -> dict[str, list[dict]]:
    """軸ごと・クラスタごとの値の分布（学習に使った個体の 10/25/50/75/90 パーセンタイルと平均）。"""
    out = {}
    for a in AXES:
        rows = []
        for c in range(k):
            v = fitted.loc[fitted["cluster"] == c, a].to_numpy()
            if len(v) == 0:
                rows.append({"cluster": c, "n": 0})
                continue
            q = np.percentile(v, [10, 25, 50, 75, 90])
            rows.append({"cluster": c, "n": int(len(v)), "mean": round(float(v.mean()), 3), **{f"p{p}": round(float(x), 3) for p, x in zip((10, 25, 50, 75, 90), q)}})
        out[a] = rows
    return out


def pca_2d(x: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """主成分分析で2次元に落とす（散布図用）。座標・寄与率・各軸の負荷量を返す。"""
    xc = x - x.mean(0)
    _, s, vt = np.linalg.svd(xc, full_matrices=False)
    return xc @ vt[:2].T, (s**2 / (s**2).sum())[:2], vt[:2]


def cluster_one(scores: pd.DataFrame, name_col: str, category: str, reliability: dict[str, float]) -> tuple[pd.DataFrame, dict]:
    min_runs = MIN_RUNS.get(category, DEFAULT_MIN_RUNS)
    fit_mask = scores["n_runs"] >= min_runs
    axes = cluster_axes_for(category)
    x_all, weight = feature_matrix(scores, fit_mask, reliability, axes)
    x_fit = x_all[fit_mask.to_numpy()]
    k, k_table, gm = choose_k(x_fit, min_ari=MIN_ARI)
    # 番号はクラスタの大きさ順にそろえる（0 = 最大）
    order = np.argsort(-np.bincount(gm.predict(x_fit), minlength=k))
    proba = gm.predict_proba(x_all)[:, order]
    out = scores.copy()
    out["cluster"] = proba.argmax(1)
    out["cluster_prob"] = proba.max(1)
    out["fit_member"] = fit_mask.to_numpy()
    km = KMeans(k, n_init=10, random_state=0).fit(x_fit)
    agree = adjusted_rand_score(gm.predict(x_fit), km.labels_)

    fitted = out[out["fit_member"]]
    coords, ratio, loadings = pca_2d(x_fit)
    clusters = []
    idm_sd = fitted[axes].std()
    for c in range(k):
        mem = fitted[fitted["cluster"] == c]
        # 中心は中央値（外れ値に引っ張られないように）
        idm_center = {a: float(mem[a].median()) if len(mem) else 0.0 for a in AXES}
        # 名前は「各軸のばらつきに対してどれだけ偏っているか」で付ける（馬単位と同じ）。対象はクラスタリングに使った軸だけ
        label_basis = {a: idm_center[a] / idm_sd[a] for a in axes}
        top = mem.assign(score=mem["cluster_prob"] * np.log1p(mem["n_runs"])).nlargest(12, "score")
        clusters.append(
            {
                "id": int(c),
                "label": label_cluster(label_basis),
                "size": int(len(mem)),
                "n_runs": int(mem["n_runs"].sum()),
                "center_idm": idm_center,
                "members": [
                    {"name": r[name_col], "n_runs": int(r["n_runs"]), "n_offspring": int(r["n_offspring"]), "prob": round(float(r["cluster_prob"]), 2)}
                    for _, r in top.iterrows()
                ],
            }
        )
    major = fitted.nlargest(30, "n_runs")
    summary = {
        "category": category,
        "category_label": CATEGORY_LABELS[category],
        "min_runs": min_runs,
        "n_fit": int(fit_mask.sum()),
        "n_all": int(len(scores)),
        "k": int(k),
        "k_table": k_table,
        "gmm_vs_kmeans_ari": round(float(agree), 3),
        "cluster_axes": axes,
        "weights": {a: round(float(w), 3) for a, w in zip(axes, weight)},
        "distribution": cluster_distribution(fitted, k),
        "clusters": clusters,
        "pca": {
            "ratio": [round(float(r), 3) for r in ratio],
            "loadings": [{a: round(float(v), 3) for a, v in zip(axes, row)} for row in loadings],
            "points": [
                {"name": r[name_col], "n_runs": int(r["n_runs"]), "cluster": int(r["cluster"]), "prob": round(float(r["cluster_prob"]), 2),
                 "x": round(float(xy[0]), 3), "y": round(float(xy[1]), 3)}
                for (_, r), xy in zip(fitted.iterrows(), coords)
            ],
        },
        "major": [
            {"name": r[name_col], "n_runs": int(r["n_runs"]), "cluster": int(r["cluster"]), "prob": round(float(r["cluster_prob"]), 2),
             **{a: round(float(r[a]), 2) for a in AXES}}
            for _, r in major.iterrows()
        ],
    }
    return out, summary


def run(df: pd.DataFrame, target: str = "idm", mode: str = "pooled") -> tuple[pd.DataFrame, dict]:
    """mode: "pooled" = 産駒の全出走をそのまま比べる（既定） / "within" = 同じ産駒の中で比べる（以前の方式）"""
    col, scale, unit = TARGETS[target]
    if mode == "pooled":
        centered = prepare_pooled(df, col, scale=scale)
    else:
        centered = center_within_horse(df, col, scale=scale)
    x_sd = df[AXES].std()
    tables, report = [], {
        "axes": AXES, "axis_labels": AXIS_LABELS, "axis_units": AXIS_UNITS, "entities": {},
        "target": target, "unit": unit, "mode": mode,
        # 表で「—」にする閾値: 同じ馬の中での出来のばらつき（標準偏差）の 3%
        "neutral": round(0.03 * centered.attrs["dev_sd"], 3),
    }
    for entity, (name_col, line_col) in ENTITIES.items():
        logger.info("fit %s", entity)
        res = fit_hierarchy(centered, name_col, line_col, CATEGORIES)
        rel = {"global": split_half_reliability(centered, name_col, AXES, 600).round(2).to_dict()}
        for cat in CATEGORIES:
            rel[cat] = split_half_reliability(centered[centered["category"] == cat], name_col, CONDITION_AXES, 400).round(2).to_dict()
        ent_report = {"reliability": rel, "tau": {}, "categories": {}}
        # 馬単位と同じく、コース×距離帯（6カテゴリ）に分けてからその中でクラスタリングする。
        # カテゴリ共通（global）の推定は、カテゴリ別推定の事前分布としてだけ使う
        for cat in CATEGORIES:
            fit_mask = res[cat]["n_runs"] >= MIN_RUNS.get(cat, DEFAULT_MIN_RUNS)
            scores = to_effect(res[cat], x_sd, fit_mask)
            ent_report["tau"][cat] = {a: round(float(np.sqrt(v)) * 2 * float(x_sd[a]), 2) for a, v in res[cat].attrs["tau2"].items() if a in AXES}
            # 重みには、推定が安定しているカテゴリ共通の信頼性を使う（カテゴリ別は父馬が少なく値がぶれる）
            out, summary = cluster_one(scores, name_col, cat, rel["global"])
            logger.info("%s / %s: K=%d (fit %d)", entity, cat, summary["k"], summary["n_fit"])
            ent_report["categories"][cat] = summary
            t = out.rename(columns={name_col: "entity_name", line_col: "line_code"})
            t["entity_type"] = entity
            t["category"] = cat
            t["cluster_label"] = t["cluster"].map({c["id"]: c["label"] for c in summary["clusters"]})
            tables.append(t)
        report["entities"][entity] = ent_report
    table = pd.concat(tables, ignore_index=True)
    keep = ["entity_type", "entity_name", "line_code", "category", "n_runs", "n_offspring"] + AXES + [f"{a}_se" for a in AXES] + [
        "cluster",
        "cluster_label",
        "cluster_prob",
        "fit_member",
    ]
    return table[keep], report


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--project-id", required=True)
    p.add_argument("--cache", type=Path, help="entry_residual の parquet（指定時は BigQuery から読まない）")
    p.add_argument("--out-json", type=Path, required=True)
    p.add_argument("--no-upload", action="store_true")
    p.add_argument("--target", choices=list(TARGETS), default="idm", help="出来の物差し（idm: レース後 IDM / pct: 着順パーセンタイル）")
    p.add_argument("--mode", choices=["pooled", "within"], default="pooled",
                   help="pooled: 産駒の全出走をそのまま比べる / within: 同じ産駒の中で比べる（両方を走った産駒だけが材料）")
    args = p.parse_args()

    from google.cloud import bigquery

    client = bigquery.Client(project=args.project_id)
    if args.cache and args.cache.exists():
        df = pd.read_parquet(args.cache)
    else:
        df = client.query(f"select * from `{args.project_id}.aptitude.entry_residual`").to_dataframe()
        df["race_date"] = pd.to_datetime(df["race_date"].astype(str))
        if args.cache:
            df.to_parquet(args.cache)
    report_end = str(df["race_date"].max().date())
    table, report = run(df, args.target, args.mode)
    report["x_sd"] = {a: round(float(df[a].std()), 4) for a in AXES}
    report["data_range"] = [str(df["race_date"].min().date()), report_end]
    report["n_entries"] = int(len(df))
    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(report, ensure_ascii=False, indent=1))
    logger.info("wrote %s", args.out_json)
    if not args.no_upload:
        table_name = "pedigree_aptitude" if args.target == "idm" else f"pedigree_aptitude_{args.target}"
        client.load_table_from_dataframe(
            table,
            f"{args.project_id}.aptitude.{table_name}",
            job_config=bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE"),
        ).result()
        logger.info("loaded %d rows into aptitude.%s", len(table), table_name)


if __name__ == "__main__":
    main()
