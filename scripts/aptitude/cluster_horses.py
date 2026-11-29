"""馬ごとの適性タイプの推定と、コース×距離帯ごとのクラスタリング（Issue #475 の先行版・重賞勝ち馬のレビュー用）。

1. 父馬・母父馬の8軸スコア（カテゴリ共通）を推定する（cluster_pedigree と同じ方法）
2. 馬ごとの事前分布 = 父馬 : 母父馬 = 2 : 1 の加重平均（血量 1/2 と 1/4 に合わせた暫定値）
3. 馬自身の全出走（レース後 IDM を馬ごとに中心化）で事前分布を更新する（経験ベイズ）＝ 馬の8軸（カテゴリ共通）
4. カテゴリ（芝 短/マイル/中/長・ダ 短/中長）ごとに、そのカテゴリの出走だけで条件軸
   （上がり・ペース・坂・回り・直線長）を推定し直す。出走が少なければ 3 の値に寄せる。
   成長型・芝ダ・距離は 3 の値をそのまま使う
5. クラスタリングの入力は成長型と条件軸の6軸（芝ダ・距離はカテゴリ分けに使ったので入れない）
6. カテゴリごとに、そのカテゴリで MIN_RUNS_FIT 走以上の馬で GMM を学習し、
   2020年以降の重賞勝ち馬を「勝った重賞のカテゴリ」に割り当てる（複数カテゴリで勝てばそれぞれに出る）

使い方:
    .venv/bin/python scripts/aptitude/cluster_horses.py --project-id <PROJECT_ID> \
        --end-date 2026-11-29 --out-json <horse_clusters.json>
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from aptitude_model import (  # noqa: E402
    AXES,
    AXIS_LABELS,
    CONDITION_AXES,
    EST_AXES,
    EST_CONDITION_AXES,
    TARGETS,
    center_within_horse,
    fit_hierarchy,
    fit_level,
    pooled_slope,
)
from cluster_pedigree import CATEGORIES, CATEGORY_LABELS, choose_k, cluster_distribution, label_cluster, winsorize  # noqa: E402

logger = logging.getLogger(__name__)

SQL_DIR = Path(__file__).resolve().parent / "sql"
SIRE_WEIGHT = 2 / 3  # 父馬 : 母父馬 = 2 : 1
MIN_RUNS_FIT = 8  # カテゴリ内の出走数
MIN_RUNS_RELIABILITY = 30
GRADED_SINCE = "2020-01-01"
HORSE_MIN_SXX = 1.0
MIN_ARI = 0.7  # 安定性がこれ以上の K の中で BIC 最小を選ぶ（なければ BIC 最小）
# カテゴリ内のクラスタリングに使う軸。芝ダ・距離はカテゴリ分けそのものに使った軸なので入れない。
# 入れると、芝の一流馬（ダートを走らず血統の値のまま）と、ダートを試して失敗した馬の差が「芝ダ」に出て、
# カテゴリ内の走り方の違いより強くクラスタを分けてしまう。表には参考として残す
CLUSTER_AXES = ["x_growth"] + CONDITION_AXES

GRADED_SQL = """
select rr.horse_id, any_value(rr.horse_name) as horse_name, r.race_date, r.race_name, r.race_class,
  r.course_type, r.distance, r.venue_name,
  case
    when r.course_type = 'turf' and r.distance < 1400 then 'turf_sprint'
    when r.course_type = 'turf' and r.distance < 1800 then 'turf_mile'
    when r.course_type = 'turf' and r.distance < 2200 then 'turf_intermediate'
    when r.course_type = 'turf' then 'turf_long'
    when r.distance < 1400 then 'dirt_sprint'
    else 'dirt_middle_long'
  end as category
from `{project_id}`.raw.race_info r
join `{project_id}`.raw.race_results rr using (race_id)
where r.race_date >= '{since}' and rr.finish_position = 1
  and r.course_type in ('turf', 'dirt') and r.race_class in ('G1', 'G2', 'G3')
  and not (r.venue_code = '04' and r.distance = 1000 and r.direction = 'straight')
group by rr.horse_id, r.race_id, r.race_date, r.race_name, r.race_class, r.course_type, r.distance, r.venue_name, r.venue_code, r.direction
"""


def clean_race_name(name: str) -> str:
    """BAA のレース名は固定長で、後ろに回次などが空白区切りで付く（例: "ＮＨＫマイルカップ      第26回  181"）。名前の部分だけ返す。"""
    return re.split(r"[ \u3000]{2,}", str(name).strip())[0]


def horse_prior(df: pd.DataFrame, sire: pd.DataFrame, bms: pd.DataFrame, base: np.ndarray) -> pd.DataFrame:
    """馬ごとの事前分布（父馬と母父馬の加重平均）。片方が分からなければ、分かる方と全体平均で埋める。"""
    h = df[["horse_id", "sire_name", "broodmare_sire_name"]].drop_duplicates("horse_id")
    s = h[["sire_name"]].merge(sire[["sire_name"] + EST_AXES], on="sire_name", how="left")[EST_AXES].to_numpy()
    b = h[["broodmare_sire_name"]].merge(bms[["broodmare_sire_name"] + EST_AXES], on="broodmare_sire_name", how="left")[EST_AXES].to_numpy()
    s = np.where(np.isnan(s), base, s)
    b = np.where(np.isnan(b), base, b)
    out = h[["horse_id"]].copy()
    out[EST_AXES] = SIRE_WEIGHT * s + (1 - SIRE_WEIGHT) * b
    return out


def run_split_reliability(centered: pd.DataFrame, base: np.ndarray, sigma2: float) -> dict[str, float]:
    """各馬の出走を日付順に交互に2つに分け、それぞれで推定した値の相関（血統の事前分布は使わない）。"""
    d = centered.sort_values(["horse_id", "race_date"]).copy()
    d["half"] = d.groupby("horse_id").cumcount() % 2
    fits = []
    for h in (0, 1):
        f = fit_level(d[d["half"] == h], "horse_id", EST_AXES, base, sigma2, min_sxx=HORSE_MIN_SXX).set_index("horse_id")
        fits.append(f[f["n_runs"] >= MIN_RUNS_RELIABILITY // 2])
    common = fits[0].index.intersection(fits[1].index)
    logger.info("reliability horses: %d", len(common))
    return {a: round(float(fits[0].loc[common, a].corr(fits[1].loc[common, a])), 2) for a in AXES}


def category_scores(centered: pd.DataFrame, glob: pd.DataFrame, cat: str, sigma2: float) -> pd.DataFrame:
    """カテゴリ内の馬の8軸。条件軸はカテゴリ内の出走で推定し直し（馬全体の値に縮約）、残りは馬全体の値。"""
    sub = centered[centered["category"] == cat]
    lv = fit_level(sub, "horse_id", EST_CONDITION_AXES, glob, sigma2, prior_key="horse_id", min_sxx=HORSE_MIN_SXX)
    fixed = [a for a in AXES if a not in CONDITION_AXES]
    return lv[["horse_id", "n_runs"] + CONDITION_AXES].merge(glob[["horse_id"] + fixed], on="horse_id", how="left")


def to_effect(scores: pd.DataFrame, x_sd: pd.Series, fit_mask: np.ndarray) -> pd.DataFrame:
    """傾き → 「条件が ±1σ 変わったときの IDM の差」に換算し、カテゴリ内の平均的な馬を 0 にそろえる。"""
    out = scores.copy()
    w = out.loc[fit_mask, "n_runs"].to_numpy()
    for a in AXES:
        out[a] = out[a] * 2 * x_sd[a]
        out[a] = out[a] - np.average(out.loc[fit_mask, a], weights=w)
    return out


def cluster_category(scores: pd.DataFrame, weight: np.ndarray, wins: pd.DataFrame, meta: pd.DataFrame, cat: str) -> dict:
    fit_mask = (scores["n_runs"] >= MIN_RUNS_FIT).to_numpy()
    x_raw = winsorize(scores[CLUSTER_AXES].to_numpy(), fit_mask)
    sd = x_raw[fit_mask].std(0)
    x_all = x_raw / sd * weight
    x_fit = x_all[fit_mask]
    k, k_table, gm = choose_k(x_fit, min_ari=MIN_ARI)
    order = np.argsort(-np.bincount(gm.predict(x_fit), minlength=k))
    proba = gm.predict_proba(x_all)[:, order]
    scores = scores.assign(cluster=proba.argmax(1), cluster_prob=proba.max(1)).set_index("horse_id").join(meta)

    cat_wins = wins[wins["category"] == cat]
    graded = scores.loc[scores.index.intersection(cat_wins["horse_id"].unique())]
    fitted = scores[fit_mask]
    idm_sd = fitted[AXES].std()
    logger.info("%s: K=%d fit=%d graded=%d %s", cat, k, len(fitted), len(graded), [(r["k"], r["ari"]) for r in k_table])

    all_sires = graded["sire"].value_counts()
    clusters = []
    for c in range(k):
        mem_all = fitted[fitted["cluster"] == c]
        mem_g = graded[graded["cluster"] == c]
        center = {a: float(mem_all[a].median()) for a in AXES}  # 中央値（外れ値に引っ張られないように）
        # 名前は「各軸のばらつきに対してどれだけ偏っているか」で付ける
        clusters.append(
            {
                "id": int(c),
                "label": label_cluster({a: center[a] / idm_sd[a] for a in CLUSTER_AXES}),
                "size_all": int(len(mem_all)),
                "size_graded": int(len(mem_g)),
                "center_idm": center,
                "top_sires": [
                    {"name": s, "n": int(n), "of": int(all_sires[s]), "share": round(n / all_sires[s], 2)}
                    for s, n in mem_g["sire"].value_counts().head(10).items()
                ],
            }
        )

    rows = []
    for hid, r in graded.iterrows():
        hw = cat_wins[cat_wins["horse_id"] == hid].sort_values(["race_class", "race_date"], ascending=[True, False])
        rows.append(
            {
                "horse_id": hid,
                "name": hw["horse_name"].iloc[0],
                "sire": r["sire"],
                "bms": r["bms"],
                "cluster": int(r["cluster"]),
                "prob": round(float(r["cluster_prob"]), 2),
                "n_runs": int(r["n_runs"]),
                "n_runs_total": int(r["n_runs_total"]),
                "wins": [
                    {"date": str(w.race_date), "name": clean_race_name(w.race_name), "grade": w.race_class, "distance": int(w.distance), "venue": w.venue_name}
                    for w in hw.itertuples()
                ],
                **{a: round(float(r[a]), 2) for a in AXES},
            }
        )
    ct = graded.groupby(["sire", "cluster"]).size().unstack(fill_value=0)
    ct = ct.loc[ct.sum(1).sort_values(ascending=False).index] if len(ct) else ct
    crosstab = [{"sire": s, "total": int(row.sum()), "counts": [int(row.get(c, 0)) for c in range(k)]} for s, row in ct.head(25).iterrows()]
    return {
        "category": cat,
        "category_label": CATEGORY_LABELS[cat],
        "n_fit": int(fit_mask.sum()),
        "k": int(k),
        "k_table": k_table,
        "weights": {ax: round(float(w), 3) for ax, w in zip(CLUSTER_AXES, weight)},
        "distribution": cluster_distribution(fitted, k),
        "clusters": clusters,
        "horses": rows,
        "sire_crosstab": crosstab,
    }


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--project-id", required=True)
    p.add_argument("--end-date", default="2026-11-29")
    p.add_argument("--cache", type=Path)
    p.add_argument("--out-json", type=Path, required=True)
    p.add_argument("--target", choices=list(TARGETS), default="idm", help="出来の物差し（idm: レース後 IDM / pct: 着順パーセンタイル）")
    args = p.parse_args()

    from google.cloud import bigquery

    client = bigquery.Client(project=args.project_id)
    if args.cache and args.cache.exists():
        df = pd.read_parquet(args.cache)
    else:
        sql = (SQL_DIR / "entry_residual.sql").read_text().replace("{project_id}", args.project_id).replace("{end_date}", args.end_date)
        df = client.query(sql).to_dataframe()
        df["race_date"] = pd.to_datetime(df["race_date"].astype(str))
        if args.cache:
            df.to_parquet(args.cache)
    logger.info("entries: %d", len(df))

    col, scale, unit = TARGETS[args.target]
    centered = center_within_horse(df, col, scale=scale)
    sigma2 = float(centered["residual"].var())
    base = pooled_slope(centered, EST_AXES, "horse_id")
    sire = fit_hierarchy(centered, "sire_name", "sire_line_code", [])["global"]
    bms = fit_hierarchy(centered, "broodmare_sire_name", "broodmare_sire_line_code", [])["global"]
    prior = horse_prior(centered, sire, bms, base)
    glob = fit_level(centered, "horse_id", EST_AXES, prior, sigma2, prior_key="horse_id", min_sxx=HORSE_MIN_SXX)
    reliability = run_split_reliability(centered, base, sigma2)
    logger.info("horse reliability: %s", reliability)
    weight = np.sqrt(np.clip([reliability[a] for a in CLUSTER_AXES], 0.05, 1.0))

    meta = (
        df.sort_values("race_date")
        .groupby("horse_id")
        .agg(sire=("sire_name", "first"), bms=("broodmare_sire_name", "first"), n_runs_total=("race_id", "size"))
    )
    wins = client.query(GRADED_SQL.replace("{project_id}", args.project_id).replace("{since}", GRADED_SINCE)).to_dataframe()
    x_sd = df[AXES].std()

    categories = {}
    for cat in CATEGORIES:
        scores = category_scores(centered, glob, cat, sigma2)
        fit_mask = (scores["n_runs"] >= MIN_RUNS_FIT).to_numpy()
        scores = to_effect(scores, x_sd, fit_mask)
        categories[cat] = cluster_category(scores, weight, wins, meta, cat)

    out = {
        "since": GRADED_SINCE,
        "end_date": args.end_date,
        "target": args.target,
        "unit": unit,
        "neutral": round(0.03 * centered.attrs["dev_sd"], 3),
        "min_runs_fit": MIN_RUNS_FIT,
        "reliability": reliability,
        "weights": {a: round(float(v), 3) for a, v in zip(CLUSTER_AXES, weight)},
        "cluster_axes": CLUSTER_AXES,
        "sire_weight": round(SIRE_WEIGHT, 3),
        "x_sd": {ax: round(float(x_sd[ax]), 4) for ax in AXES},
        "n_graded_horses": int(wins["horse_id"].nunique()),
        "categories": categories,
        "axis_labels": AXIS_LABELS,
    }
    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str))
    logger.info("wrote %s", args.out_json)


if __name__ == "__main__":
    main()
