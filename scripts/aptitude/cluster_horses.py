"""馬ごとの適性タイプの推定とクラスタリング（Issue #475 の先行版・重賞勝ち馬のレビュー用）。

1. 父馬・母父馬の8軸スコア（カテゴリ共通）を推定する（cluster_pedigree と同じ方法）
2. 馬ごとの事前分布 = 父馬 : 母父馬 = 2 : 1 の加重平均（血量 1/2 と 1/4 に合わせた暫定値）
3. 馬自身の出走（レース後 IDM を馬ごとに中心化）で事前分布を更新する（経験ベイズ）
   → 出走が少ない馬は血統どおり、走るほど本人のデータが効く
4. 15走以上の馬すべてで GMM を学習し、2020年以降の重賞勝ち馬を割り当てる

使い方:
    .venv/bin/python scripts/aptitude/cluster_horses.py --project-id <PROJECT_ID> \
        --end-date 2026-11-29 --pedigree-json <pedigree_clusters.json> --out-json <horse_clusters.json>
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.mixture import GaussianMixture

sys.path.insert(0, str(Path(__file__).resolve().parent))
from aptitude_model import AXES, AXIS_LABELS, center_within_horse, fit_hierarchy, fit_level, pooled_slope  # noqa: E402
from cluster_pedigree import choose_k, label_cluster  # noqa: E402

logger = logging.getLogger(__name__)

SQL_DIR = Path(__file__).resolve().parent / "sql"
SIRE_WEIGHT = 2 / 3  # 父馬 : 母父馬 = 2 : 1
MIN_RUNS_FIT = 15
MIN_RUNS_RELIABILITY = 30
GRADED_SINCE = "2020-01-01"
HORSE_MIN_SXX = 1.0
MIN_ARI = 0.7  # 馬単位は K=4 前後で安定性が高いので、安定なものの中で BIC 最小を選ぶ

GRADED_SQL = """
select rr.horse_id, any_value(rr.horse_name) as horse_name,
  array_agg(struct(r.race_date, r.race_name, r.race_class, r.course_type, r.distance, r.venue_name)
            order by r.race_class, r.race_date desc) as wins
from `{project_id}`.raw.race_info r
join `{project_id}`.raw.race_results rr using (race_id)
where r.race_date >= '{since}' and rr.finish_position = 1
  and r.course_type in ('turf', 'dirt') and r.race_class in ('G1', 'G2', 'G3')
group by rr.horse_id
"""


def horse_prior(df: pd.DataFrame, sire: pd.DataFrame, bms: pd.DataFrame, base: np.ndarray) -> pd.DataFrame:
    """馬ごとの事前分布（父馬と母父馬の加重平均）。片方が分からなければ、分かる方と全体平均で埋める。"""
    h = df[["horse_id", "sire_name", "broodmare_sire_name"]].drop_duplicates("horse_id")
    s = h[["sire_name"]].merge(sire[["sire_name"] + AXES], on="sire_name", how="left")[AXES].to_numpy()
    b = h[["broodmare_sire_name"]].merge(bms[["broodmare_sire_name"] + AXES], on="broodmare_sire_name", how="left")[AXES].to_numpy()
    s = np.where(np.isnan(s), base, s)
    b = np.where(np.isnan(b), base, b)
    out = h[["horse_id"]].copy()
    out[AXES] = SIRE_WEIGHT * s + (1 - SIRE_WEIGHT) * b
    return out


def run_split_reliability(centered: pd.DataFrame, base: np.ndarray, sigma2: float) -> dict[str, float]:
    """各馬の出走を日付順に交互に2つに分け、それぞれで推定した値の相関（血統の事前分布は使わない）。"""
    d = centered.sort_values(["horse_id", "race_date"]).copy()
    d["half"] = d.groupby("horse_id").cumcount() % 2
    fits = []
    for h in (0, 1):
        f = fit_level(d[d["half"] == h], "horse_id", AXES, base, sigma2, min_sxx=HORSE_MIN_SXX).set_index("horse_id")
        fits.append(f[f["n_runs"] >= MIN_RUNS_RELIABILITY // 2])
    common = fits[0].index.intersection(fits[1].index)
    logger.info("reliability horses: %d", len(common))
    return {a: round(float(fits[0].loc[common, a].corr(fits[1].loc[common, a])), 2) for a in AXES}


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--project-id", required=True)
    p.add_argument("--end-date", default="2026-11-29")
    p.add_argument("--cache", type=Path)
    p.add_argument("--out-json", type=Path, required=True)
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

    centered = center_within_horse(df, "perf_idm")
    sigma2 = float(centered["residual"].var())
    base = pooled_slope(centered, AXES, "horse_id")
    sire = fit_hierarchy(centered, "sire_name", "sire_line_code", [])["global"]
    bms = fit_hierarchy(centered, "broodmare_sire_name", "broodmare_sire_line_code", [])["global"]
    prior = horse_prior(centered, sire, bms, base)
    horses = fit_level(centered, "horse_id", AXES, prior, sigma2, prior_key="horse_id", min_sxx=HORSE_MIN_SXX)
    logger.info("horse tau(IDM slope): %s", {a: round(float(np.sqrt(v)), 2) for a, v in horses.attrs["tau2"].items()})
    reliability = run_split_reliability(centered, base, sigma2)
    logger.info("horse reliability: %s", reliability)

    # 「平均的な馬と比べた、条件が典型的な幅（±1σ）だけ変わったときの IDM の差」に換算
    x_sd = df[AXES].std()
    fit_mask = horses["n_runs"] >= MIN_RUNS_FIT
    w = horses.loc[fit_mask, "n_runs"].to_numpy()
    for a in AXES:
        horses[a] = horses[a] * 2 * x_sd[a]
        horses[a] = horses[a] - np.average(horses.loc[fit_mask, a], weights=w)

    weight = np.sqrt(np.clip([reliability[a] for a in AXES], 0.05, 1.0))
    sd = horses.loc[fit_mask, AXES].to_numpy().std(0)
    x_all = horses[AXES].to_numpy() / sd * weight
    x_fit = x_all[fit_mask.to_numpy()]
    k, k_table = choose_k(x_fit, min_ari=MIN_ARI)
    gm = GaussianMixture(k, covariance_type="diag", n_init=10, random_state=0).fit(x_fit)
    order = np.argsort(-np.bincount(gm.predict(x_fit), minlength=k))
    proba = gm.predict_proba(x_all)[:, order]
    horses["cluster"] = proba.argmax(1)
    horses["cluster_prob"] = proba.max(1)
    logger.info("K=%d %s", k, k_table)

    meta = df[["horse_id", "sire_name", "broodmare_sire_name", "horse_age", "race_date"]].sort_values("race_date")
    last = meta.groupby("horse_id").agg(
        sire=("sire_name", "first"), bms=("broodmare_sire_name", "first"), last_run=("race_date", "max"), first_run=("race_date", "min")
    )
    surf = df.groupby("horse_id")["course_type"].agg(lambda s: round(float((s == "dirt").mean()), 2)).rename("dirt_share")
    horses = horses.set_index("horse_id").join(last).join(surf)

    graded = client.query(GRADED_SQL.replace("{project_id}", args.project_id).replace("{since}", GRADED_SINCE)).to_dataframe()
    graded = graded.set_index("horse_id").join(horses, how="inner")
    logger.info("graded winners with scores: %d", len(graded))

    fitted = horses[fit_mask.to_numpy()]
    clusters = []
    idm_sd = fitted[AXES].std()
    for c in range(k):
        mem_all = fitted[fitted["cluster"] == c]
        mem_g = graded[graded["cluster"] == c]
        # 名前は「各軸のばらつきに対して、どれだけ偏っているか」で付ける。馬単位ではコース形状の軸も
        # まとまりの分かれ目になっているので、信頼性の重みは名前の判定に使わない
        label_basis = {a: float(np.average(mem_all[a], weights=mem_all["n_runs"]) / idm_sd[a]) for a in AXES}
        sires = mem_g["sire"].value_counts()
        all_sires = graded["sire"].value_counts()
        clusters.append(
            {
                "id": int(c),
                "label": label_cluster(label_basis),
                "size_all": int(len(mem_all)),
                "size_graded": int(len(mem_g)),
                "center_idm": {a: float(np.average(mem_all[a], weights=mem_all["n_runs"])) for a in AXES},
                "top_sires": [
                    {"name": s, "n": int(n), "of": int(all_sires[s]), "share": round(n / all_sires[s], 2)} for s, n in sires.head(10).items()
                ],
            }
        )

    def win_list(wins) -> list[dict]:
        return [
            {"date": str(w["race_date"]), "name": w["race_name"], "grade": w["race_class"], "surface": w["course_type"], "distance": int(w["distance"]), "venue": w["venue_name"]}
            for w in wins
        ]

    rows = []
    for hid, r in graded.iterrows():
        rows.append(
            {
                "horse_id": hid,
                "name": r["horse_name"],
                "sire": r["sire"],
                "bms": r["bms"],
                "cluster": int(r["cluster"]),
                "prob": round(float(r["cluster_prob"]), 2),
                "n_runs": int(r["n_runs"]),
                "dirt_share": float(r["dirt_share"]),
                "wins": win_list(r["wins"]),
                **{a: round(float(r[a]), 2) for a in AXES},
            }
        )
    # 父馬 × クラスタ（重賞勝ち馬の頭数）
    ct = graded.groupby(["sire", "cluster"]).size().unstack(fill_value=0)
    ct = ct.loc[ct.sum(1).sort_values(ascending=False).index]
    crosstab = [{"sire": s, "total": int(row.sum()), "counts": [int(row.get(c, 0)) for c in range(k)]} for s, row in ct.head(30).iterrows()]

    out = {
        "since": GRADED_SINCE,
        "end_date": args.end_date,
        "min_runs_fit": MIN_RUNS_FIT,
        "n_fit": int(fit_mask.sum()),
        "k": int(k),
        "k_table": k_table,
        "reliability": reliability,
        "weights": {a: round(float(v), 3) for a, v in zip(AXES, weight)},
        "sire_weight": round(SIRE_WEIGHT, 3),
        "clusters": clusters,
        "horses": rows,
        "sire_crosstab": crosstab,
        "axis_labels": AXIS_LABELS,
    }
    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str))
    logger.info("wrote %s", args.out_json)


if __name__ == "__main__":
    main()
