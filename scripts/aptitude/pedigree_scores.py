"""父馬・母父馬の9軸の適性スコアと、高低・レース展開タイプ（Issue #474）。

クラスタリングはやめた（2026-11-29）。父馬の適性は連続的で、クラスタが不安定だったため（ARI 0.16〜0.34）。
代わりに、軸ごとの高低（低 / 中間 / 高）と、上がり・ラップの形・全体時計の高低によるレース展開タイプを出す
（aptitude_types.py）。#476 の Target Encoding のキーに使う。

推定:
  - 既定は「産駒の全出走をそのまま比べる」（--mode pooled）。片方の条件しか走らない産駒も材料になる
  - 系統 → 父馬（カテゴリ共通）→ 父馬×カテゴリ の順に経験ベイズで縮約（aptitude_model.fit_hierarchy）
  - 出来の物差しは --target idm（レース後 IDM）/ pct（着順パーセンタイル）

出力:
  - BigQuery aptitude.pedigree_aptitude（pct は pedigree_aptitude_pct）: 父馬/母父馬 × カテゴリ × 9軸のスコア・高低・タイプ
  - JSON（--out-json）: レビュー用レポートの入力

使い方:
    .venv/bin/python scripts/aptitude/pedigree_scores.py --project-id <PROJECT_ID> --target idm --out-json <出力先>/pedigree_scores_idm.json
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from aptitude_model import (  # noqa: E402
    AXES,
    AXIS_LABELS,
    AXIS_UNITS,
    CONDITION_AXES,
    TARGETS,
    center_within_horse,
    fit_hierarchy,
    prepare_pooled,
    split_half_reliability,
)
from aptitude_types import (  # noqa: E402
    TYPE_KEYS,
    add_levels_and_type,
    distribution_by_type,
    level_dict,
    pedigree_neutral,
    type_definitions,
)

logger = logging.getLogger(__name__)

ENTITIES = {
    "sire": ("sire_name", "sire_line_code"),
    "broodmare_sire": ("broodmare_sire_name", "broodmare_sire_line_code"),
}
CATEGORIES = ["turf_sprint", "turf_mile", "turf_intermediate", "turf_long", "dirt_sprint", "dirt_middle_long"]
CATEGORY_LABELS = {
    "turf_sprint": "芝 短距離（<1400m）",
    "turf_mile": "芝 マイル（1400–1799m）",
    "turf_intermediate": "芝 中距離（1800–2199m）",
    "turf_long": "芝 長距離（≥2200m）",
    "dirt_sprint": "ダート 短距離（<1400m）",
    "dirt_middle_long": "ダート 中長距離（≥1400m）",
}
# 集計・表示の対象: そのカテゴリで産駒が MIN_RUNS 走以上の父馬・母父馬（平均的な個体の基準と、分布の集計に使う）
MIN_RUNS = 100
N_MAJOR = 40  # 表に出す主要な父馬の数（産駒の出走数順）


def to_effect(df: pd.DataFrame, x_sd: pd.Series, base_mask: pd.Series) -> pd.DataFrame:
    """傾きを「条件が ±1σ 変わったときの出来の差」（= 傾き × 2σ）に換算し、平均的な個体を 0 にそろえる。

    推定値には全体に共通する傾向（どの馬も4歳以降は IDM が上がる、など）が含まれているので、
    base_mask の個体の出走数加重平均を引いて「平均的な父馬と比べてどうか」にする。
    """
    out = df.copy()
    w = out.loc[base_mask, "n_runs"].to_numpy()
    for a in AXES:
        out[a] = out[a] * 2 * x_sd[a]
        out[f"{a}_se"] = out[f"{a}_se"] * 2 * x_sd[a]
        out[a] = out[a] - np.average(out.loc[base_mask, a], weights=w)
    return out


def summarize_category(scores: pd.DataFrame, name_col: str, cat: str, neutral: dict[str, float]) -> dict:
    base = scores[scores["n_runs"] >= MIN_RUNS]
    types = {}
    for key in TYPE_KEYS:
        mem = base[base["type_key"] == key].nlargest(12, "n_runs")
        types[key] = {
            "n": int((base["type_key"] == key).sum()),
            "members": [{"name": r[name_col], "n_runs": int(r["n_runs"]), "type_key": r["type_key"], "type_cands": list(r["type_cands"]),
                         "type_mids": list(r["type_mids"]), "levels": level_dict(r, AXES)} for _, r in mem.iterrows()],
        }
    major = base.nlargest(N_MAJOR, "n_runs")
    return {
        "category": cat,
        "category_label": CATEGORY_LABELS[cat],
        "min_runs": MIN_RUNS,
        "n_base": int(len(base)),
        "n_all": int(len(scores)),
        "neutral": neutral,
        "types": types,
        "distribution": distribution_by_type(base, AXES),
        # 照合用（llm_check.py）: そのカテゴリで産駒 MIN_RUNS 走以上の全個体の高低とタイプ
        "levels_all": {r[name_col]: {"type_key": r["type_key"], "type_cands": list(r["type_cands"]), "levels": level_dict(r, AXES)}
                       for _, r in base.iterrows()},
        "major": [
            {"name": r[name_col], "n_runs": int(r["n_runs"]), "type_key": r["type_key"], "type_cands": list(r["type_cands"]),
             "type_mids": list(r["type_mids"]), "levels": level_dict(r, AXES), **{a: round(float(r[a]), 2) for a in AXES}}
            for _, r in major.iterrows()
        ],
    }


def run(df: pd.DataFrame, target: str = "idm", mode: str = "pooled") -> tuple[pd.DataFrame, dict]:
    """mode: "pooled" = 産駒の全出走をそのまま比べる（既定） / "within" = 同じ産駒の中で比べる"""
    col, scale, unit = TARGETS[target]
    centered = prepare_pooled(df, col, scale=scale) if mode == "pooled" else center_within_horse(df, col, scale=scale)
    x_sd = df[AXES].std()
    tables = []
    report = {"axes": AXES, "axis_labels": AXIS_LABELS, "axis_units": AXIS_UNITS, "race_types": type_definitions(),
              "target": target, "unit": unit, "mode": mode, "entities": {},
              "neutral_rule": "そのカテゴリの父馬（母父馬）どうしの値のばらつき（標準偏差）の 0.25 倍"}
    for entity, (name_col, line_col) in ENTITIES.items():
        logger.info("fit %s", entity)
        res = fit_hierarchy(centered, name_col, line_col, CATEGORIES)
        rel = {"global": split_half_reliability(centered, name_col, AXES, 600).round(2).to_dict()}
        for cat in CATEGORIES:
            rel[cat] = split_half_reliability(centered[centered["category"] == cat], name_col, CONDITION_AXES, 400).round(2).to_dict()
        ent = {"reliability": rel, "categories": {}}
        for cat in CATEGORIES:
            base_mask = res[cat]["n_runs"] >= MIN_RUNS
            scores = to_effect(res[cat], x_sd, base_mask)
            # 中間の閾値: このカテゴリの父馬（産駒100走以上）どうしのばらつきの 0.25 倍（軸ごと）
            neutral = pedigree_neutral(scores[base_mask.to_numpy()], AXES)
            scores = add_levels_and_type(scores, AXES, neutral)
            ent["categories"][cat] = summarize_category(scores, name_col, cat, neutral)
            logger.info("%s / %s: base %d", entity, cat, ent["categories"][cat]["n_base"])
            t = scores.rename(columns={name_col: "entity_name", line_col: "line_code"})
            t["entity_type"], t["category"] = entity, cat
            t["type_cands"] = t["type_cands"].map(lambda v: ",".join(map(str, v)))
            t["type_mids"] = t["type_mids"].map(lambda v: ",".join(v))
            tables.append(t)
        report["entities"][entity] = ent
    table = pd.concat(tables, ignore_index=True)
    keep = (["entity_type", "entity_name", "line_code", "category", "n_runs", "n_offspring"] + AXES + [f"{a}_se" for a in AXES]
            + [f"{a}_level" for a in AXES] + ["type_key", "type_cands", "type_mids"])
    return table[keep], report


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--project-id", required=True)
    p.add_argument("--cache", type=Path, help="出走データの parquet（指定時は BigQuery から読まない）")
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
    table, report = run(df, args.target, args.mode)
    report["x_sd"] = {a: round(float(df[a].std()), 4) for a in AXES}
    report["data_range"] = [str(df["race_date"].min().date()), str(df["race_date"].max().date())]
    report["n_entries"] = int(len(df))
    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(report, ensure_ascii=False, indent=1))
    logger.info("wrote %s", args.out_json)
    if not args.no_upload:
        table_name = "pedigree_aptitude" if args.target == "idm" else f"pedigree_aptitude_{args.target}"
        client.load_table_from_dataframe(
            table, f"{args.project_id}.aptitude.{table_name}",
            job_config=bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE"),
        ).result()
        logger.info("loaded %d rows into aptitude.%s", len(table), table_name)


if __name__ == "__main__":
    main()
