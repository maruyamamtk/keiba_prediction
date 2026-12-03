"""既存 Target Encoding（TE）の点検: スムージング・水準統合・as-of（Issue #491）。

usage:
  # 1. SQL を解析して TE 列ごとのキー・擬似カウント m・期間枠・マスク条件を一覧にする
  .venv/bin/python scripts/te_audit.py inventory <出力フォルダ>
  # 2. TE の元データ（feature_query_raw.sql の temp_te_history_base と同じ定義）を BigQuery から取得する
  .venv/bin/python scripts/te_audit.py fetch <出力フォルダ> [<project_id>]
  # 3. 主要 TE（騎手・調教師・種牡馬・母馬・馬）を SQL と同じ式で再現し、training_data と突合する（as-of 確認）
  .venv/bin/python scripts/te_audit.py reproduce <training_data.parquet> <出力フォルダ>
  # 4. 水準の件数ごとの TE の分布とノイズ（較正の傾き）、経験ベイズで見た m
  .venv/bin/python scripts/te_audit.py levels <出力フォルダ>
  # 5. 平滑化・水準統合を変えた案の置換列（派生列込み）を作る
  .venv/bin/python scripts/te_audit.py arms <training_data.parquet> <出力フォルダ>
  # 6. A/B（案の置換列を training_data に上書きして学習。base も作り直した値、cache はキャッシュのまま）
  MODEL_META=<meta.json> VALID_END=YYYY-MM-DD SEEDS=1,2,3,4,5,6 \
    .venv/bin/python scripts/te_audit.py ab <training_data.parquet> <出力フォルダ> <案> [<案> ...]

TE は SQL と同じく「当日より前（range between W preceding and 1 preceding）」の件数・3着内数から
(s + m * prior) / (n + m) で作る。再現値が training_data と一致すれば、TE が当日を含まない as-of になっている確認になる。
"""
from __future__ import annotations

import datetime
import gc
import json
import os
import re
import sys
from pathlib import Path

import db_dtypes  # noqa: F401  （BigQuery の dbdate 型を読むため）
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
SQL_PATH = ROOT / "src/ml/features/feature_query_raw.sql"

FAMILIES = ("jockey", "trainer", "sire", "mare", "horse")
KEYS = ["race_id", "horse_number"]
TE_DEFAULT = 0.22     # 中央値もないときの補完値（SQL の coalesce(x, 中央値, 0.22)）
DIFF_DEFAULT = 0.0
COUNT_BINS = [0, 1, 3, 5, 10, 20, 50, 100, 300, 1000, np.inf]
LEVELS_FROM = "2021-01-01"   # 5年窓が埋まってからの行だけでノイズを見る
EB_ASOF = "2025-05-01"       # 経験ベイズの m は A/B の最初の検証期間より前の時点で決める
MERGE_MIN = 10               # 水準統合案: 件数がこれ未満の水準は上位の水準の値を使う

# 下位の水準 → 上位の水準（階層・統合案で縮める先）。どの家系も同じ接尾辞
PARENT = {
    "course_type": "", "venue": "", "distance_band": "", "direction": "", "jockey": "", "season": "",
    "distance_change": "", "weight_carried_change": "",
    "distance": "distance_band",
    "course_type_venue": "course_type", "course_type_distance": "course_type",
    "course_type_distance_venue": "course_type_distance",
}
# 馬の TE_diff の過去走平均の列名（SQL の h_*_diff の略称）
HORSE_AVG_NAME = {
    "course_type": "course_type", "venue": "venue", "distance_band": "distance_band", "distance": "distance",
    "direction": "direction", "jockey": "jockey", "season": "season", "course_type_venue": "cv",
    "course_type_distance": "cd", "course_type_distance_venue": "cdv", "distance_change": "dc",
    "weight_carried_change": "wcc",
}


# ---------------------------------------------------------------- SQL の解析
TE_PAT = re.compile(
    r"safe_divide\(\s*coalesce\(sum\((?P<num>[^\n]*?)\)\s*over\s*\(\s*partition by (?P<keys>[^\n]*?)\s+"
    r"order by [^\n]*?\s+(?P<kind>range|rows) between (?P<lo>[\w ]+?) and (?P<hi>[\w ]+?)\s*\)\s*,\s*0\)\s*"
    r"\+\s*(?P<m>[\d.]+)\s*\*\s*(?P<prior>[\w.]+)\s*,(?P<den>.*?)\)\s*as\s+(?P<name>\w+)",
    re.S | re.I)
MASK_PAT = re.compile(r"\bif\(\s*(?P<cnt>\w+)\s*>=\s*(?P<k>\d+)\s*,\s*(?P<src>\w+)\s*,\s*null\s*\)\s*as\s+(?P<name>\w+)",
                      re.I)
CTE_PAT = re.compile(r"^,?(temp_\w+) as \(", re.M)


def parse_te_definitions(sql: str) -> pd.DataFrame:
    """SQL の TE 計算式（safe_divide(sum + m*prior, count + m)）を列ごとに抜き出す。

    戻り値の列: name / cte / keys / numerator / m / prior / frame（'1826' か 'unbounded'）/ line /
    mask_count / mask_min（IF(count >= k, name, NULL) の条件。ないときは NaN）
    """
    ctes = [(m.start(), m.group(1)) for m in CTE_PAT.finditer(sql)]

    def cte_at(pos: int) -> str:
        name = ""
        for start, n in ctes:
            if start > pos:
                break
            name = n
        return name

    masks = {}
    for mm in MASK_PAT.finditer(sql):
        masks.setdefault(mm["src"], (mm["cnt"], int(mm["k"])))
    rows = []
    for mm in TE_PAT.finditer(sql):
        lo = mm["lo"].strip().lower()
        cnt, k = masks.get(mm["name"], (None, np.nan))
        rows.append({
            "name": mm["name"], "cte": cte_at(mm.start()),
            "keys": ",".join(k_.strip() for k_ in mm["keys"].split(",")),
            "numerator": " ".join(mm["num"].split()), "m": float(mm["m"]), "prior": mm["prior"],
            "frame": "unbounded" if lo.startswith("unbounded") else lo.split()[0],
            "frame_end": mm["hi"].strip().lower(), "line": sql.count("\n", 0, mm.start()) + 1,
            "mask_count": cnt, "mask_min": k,
        })
    return pd.DataFrame(rows)


def family_specs(defs: pd.DataFrame) -> dict[str, list[dict]]:
    """家系ごとの主要 TE（3着内率・全体平均に縮める・TE ブロック内）。先頭が家系全体の TE。"""
    out = {}
    for fam in FAMILIES:
        d = defs[(defs.cte == f"temp_{fam}_te_pre") & (defs.numerator == "is_top3")]
        specs = []
        for r in d.itertuples():
            suffix = r.name[len(fam) + 1:-3] if r.name != f"{fam}_te" else ""
            specs.append({"name": r.name, "suffix": suffix, "keys": r.keys.split(","), "m": r.m,
                          "window": None if r.frame == "unbounded" else int(r.frame),
                          "mask_count": r.mask_count, "mask_min": r.mask_min})
        specs.sort(key=lambda s: s["suffix"] != "")
        out[fam] = specs
    return out


def extract_cte(sql: str, name: str) -> str:
    """SQL から1つの CTE の本文（`name as ( ... )`）を括弧の対応で切り出す。"""
    m = re.search(rf"^,?{name} as \(", sql, re.M)
    if not m:
        raise ValueError(f"CTE {name} が見つからない")
    i, depth = m.end(), 1
    while depth:
        depth += {"(": 1, ")": -1}.get(sql[i], 0)
        i += 1
    return f"{name} as (" + sql[m.end():i]


# ---------------------------------------------------------------- as-of 集計（純粋な関数）
def asof_sums(gid: np.ndarray, day: np.ndarray, y: np.ndarray, window: int | None,
              include_today: bool = False) -> tuple[np.ndarray, np.ndarray]:
    """各行と同じグループの [day - window, day - 1] の件数と y の合計（window=None は全期間）。

    SQL の `partition by キー order by unix_date(race_date) range between window preceding and 1 preceding`
    と同じ。include_today=True は当日を含めた版（as-of 確認の対照用）。
    """
    gid = np.asarray(gid, dtype=np.int64)
    day = np.asarray(day, dtype=np.int64)
    y = np.asarray(y, dtype=float)
    span = int(day.max() - day.min()) + window + 10 if window else int(day.max() - day.min()) + 10
    base = day.min() - (window or 0) - 5
    key = gid * span + (day - base)
    order = np.argsort(key, kind="stable")
    ks = key[order]
    cn = np.arange(1, len(ks) + 1, dtype=float)
    cs = np.cumsum(y[order])

    def cum(q: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        idx = np.searchsorted(ks, q, side="right") - 1
        ok = idx >= 0
        return np.where(ok, cn[np.maximum(idx, 0)], 0.0), np.where(ok, cs[np.maximum(idx, 0)], 0.0)

    hi = key if include_today else key - 1
    lo = key - window - 1 if window else gid * span  # 全期間: グループの先頭より前（day - base >= 5）
    n_hi, s_hi = cum(hi)
    n_lo, s_lo = cum(lo)
    return n_hi - n_lo, s_hi - s_lo


def smooth(n: np.ndarray, s: np.ndarray, m: float | np.ndarray, prior: float | np.ndarray) -> np.ndarray:
    return (s + m * prior) / (n + m)


def race_rank_desc(race: pd.Series, x: pd.Series) -> pd.Series:
    """RANK() OVER (PARTITION BY race_id ORDER BY x DESC NULLS LAST)。NULL どうしは同順位（非NULL数+1）。"""
    return x.groupby(race.values).rank(method="min", ascending=False, na_option="bottom")


def race_median_fill(race: pd.Series, x: pd.Series, default: float) -> pd.Series:
    """coalesce(x, percentile_cont(x, 0.5) over (partition by race_id), default)"""
    med = x.groupby(race.values).transform("median")
    return x.fillna(med).fillna(default)


def prior_mean_excl(horse: pd.Series, order_key: pd.Series, x: pd.Series) -> pd.Series:
    """avg(x) over (partition by horse order by 日付 rows between unbounded preceding and 1 preceding)。NULL は除く。"""
    df = pd.DataFrame({"h": horse.values, "o": order_key.values, "x": x.values}, index=x.index)
    df = df.sort_values(["h", "o"], kind="stable")
    g = df.groupby("h", sort=False)
    s = g["x"].transform(lambda v: v.fillna(0).cumsum().shift(1))
    c = g["x"].transform(lambda v: v.notna().astype(float).cumsum().shift(1))
    out = (s / c.where(c > 0)).reindex(x.index)
    return out


def eb_m(n: np.ndarray, s: np.ndarray, p_parent: np.ndarray, min_n: int = 5) -> tuple[float, float]:
    """経験ベイズ（ベータ二項の積率法）の擬似カウント m* = p(1-p)/τ²。τ² は「上位の率からの真のずれ」の分散。

    観測の率 r = s/n は E[(r - p)²] = τ² + p(1-p)/n なので、τ² = mean((r-p)² - p(1-p)/n)（n >= min_n の水準）。
    τ² <= 0（水準間の差が二項のばらつき以下）のときは m* = inf。
    """
    ok = n >= min_n
    n, s, p = n[ok], s[ok], p_parent[ok]
    if len(n) == 0:
        return np.nan, np.inf
    r = s / n
    tau2 = float(np.mean((r - p) ** 2 - p * (1 - p) / n))
    pbar = float(np.mean(p))
    return tau2, (pbar * (1 - pbar) / tau2 if tau2 > 0 else np.inf)


# ---------------------------------------------------------------- 履歴と TE の計算
def load_history(out: Path) -> pd.DataFrame:
    h = pd.read_parquet(out / "te_history.parquet")
    h["race_date"] = pd.to_datetime(h["race_date"])
    h["day"] = (h["race_date"] - pd.Timestamp("1970-01-01")).dt.days.astype(np.int64)
    h["distance_change"] = h.pop("distance_change_type")
    h["weight_carried_change"] = h.pop("weight_carried_change_type")
    return h.reset_index(drop=True)


def group_ids(h: pd.DataFrame, keys: list[str]) -> np.ndarray:
    keys = [{"distance_change_type": "distance_change",
             "weight_carried_change_type": "weight_carried_change"}.get(k, k) for k in keys]
    return h.groupby(keys, dropna=False, sort=False).ngroup().values


def compute_family(h: pd.DataFrame, specs: list[dict], g: float, arm: str = "base",
                   m_star: dict | None = None, include_today: bool = False) -> dict[str, pd.Series]:
    """家系の TE（マスク後の生値）を案ごとに計算する。戻り値は列名 → 値（h の行順）と n_<列名>（水準の件数）。

    arm: base（SQL と同じ m・全体平均へ縮める）/ m30（m=30）/ m_eb（列ごとの経験ベイズ m、全体平均へ）/
         hier（上位の水準の TE へ縮める、m=経験ベイズ m）/ merge（件数 < MERGE_MIN の水準は上位の水準の値）
    """
    y = h["is_top3"].values.astype(float)
    ns, ss, out = {}, {}, {}
    for sp in specs:
        n, s = asof_sums(group_ids(h, sp["keys"]), h["day"].values, y, sp["window"], include_today)
        ns[sp["suffix"]], ss[sp["suffix"]] = n, s
    by_suffix = {sp["suffix"]: sp for sp in specs}
    raw: dict[str, np.ndarray] = {}

    def value(suffix: str) -> np.ndarray:
        if suffix in raw:
            return raw[suffix]
        sp, n, s = by_suffix[suffix], ns[suffix], ss[suffix]
        parent = PARENT.get(suffix, "") if suffix else None
        if arm == "base" or (suffix == "" and arm in ("hier", "merge")):
            v = smooth(n, s, sp["m"], g)
        elif arm == "m30":
            v = smooth(n, s, 30.0, g)
        elif arm == "m_eb":
            v = smooth(n, s, m_star[sp["name"]]["m_global"], g)
        elif arm == "hier":
            v = smooth(n, s, m_star[sp["name"]]["m_parent"], value(parent))
        elif arm == "merge":
            v = np.where(n >= MERGE_MIN, smooth(n, s, sp["m"], g), value(parent))
        else:
            raise ValueError(arm)
        raw[suffix] = v
        return v

    ent_n = ns[""]
    for sp in specs:
        v = value(sp["suffix"])
        if sp["mask_count"]:  # マスクは家系全体の件数（SQL と同じ）
            v = np.where(ent_n >= sp["mask_min"], v, np.nan)
        out[sp["name"]] = pd.Series(v, index=h.index)
        out["n_" + sp["name"]] = pd.Series(ns[sp["suffix"]], index=h.index)
    return out


def build_final_columns(h: pd.DataFrame, fam_values: dict[str, dict], specs: dict[str, list[dict]],
                        td_keys: pd.DataFrame, cols_in_td: set[str]) -> pd.DataFrame:
    """マスク後の生値から training_data と同じ最終列（中央値補完・_diff・_rank・_diff_rank・馬の _diff_avg）を作る。

    td_keys: training_data の race_id / horse_number（行順を保つ）。戻り値は td_keys と同じ行順。
    """
    hk = h[KEYS + ["horse_id", "race_date"]].copy()
    final: dict[str, pd.Series] = {}
    race = td_keys["race_id"]
    pos = pd.MultiIndex.from_frame(hk[KEYS])
    tpos = pd.MultiIndex.from_frame(td_keys[KEYS])
    idx = pos.get_indexer(tpos)

    def to_td(v: pd.Series) -> pd.Series:
        arr = np.where(idx >= 0, v.values[np.maximum(idx, 0)], np.nan)
        return pd.Series(arr, index=td_keys.index)

    for fam, sps in specs.items():
        vals = fam_values[fam]
        top = sps[0]["name"]
        for sp in sps:
            name = sp["name"]
            raw_td = to_td(vals[name])
            if name in cols_in_td:
                final[name] = race_median_fill(race, raw_td, TE_DEFAULT)
            if name + "_rank" in cols_in_td:
                final[name + "_rank"] = race_rank_desc(race, final[name])
            if sp["suffix"]:
                diff_td = raw_td - to_td(vals[top])
                if name + "_diff" in cols_in_td:
                    final[name + "_diff"] = race_median_fill(race, diff_td, DIFF_DEFAULT)
                if name + "_diff_rank" in cols_in_td:
                    final[name + "_diff_rank"] = race_rank_desc(race, final[name + "_diff"])
        if fam == "horse":  # 馬の TE_diff の過去走平均（temp_horse_te_diff_pre/summary）
            for sp in sps[1:]:
                short = HORSE_AVG_NAME[sp["suffix"]]
                d = vals[sp["name"]] - vals[top]
                rk = race_rank_desc(hk["race_id"], d)
                for col, x in ((f"horse_{short}_te_diff_avg", d),
                               (f"horse_{short}_te_diff_rank_avg", rk.where(d.notna()))):
                    if col in cols_in_td:
                        avg = prior_mean_excl(hk["horse_id"], hk["race_date"], x)
                        final[col] = race_median_fill(race, to_td(avg), DIFF_DEFAULT)
    return pd.DataFrame(final, index=td_keys.index)


def solve_global_mean(h: pd.DataFrame, fam: dict, td: pd.DataFrame) -> float:
    """SQL の global_top3_rate は実行日基準（current_date の直近5年）なので、training_data の jockey_te から逆算する。"""
    n = fam["n_jockey_te"].values
    s_te = fam["jockey_te"]
    m = td.set_index(KEYS)["jockey_te"]
    v = m.reindex(pd.MultiIndex.from_frame(h[KEYS])).values
    ok = s_te.notna().values & ~np.isnan(v)
    y = h["is_top3"].values.astype(float)
    _, s = asof_sums(group_ids(h, ["jockey_code"]), h["day"].values, y, 1826)
    g = (v[ok] * (n[ok] + 10) - s[ok]) / 10
    return float(np.median(g))


# ---------------------------------------------------------------- サブコマンド
def run_inventory(out: Path) -> None:
    sql = SQL_PATH.read_text(encoding="utf-8")
    d = parse_te_definitions(sql)
    d["prior_mismatch"] = d.numerator.str.contains("is_top1") & d.prior.str.contains("top3")
    d.to_csv(out / "te_inventory.csv", index=False)
    print(d.drop(columns=["numerator"]).to_string())
    # 期間の枠の点検（as-of）: entity で区切る window は全て「1 preceding」で終わるか
    frames = re.findall(r"(rows|range) between ([\w ]+?) and ([\w ]+?)\s*\)", sql, re.I)
    print("window 枠:", pd.Series([f"{a} {b} .. {c}".lower() for a, b, c in frames]).value_counts().to_dict())
    no_order = []
    for m in re.finditer(r"over\s*\(", sql, re.I):
        i, depth = m.end(), 1
        while depth:
            depth += {"(": 1, ")": -1}.get(sql[i], 0)
            i += 1
        body = " ".join(sql[m.end():i - 1].split())
        if "order by" not in body.lower():
            no_order.append(body)
    print("order by なしの window:", pd.Series(no_order).value_counts().to_dict())


def run_fetch(out: Path, project: str) -> None:
    from google.cloud import bigquery
    sql = SQL_PATH.read_text(encoding="utf-8")
    q = ("with " + extract_cte(sql, "temp_te_history_raw") + "\n," + extract_cte(sql, "temp_te_history_base")
         + """
select race_id, horse_number, horse_id, race_date, course_type, venue_code, distance, distance_band, direction,
  jockey_code, trainer_code, sire_name, dam_name, age_band, season, distance_change_type,
  weight_carried_change_type, is_top3
from temp_te_history_base""").format(project_id=project)
    # training_data を生成したときの horse_master に合わせる（#478 のバックフィル前に生成された表と比べるとき）
    hm = os.environ.get("HORSE_MASTER_TABLE")
    if hm:
        q = q.replace(f"`{project}`.raw.horse_master\n", f"`{project}`.raw.{hm}\n")
        print("horse_master →", hm)
    client = bigquery.Client(project=project)
    h = client.query(q).to_dataframe(create_bqstorage_client=True)
    h.to_parquet(out / "te_history.parquet", index=False)
    print("te_history", h.shape, h.race_date.min(), h.race_date.max())
    # 結果のない過去の出走（race_results が欠けていると is_top3=0 として件数に入る）
    chk = client.query(f"""
select extract(year from r_i.race_date) as year, count(*) as n_runs,
  countif(r_r.race_id is null) as no_result
from `{project}`.raw.horse_results h_r
  join `{project}`.raw.race_info r_i on h_r.race_id = r_i.race_id
  left join `{project}`.raw.race_results r_r on h_r.race_id = r_r.race_id and h_r.horse_number = r_r.horse_number
where coalesce(r_i.course_type, '') != 'obstacle'
group by 1 order by 1""").to_dataframe()
    chk.to_csv(out / "missing_results_by_year.csv", index=False)
    print(chk.to_string())


def _specs() -> dict[str, list[dict]]:
    return family_specs(parse_te_definitions(SQL_PATH.read_text(encoding="utf-8")))


def run_reproduce(td_path: str, out: Path) -> None:
    specs = _specs()
    h = load_history(out)
    cols = [sp["name"] for sps in specs.values() for sp in sps]
    import pyarrow.parquet as pq
    names = set(pq.ParquetFile(td_path).schema.names)
    want = [c for c in names if any(c.startswith(f + "_") for f in FAMILIES) and "_te" in c]
    td = pd.read_parquet(td_path, columns=KEYS + ["race_date"] + want)
    jockey = compute_family(h, specs["jockey"], 0.0)
    g = solve_global_mean(h, jockey, td)
    print("global_top3_rate（逆算）", round(g, 6))
    vals = {fam: compute_family(h, sps, g) for fam, sps in specs.items()}
    final = build_final_columns(h, vals, specs, td[KEYS], set(want))
    rows = []
    for c in final.columns:
        a, b = final[c].values.astype(float), td[c].values.astype(float)
        both = ~np.isnan(a) & ~np.isnan(b)
        rows.append({"column": c, "n": int(both.sum()), "match": float(np.mean(np.abs(a[both] - b[both]) < 1e-6)),
                     "max_abs": float(np.max(np.abs(a[both] - b[both]))) if both.any() else np.nan,
                     "nan_mismatch": int((np.isnan(a) != np.isnan(b)).sum())})
    rep = pd.DataFrame(rows)
    # 当日を含めた版（対照）: これが一致しないことで、検査が「当日を含むか」を見分けられることを示す
    today = {fam: compute_family(h, sps, g, include_today=True) for fam, sps in specs.items()}
    raw_rows = []
    hk = pd.MultiIndex.from_frame(h[KEYS])
    tdi = td.set_index(KEYS)
    for fam, sps in specs.items():
        for sp in sps:
            c = sp["name"]
            v_td = tdi[c].reindex(hk).values.astype(float)
            for label, src in (("asof", vals), ("incl_today", today)):
                v = src[fam][c].values
                ok = ~np.isnan(v) & ~np.isnan(v_td)
                raw_rows.append({"column": c, "version": label,
                                 "match": float(np.mean(np.abs(v[ok] - v_td[ok]) < 1e-6))})
    raw = pd.DataFrame(raw_rows).pivot(index="column", columns="version", values="match").reset_index()
    rep = rep.merge(raw, on="column", how="left")
    rep.to_csv(out / "reproduce.csv", index=False)
    json.dump({"global_top3_rate": g}, open(out / "reproduce_meta.json", "w"))
    pd.set_option("display.width", 200)
    print(rep.to_string())
    print("一致率 < 0.999 の列:", rep[rep.match < 0.999].column.tolist())


def run_levels(out: Path) -> None:
    """水準の件数ビンごとに、TE の散らばりと「TE が示すずれが実際の3着内率にどれだけ出るか」（較正の傾き）。

    傾き = OLS(y - 基準, TE - 基準)。基準は家系全体の TE では全体平均 g、下位の水準では上位の水準の TE。
    1 に近いほど平滑化が適切、1 より小さいほど TE のずれが大きすぎる（ノイズ・平滑化不足）、大きいほど縮めすぎ。
    """
    specs = _specs()
    h = load_history(out)
    g = json.load(open(out / "reproduce_meta.json"))["global_top3_rate"]
    use = (h["race_date"] >= LEVELS_FROM).values
    y = h["is_top3"].values.astype(float)
    rows, eb = [], []
    asof_day = (pd.Timestamp(EB_ASOF) - pd.Timestamp("1970-01-01")).days
    for fam, sps in specs.items():
        vals = compute_family(h, sps, g)
        raw_nomask = {sp["suffix"]: smooth(*asof_sums(group_ids(h, sp["keys"]), h["day"].values, y, sp["window"]),
                                           sp["m"], g) for sp in sps}
        for sp in sps:
            name, suf = sp["name"], sp["suffix"]
            te = raw_nomask[suf]
            ref = np.full(len(h), g) if not suf else raw_nomask[PARENT[suf]]
            n = vals["n_" + name].values
            b = pd.cut(n, COUNT_BINS, right=False)
            df = pd.DataFrame({"bin": b, "x": te - ref, "y": y - ref, "te": te})[use]
            for bin_, d in df.groupby("bin", observed=True):
                vx = float(np.var(d.x))
                rows.append({"family": fam, "column": name, "n_bin": str(bin_), "rows": len(d),
                             "share": len(d) / use.sum(), "te_sd": float(d.te.std()), "dev_sd": float(np.sqrt(vx)),
                             "slope": float(np.cov(d.x, d.y)[0, 1] / vx) if vx > 0 and len(d) > 30 else np.nan})
            # 経験ベイズ m: EB_ASOF 時点の水準ごとの件数・3着内数（その日より前の窓）
            snap = h[(h.day < asof_day) & ((h.day >= asof_day - sp["window"]) if sp["window"] else True)]
            rename = {"distance_change_type": "distance_change", "weight_carried_change_type": "weight_carried_change"}
            gk = [rename.get(k, k) for k in sp["keys"]]
            pk = [rename.get(k, k) for k in next(s for s in sps if s["suffix"] == PARENT[suf])["keys"]] if suf else []
            # 上位水準のキーも足して集計する（距離 → 距離帯のように下位の水準から一意に決まるので水準は分かれない）
            lv = snap.groupby(gk + [k for k in pk if k not in gk], dropna=False)["is_top3"].agg(
                ["size", "sum"]).reset_index()
            tau_g, m_g = eb_m(lv["size"].values, lv["sum"].values.astype(float), np.full(len(lv), g))
            if suf:
                pr = snap.groupby(pk, dropna=False)["is_top3"].agg(["size", "sum"]).reset_index()
                pr["p"] = (pr["sum"] + 10 * g) / (pr["size"] + 10)
                lv = lv.merge(pr[pk + ["p"]], on=pk, how="left")
                tau_p, m_p = eb_m(lv["size"].values, lv["sum"].values.astype(float), lv["p"].values)
            else:
                tau_p, m_p = tau_g, m_g
            eb.append({"family": fam, "column": name, "m_sql": sp["m"], "mask": f"{sp['mask_count']}>={sp['mask_min']}",
                       "levels": len(lv), "levels_n_ge5": int((lv["size"] >= 5).sum()),
                       "median_n": float(lv["size"].median()), "tau2_global": tau_g, "m_global": m_g,
                       "tau2_parent": tau_p, "m_parent": m_p})
        del vals
        gc.collect()
    lev = pd.DataFrame(rows)
    lev.to_csv(out / "levels.csv", index=False)
    ebd = pd.DataFrame(eb)
    ebd.to_csv(out / "eb_m.csv", index=False)
    pd.set_option("display.width", 220)
    pd.set_option("display.max_rows", 500)
    print(ebd.round(5).to_string())
    print(lev.pivot_table(index="column", columns="n_bin", values="slope", sort=False).round(2).to_string())


def plot_levels(out: Path) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams["font.family"] = ["Hiragino Sans", "sans-serif"]
    lev = pd.read_csv(out / "levels.csv")
    lefts = list(COUNT_BINS[:-1])
    labels = [f"{a:g}-{b:g}" for a, b in zip(COUNT_BINS[:-1], COUNT_BINS[1:])]
    lev["x"] = lev.n_bin.str.extract(r"\[([\d.]+),")[0].astype(float).map(lefts.index)
    fig, axes = plt.subplots(2, len(FAMILIES), figsize=(4 * len(FAMILIES), 7), sharey="row")
    for j, fam in enumerate(FAMILIES):
        d = lev[lev.family == fam]
        for col, dd in d.groupby("column", sort=False):
            dd = dd.sort_values("x")
            x = dd.x.values
            lbl = col[len(fam) + 1:] or "(全体)"
            axes[0, j].plot(x, dd.dev_sd, marker=".", label=lbl, lw=1)
            axes[1, j].plot(x, dd.slope.clip(-1, 3), marker=".", lw=1)
        axes[0, j].set_title(fam)
        axes[1, j].axhline(1, color="k", lw=0.8)
        for a in axes[:, j]:
            a.set_xticks(range(len(labels)))
            a.set_xticklabels(labels, rotation=60, fontsize=7)
        axes[0, j].legend(fontsize=6)
    axes[0, 0].set_ylabel("TE - 基準 の SD")
    axes[1, 0].set_ylabel("較正の傾き（1=適切）")
    for a in axes[1]:
        a.set_xlabel("水準の件数（as-of）")
    fig.tight_layout()
    fig.savefig(out / "levels.png", dpi=110)
    print("saved", out / "levels.png")


ARMS = ("base", "m30", "m_eb", "hier", "merge")


def run_arms(td_path: str, out: Path, arms: list[str]) -> None:
    specs = _specs()
    h = load_history(out)
    g = json.load(open(out / "reproduce_meta.json"))["global_top3_rate"]
    eb = pd.read_csv(out / "eb_m.csv").set_index("column")
    eb = eb.replace([np.inf], 1e6)
    m_star = {c: {"m_global": float(r.m_global), "m_parent": float(r.m_parent)} for c, r in eb.iterrows()}
    import pyarrow.parquet as pq
    names = set(pq.ParquetFile(td_path).schema.names)
    want = sorted(c for c in names if any(c.startswith(f + "_") for f in FAMILIES) and "_te" in c)
    td = pd.read_parquet(td_path, columns=KEYS)
    for arm in arms:
        vals = {fam: compute_family(h, sps, g, arm=arm, m_star=m_star) for fam, sps in specs.items()}
        final = build_final_columns(h, vals, specs, td[KEYS], set(want))
        final = pd.concat([td[KEYS], final], axis=1)
        final.to_parquet(out / f"arm_{arm}.parquet", index=False)
        print(arm, final.shape, flush=True)
        del vals, final
        gc.collect()


def run_ab(td_path: str, out: Path, arms: list[str]) -> None:
    """案ごとに training_data の TE 列を置換列で上書きし、本番パラメータ固定・シードごとに学習・評価する。

    base を含むすべての案を arm_<案>.parquet（Python で作り直した値）で上書きするので、案どうしの差は TE の作り方の違いだけになる。
    cache はキャッシュの値のまま（作り直した値との違いの確認用）。
    """
    from src.models.lgbm_ranker_multi import LGBMRankerMulti, LGBMRankerMultiConfig
    from src.models.train import (
        evaluate_predictions, load_config, prepare_features_multi_label, split_train_valid_predict,
    )
    cfg = load_config()
    tr_cfg, dc = cfg["model"]["training"], cfg["data"]
    params = {**LGBMRankerMultiConfig().params, **json.load(open(os.environ["MODEL_META"]))["params"]}
    seeds = [int(s) for s in os.environ.get("SEEDS", "1,2,3").split(",")]
    valid_end = os.environ.get("VALID_END", "2026-11-29")
    rows = []
    for arm in arms:
        df = pd.read_parquet(td_path)
        if arm != "cache":  # cache: training_data のキャッシュのまま（base も作り直した値で上書きして条件を揃える）
            rep = pd.read_parquet(out / f"arm_{arm}.parquet")
            if not (rep["race_id"].values == df["race_id"].values).all() or \
                    not (rep["horse_number"].values == df["horse_number"].values).all():
                raise SystemExit(f"{arm}: 行順が training_data と一致しない")
            for c in rep.columns[2:]:
                df[c] = rep[c].values.astype(df[c].dtype) if df[c].dtype.kind == "f" else rep[c].values
            del rep
        train_df, valid_df, _ = split_train_valid_predict(
            df, datetime.date.fromisoformat(valid_end), tr_cfg["validation_months"])
        del df
        gc.collect()
        cats = dc.get("categorical_columns", [])
        X_tr, y_tr, g_tr = prepare_features_multi_label(train_df, dc["exclude_columns"], cats)
        X_va, y_va, g_va = prepare_features_multi_label(valid_df, dc["exclude_columns"], cats)
        fp = valid_df["finish_position"].fillna(0).values.astype(int)
        del train_df, valid_df
        gc.collect()
        cats = [c for c in cats if c in X_tr.columns] or None
        for seed in seeds:
            p = {**params, "seed": seed, "bagging_seed": seed, "feature_fraction_seed": seed}
            r = LGBMRankerMulti(LGBMRankerMultiConfig(
                params=p, num_boost_round=tr_cfg["num_boost_round"],
                early_stopping_rounds=tr_cfg["early_stopping_rounds"], log_evaluation=0))
            r.train(X_tr, y_tr, g_tr, X_va, y_va, g_va, categorical_feature=cats)
            m = evaluate_predictions(fp, r.predict(X_va), g_va)
            row = {"arm": arm, "seed": seed, "best_iter": r.model.best_iteration,
                   **{k: round(v, 5) for k, v in m.items()}}
            print(row, flush=True)
            rows.append(row)
        del X_tr, X_va
        gc.collect()
    res = pd.DataFrame(rows)
    path = out / f"ab_te_{valid_end}.csv"
    if path.exists():
        res = pd.concat([pd.read_csv(path), res]).drop_duplicates(["arm", "seed"], keep="last")
    res.to_csv(path, index=False)
    print(res.groupby("arm", sort=False)[["ndcg@5", "recall@5", "auc", "best_iter"]].mean().round(5).to_string())


def summarize_ab(out: Path) -> pd.DataFrame:
    """ab_te_<予測日>.csv を集めて、案ごと・指標ごとの対 base の差（同じシードどうし）を期間別・3期間平均で出す。"""
    frames = []
    for f in sorted(out.glob("ab_te_*.csv")):
        d = pd.read_csv(f)
        d["period"] = f.stem.removeprefix("ab_te_")
        frames.append(d)
    d = pd.concat(frames)
    base = d[d.arm == "base"].set_index(["period", "seed"])
    rows = []
    for arm in [a for a in d.arm.unique() if a != "base"]:
        a = d[d.arm == arm].set_index(["period", "seed"])
        for k in ("ndcg@5", "auc", "recall@5"):
            diff = (a[k] - base[k]).dropna()
            per = diff.groupby("period").mean()
            rows.append({"arm": arm, "metric": k, **per.round(5).to_dict(), "mean": round(float(diff.mean()), 5),
                         "wins": f"{int((diff > 0).sum())}/{len(diff)}"})
    res = pd.DataFrame(rows)
    res.to_csv(out / "ab_summary.csv", index=False)
    print(res.to_string())
    return res


def summarize_columns(out: Path) -> pd.DataFrame:
    """列ごとの要約（te_summary.csv）: 経験ベイズの m・件数10未満の行の割合・件数1以上の較正の傾き（行数で加重）・突合の一致率。"""
    lev = pd.read_csv(out / "levels.csv")
    lev["left"] = lev.n_bin.str.extract(r"\[([\d.]+),")[0].astype(float)
    small = lev[lev.left < 10].groupby("column").share.sum().rename("share_n_lt10")
    w = lev[(lev.left >= 1) & lev.slope.notna()]
    slope = w.groupby("column").apply(lambda d: np.average(d.slope, weights=d.rows), include_groups=False)
    s = pd.read_csv(out / "eb_m.csv").set_index("column").join(small).join(slope.rename("slope_w"))
    rep = out / "reproduce.csv"
    if rep.exists():
        s = s.join(pd.read_csv(rep).set_index("column")[["asof", "incl_today"]])
    cols = ["family", "m_sql", "mask", "levels", "median_n", "share_n_lt10", "slope_w", "m_global", "m_parent",
            "asof", "incl_today"]
    s = s[[c for c in cols if c in s.columns]]
    s.to_csv(out / "te_summary.csv")
    return s


def main() -> None:
    cmd = sys.argv[1]
    if cmd == "inventory":
        out = Path(sys.argv[2]); out.mkdir(parents=True, exist_ok=True)
        run_inventory(out)
    elif cmd == "fetch":
        out = Path(sys.argv[2]); out.mkdir(parents=True, exist_ok=True)
        run_fetch(out, sys.argv[3] if len(sys.argv) > 3 else os.environ["GCP_PROJECT_ID"])
    elif cmd == "reproduce":
        run_reproduce(sys.argv[2], Path(sys.argv[3]))
    elif cmd == "levels":
        run_levels(Path(sys.argv[2]))
        plot_levels(Path(sys.argv[2]))
        summarize_columns(Path(sys.argv[2]))
    elif cmd == "plot":
        plot_levels(Path(sys.argv[2]))
    elif cmd == "arms":
        run_arms(sys.argv[2], Path(sys.argv[3]), sys.argv[4:] or list(ARMS[1:]))
    elif cmd == "ab":
        run_ab(sys.argv[2], Path(sys.argv[3]), sys.argv[4:])
        summarize_ab(Path(sys.argv[3]))
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
