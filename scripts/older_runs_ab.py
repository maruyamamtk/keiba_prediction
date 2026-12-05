"""直近5走より前の IDM・競走成績（6走前以降・通算）の A/B（Issue #510）。

現行の過去走特徴量は直近5走（prev_race_key_1〜5）だけ。raw.race_results の全出走から、当該レースより前の走だけで
次の2案を作り、training_data（キャッシュ）に列を足して比べる。

- older: 6走前以降だけの件数・IDM 平均/最大・勝率/3着内率（平滑化）・着順率平均・レース内相対値・近5走との IDM 差
- career: 全走の同じ指標 ＋ 近走 ema_idm − 生涯最高 IDM

as-of の取り方: 馬ごとに日付順の累積（件数・和・最大）を持ち、merge_asof（同日は含めない）で直前の走 k までの累積を取る。
6走前以降の値は k−5 番目の走までの累積（= 直近5走を除いた分）。

usage:
  .venv/bin/python scripts/older_runs_ab.py fetch <出力フォルダ> [<project_id>]
  .venv/bin/python scripts/older_runs_ab.py arms <training_data.parquet> <出力フォルダ>
  MODEL_META=<meta.json> VALID_END=YYYY-MM-DD SEEDS=1,2,3,4,5,6 \
    .venv/bin/python scripts/older_runs_ab.py ab <training_data.parquet> <出力フォルダ> base older career
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

M = 5  # 勝率・3着内率の平滑化の強さ（件数 M 相当の事前分布）
RECENT = 5  # 既存特徴量が使っている直近の走数

FETCH_SQL = """
select horse_id, race_date, finish_position, num_horses, idm
from `{project}.raw.race_results`
where horse_id is not null
"""


def run_fetch(out: Path, project: str) -> None:
    import db_dtypes  # noqa: F401
    from google.cloud import bigquery
    df = bigquery.Client(project=project).query(FETCH_SQL.format(project=project)).to_dataframe()
    df.to_parquet(out / "history.parquet", index=False)
    print(len(df), df.race_date.min(), df.race_date.max())


def cumulative_history(h: pd.DataFrame) -> pd.DataFrame:
    """馬ごとに日付順の通し番号 idx と、その走を含む累積（件数・和・最大）を付ける。

    着順 0（取消・除外等）は件数・率に入れない。IDM 欠損は IDM の件数・和・最大に入れない。
    """
    h = h.drop_duplicates(["horse_id", "race_date"]).copy()
    h["race_date"] = pd.to_datetime(h["race_date"])
    h = h.sort_values(["horse_id", "race_date"], kind="mergesort").reset_index(drop=True)
    g = h.groupby("horse_id", sort=False)
    h["idx"] = g.cumcount()
    fp = h["finish_position"].fillna(0).astype(int)
    valid = fp > 0
    nh = h["num_horses"].astype(float).where(lambda s: s > 0)
    idm = h["idm"].astype(float)
    parts = {
        "n": valid.astype(int),
        "win": (fp == 1).astype(int),
        "top3": (valid & (fp <= 3)).astype(int),
        "fpr_n": (valid & nh.notna()).astype(int),
        "fpr": (fp / nh).where(valid).fillna(0.0),
        "idm_n": idm.notna().astype(int),
        "idm": idm.fillna(0.0),
    }
    for k, v in parts.items():
        h[f"c_{k}"] = v.groupby(h["horse_id"], sort=False).cumsum()
    h["c_idm_max"] = idm.fillna(-np.inf).groupby(h["horse_id"], sort=False).cummax().replace(-np.inf, np.nan)
    return h


def _stats(c: pd.DataFrame, prior_win: float, prior_top3: float, prefix: str) -> pd.DataFrame:
    """累積（の差）から件数・率・IDM 平均を作る。件数 0 は NaN。"""
    n = c["c_n"]
    o = pd.DataFrame(index=c.index)
    o[f"{prefix}_n_runs"] = n
    o[f"{prefix}_win_rate"] = ((c["c_win"] + M * prior_win) / (n + M)).where(n > 0)
    o[f"{prefix}_top3_rate"] = ((c["c_top3"] + M * prior_top3) / (n + M)).where(n > 0)
    o[f"{prefix}_mean_fp_rate"] = (c["c_fpr"] / c["c_fpr_n"]).where(c["c_fpr_n"] > 0)
    o[f"{prefix}_mean_idm"] = (c["c_idm"] / c["c_idm_n"]).where(c["c_idm_n"] > 0)
    return o


def build_features(h: pd.DataFrame, q: pd.DataFrame) -> pd.DataFrame:
    """q（race_id, horse_number, horse_id, race_date）の各行について、当該日より前の走だけで older / career 列を作る。

    返り値は q と同じ行順。追加で確認用の last_idm / last_fp（直前の走）と recent_mean_idm（直近5走の IDM 平均）を返す。
    """
    h = cumulative_history(h)
    valid = h["finish_position"].fillna(0) > 0
    prior_win = float((h.loc[valid, "finish_position"] == 1).mean())
    prior_top3 = float((h.loc[valid, "finish_position"] <= 3).mean())

    qq = q[["horse_id", "race_date"]].copy()
    qq["race_date"] = pd.to_datetime(qq["race_date"])
    qq["_row"] = np.arange(len(qq))
    qq = qq.sort_values("race_date", kind="mergesort")
    cum_cols = [c for c in h.columns if c.startswith("c_")]
    hk = h[["horse_id", "race_date", "idx", "finish_position", "idm", *cum_cols]].sort_values("race_date", kind="mergesort")
    last = pd.merge_asof(qq, hk, on="race_date", by="horse_id", allow_exact_matches=False, direction="backward")
    last = last.sort_values("_row").reset_index(drop=True)

    # k−5 番目の走までの累積（= 直近5走より前）
    old_key = pd.DataFrame({"horse_id": last["horse_id"], "idx": last["idx"] - RECENT})
    # idx−5 が負（6走未満）・直前の走なしは一致しないので NaN → 件数・和は 0、最大は NaN のまま
    old = old_key.merge(h[["horse_id", "idx", *cum_cols]], on=["horse_id", "idx"], how="left")[cum_cols]
    car = last[cum_cols].copy()
    sums = [c for c in cum_cols if c != "c_idm_max"]
    old[sums] = old[sums].fillna(0.0)
    car[sums] = car[sums].fillna(0.0)

    out = pd.concat([_stats(old, prior_win, prior_top3, "older"),
                     _stats(car, prior_win, prior_top3, "career")], axis=1)
    out["older_max_idm"] = old["c_idm_max"].values
    out["career_max_idm"] = car["c_idm_max"].values
    rec_n = car["c_idm_n"] - old["c_idm_n"]
    out["recent_mean_idm"] = ((car["c_idm"] - old["c_idm"]) / rec_n).where(rec_n > 0)
    out["older_idm_gap"] = out["recent_mean_idm"] - out["older_mean_idm"]  # 近5走 − それより前（上り調子なら正）
    out["last_idm"] = last["idm"].values
    out["last_fp"] = last["finish_position"].values
    out.insert(0, "horse_number", q["horse_number"].values)
    out.insert(0, "race_id", q["race_id"].values)
    for c in ("older_max_idm", "older_mean_idm", "career_max_idm", "career_mean_idm"):  # レース内の最大との差
        out[f"{c}_diff"] = out[c] - out.groupby("race_id")[c].transform("max")
    return out


ARMS = {
    "older": ["older_n_runs", "older_win_rate", "older_top3_rate", "older_mean_fp_rate", "older_mean_idm",
              "older_max_idm", "older_max_idm_diff", "older_mean_idm_diff", "older_idm_gap"],
    "career": ["career_n_runs", "career_win_rate", "career_top3_rate", "career_mean_fp_rate", "career_mean_idm",
               "career_max_idm", "career_max_idm_diff", "career_mean_idm_diff", "idm_from_peak"],
}


def run_arms(td_path: str, out: Path) -> None:
    import db_dtypes  # noqa: F401
    td = pd.read_parquet(td_path, columns=["race_id", "horse_number", "horse_id", "race_date",
                                           "idm_1", "finish_position_1", "mean_idm", "ema_idm"])
    h = pd.read_parquet(out / "history.parquet")
    f = build_features(h, td)
    f["idm_from_peak"] = td["ema_idm"].values - f["career_max_idm"].values  # 近走の加重平均 − 生涯最高

    # 定義の確認: 直前の走が既存の idm_1 / finish_position_1 と一致するか、直近5走の IDM 平均が mean_idm と一致するか
    both = td["idm_1"].notna() & f["last_idm"].notna()
    yr = pd.to_datetime(td["race_date"]).dt.year
    meta = {
        "rows": len(td),
        "last_found": round(float(f["last_idm"].notna().mean()), 4),
        "idm_1_match": round(float((np.abs(td["idm_1"][both] - f["last_idm"][both]) < 1e-6).mean()), 4),
        "fp_1_match": round(float((td["finish_position_1"][both] == f["last_fp"][both]).mean()), 4),
        "mean_idm_match_0.5": round(float((np.abs(td["mean_idm"] - f["recent_mean_idm"]) < 0.5)[
            td["mean_idm"].notna() & f["recent_mean_idm"].notna()].mean()), 4),
        "has_older_by_year": (f["older_n_runs"] > 0).groupby(yr).mean().round(3).to_dict(),
        "career_n_runs_median_by_year": f["career_n_runs"].groupby(yr).median().to_dict(),
    }
    for arm, cols in ARMS.items():
        f[["race_id", "horse_number", *cols]].to_parquet(out / f"arm_{arm}.parquet", index=False)
        meta[f"{arm}:describe"] = f[cols].describe().loc[["count", "mean", "50%"]].round(3).to_dict()
    json.dump(meta, open(out / "arms_meta.json", "w"), indent=1, ensure_ascii=False, default=str)
    print(json.dumps(meta, indent=1, ensure_ascii=False, default=str))


def main() -> None:
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "fetch":
        out = Path(sys.argv[2]); out.mkdir(parents=True, exist_ok=True)
        run_fetch(out, sys.argv[3] if len(sys.argv) > 3 else os.environ["GCP_PROJECT_ID"])
    elif cmd == "arms":
        run_arms(sys.argv[2], Path(sys.argv[3]))
    elif cmd == "ab":
        from te_audit import summarize_ab
        from unused_data import run_ab  # base = training_data のまま、案 = base + arm_<案>.parquet の列
        run_ab(sys.argv[2], Path(sys.argv[3]), sys.argv[4:])
        summarize_ab(Path(sys.argv[3]))
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
