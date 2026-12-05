"""未活用のテキスト・系列・外部データの寄与を調べる（Issue #494）。

候補（入手可否・リークは docs/unused_data/README.md）:
  text      ZKB（前走の成績拡張）のコメント4種を事前学習済みモデルで埋め込み → PCA
  cha_seq   CHA（本追切）の追切指数・終いF指数の前走からの変化（過去走との差）
  cya       CYA（調教分析）の数値項目（仕上指数・調教量評価など）と仕上指数の前走からの変化
  tyb_wx    TYB（直前情報）の当日の天候・馬場状態（発走約17分前・8:00 の予測には間に合わない）
  odds_move TYB の単複オッズ（発走約17分前）と前日の基準オッズからの変化（購入時点で使える）

usage:
  # 1. 固定長ファイル（ローカル downloaded_files と GCS から写したもの）を parquet に
  .venv/bin/python scripts/unused_data.py parse <出力フォルダ> <JRDB/TYB のフォルダ>...
  # 2. CHA を BigQuery から取る
  .venv/bin/python scripts/unused_data.py fetch_cha <出力フォルダ> [<project_id>]
  # 3. コメントを埋め込む（sentence-transformers を入れた別 venv で）
  <emb_venv>/bin/python scripts/unused_data.py embed <出力フォルダ>
  # 4. 候補ごとの列を training_data の行順で作る（arm_<候補>.parquet）
  .venv/bin/python scripts/unused_data.py features <training_data.parquet> <出力フォルダ>
  # 5. 分離: 本番モデルの予測（md493 の lgbm・6シード平均）に足したときの 3着内 AUC の伸び（交差）
  .venv/bin/python scripts/unused_data.py separation <training_data.parquet> <出力フォルダ> <予測フォルダ>
  # 6. 埋め込みの PCA / UMAP 図（別 venv で）
  <emb_venv>/bin/python scripts/unused_data.py plot <出力フォルダ> <図の出力フォルダ>
  # 7. A/B（base = training_data のまま、案 = base + 案の列）
  MODEL_META=<meta.json> VALID_END=YYYY-MM-DD SEEDS=1,2,3,4,5,6 \\
    .venv/bin/python scripts/unused_data.py ab <training_data.parquet> <出力フォルダ> base text ...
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

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

KEYS = ["race_id", "horse_number"]
ZKB_COMMENTS = {  # ZKB（= SKB の形式・馬番あり）のコメントの開始バイト（40バイト固定・cp932）
    "paddock": 113,  # パドックコメント（例: 胴短で腰高。余裕あり）
    "legs": 153,     # 脚元コメント（例: 特になし。）
    "flow": 193,     # 展開・結果のコメント（例: 乱ペースバテ合い前残り。）
    "race": 233,     # 当該馬のレースコメント（例: 押して中団、外を回って直線…）
}
TEXT_DIMS = 8          # コメント1種あたりの PCA の次元
MIN_GAP_DAYS = 5       # 前走のコメント（翌週木曜に公開）を使うのは前走から5日以上あとのレースだけ
CYA_GRADE = {"A": 4, "B": 3, "C": 2, "D": 1}


# ---------------------------------------------------------------------------
# 固定長の解析（バイト位置は cp932 に戻して数える。全角文字があるため）
# ---------------------------------------------------------------------------

def _num(b: bytes) -> float:
    s = b.decode("ascii", "replace").strip()
    try:
        return float(s.replace("+", "")) if s else np.nan
    except ValueError:
        return np.nan


def _text(b: bytes) -> str:
    return b.decode("cp932", "replace").replace("　", " ").strip()


def parse_zkb_line(line: str) -> dict | None:
    """ZKB 1行（UTF-8 に変換済み）→ 前走のレースキー・馬番・血統登録番号・日付・コメント4種。"""
    b = line.rstrip("\r\n").encode("cp932")
    if len(b) < 273:
        return None
    d = b[18:26].decode("ascii", "replace")
    if not d.isdigit():
        return None
    row = {"prev_race_id": b[0:8].decode("ascii"), "prev_horse_number": int(_num(b[8:10])),
           "horse_id": b[10:18].decode("ascii"), "prev_date": datetime.date(int(d[:4]), int(d[4:6]), int(d[6:]))}
    for k, p in ZKB_COMMENTS.items():
        row[k] = _text(b[p:p + 40])
    return row


def parse_cya_line(line: str) -> dict | None:
    """CYA 1行 → 調教分析の数値項目（調教コメント以降はファイルに入っていない）。"""
    b = line.rstrip("\r\n").encode("cp932")
    if len(b) < 35:
        return None
    row = {"race_id": b[0:8].decode("ascii"), "horse_number": int(_num(b[8:10])),
           "cya_type": _num(b[10:12]), "cya_course_kind": _num(b[12:13])}
    for i, k in enumerate(["slope", "wood", "dirt", "turf", "pool", "obstacle"]):
        row[f"cya_{k}"] = _num(b[13 + 2 * i:15 + 2 * i])
    row.update({"cya_distance": _num(b[25:26]), "cya_focus": _num(b[26:27]),
                "cya_oikiri_index": _num(b[27:30]), "cya_shiage_index": _num(b[30:33]),
                "cya_volume": float(CYA_GRADE.get(chr(b[33]), np.nan)),
                "cya_shiage_change": _num(b[34:35])})
    return row


def parse_tyb_line(line: str) -> dict | None:
    """TYB 1行 → 直前の単複オッズ・取得時刻・発走時刻・馬場状態・天候（バイト位置は docs 参照）。"""
    b = line.rstrip("\r\n").encode("cp932")
    if len(b) < 103:
        return None

    def hhmm(x: bytes) -> float:
        s = x.decode("ascii", "replace")
        return int(s[:2]) * 60 + int(s[2:]) if s.isdigit() else np.nan

    return {"race_id": b[0:8].decode("ascii"), "horse_number": int(_num(b[8:10])),
            "tyb_scratch": _num(b[47:48]), "tyb_track_code": _num(b[69:71]), "tyb_weather_code": _num(b[71:72]),
            "tyb_win_odds": _num(b[72:78]), "tyb_place_odds": _num(b[78:84]),
            "tyb_odds_min": hhmm(b[84:88]), "tyb_post_min": hhmm(b[99:103])}


PARSERS = {"ZKB": parse_zkb_line, "CYA": parse_cya_line, "TYB": parse_tyb_line}


def parse_dirs(dirs: list[Path], kind: str) -> pd.DataFrame:
    """フォルダ群から <kind>yymmdd.csv を読み、ファイル名（日付）順に後勝ちで1つにする。"""
    files = {}
    for d in dirs:
        for f in d.glob(f"{kind}[0-9]*.csv"):
            files[f.name] = f  # 同名は後のフォルダ（GCS の写し）を優先
    rows = []
    for name in sorted(files):
        with open(files[name], encoding="utf-8", errors="replace") as fh:
            for line in fh:
                r = PARSERS[kind](line)
                if r:
                    r["file"] = name
                    rows.append(r)
    df = pd.DataFrame(rows)
    key = ["horse_id", "prev_date"] if kind == "ZKB" else KEYS
    return df.drop_duplicates(key, keep="last").reset_index(drop=True)


def run_parse(out: Path, dirs: list[Path]) -> None:
    for kind in PARSERS:
        df = parse_dirs(dirs, kind)
        df.to_parquet(out / f"{kind.lower()}.parquet", index=False)
        print(kind, len(df), df["file"].min(), df["file"].max(), flush=True)


def run_fetch_cha(out: Path, project: str) -> None:
    from google.cloud import bigquery
    q = f"""select race_id, horse_number, training_date, intensity_code, training_course_code,
              training_index, last_f_index from `{project}.raw.cha_data`"""
    bigquery.Client(project=project).query(q).to_dataframe().to_parquet(out / "cha.parquet", index=False)


# ---------------------------------------------------------------------------
# 埋め込み（別 venv）
# ---------------------------------------------------------------------------

EMB_MODEL = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"


def run_embed(out: Path) -> None:
    from sentence_transformers import SentenceTransformer
    z = pd.read_parquet(out / "zkb.parquet", columns=list(ZKB_COMMENTS))
    texts = sorted({t for k in ZKB_COMMENTS for t in z[k].dropna().unique() if t})
    print("unique comments", len(texts), flush=True)
    model = SentenceTransformer(EMB_MODEL, device="mps")
    emb = model.encode(texts, batch_size=256, show_progress_bar=True, normalize_embeddings=True)
    np.save(out / "emb.npy", emb.astype(np.float32))
    pd.Series(texts, name="text").to_frame().to_parquet(out / "emb_texts.parquet", index=False)


# ---------------------------------------------------------------------------
# 特徴量（training_data の行順）
# ---------------------------------------------------------------------------

def asof_prev_comment(td: pd.DataFrame, zkb: pd.DataFrame, min_gap_days: int = MIN_GAP_DAYS) -> pd.DataFrame:
    """各行（馬・レース日）について、レース日の min_gap_days 日前までで最新の前走コメントを付ける。"""
    left = td[["horse_id", "race_date"]].copy()
    left["_row"] = np.arange(len(left))
    left["_t"] = pd.to_datetime(left["race_date"]) - pd.Timedelta(days=min_gap_days)
    right = zkb.copy()
    right["_t"] = pd.to_datetime(right["prev_date"])
    m = pd.merge_asof(left.sort_values("_t"), right.sort_values("_t")[["_t", "horse_id", *ZKB_COMMENTS, "prev_date"]],
                      on="_t", by="horse_id", direction="backward", allow_exact_matches=True)
    return m.sort_values("_row").reset_index(drop=True)


def text_features(td: pd.DataFrame, zkb: pd.DataFrame, emb: np.ndarray, texts: list[str],
                  fit_before: datetime.date, dims: int = TEXT_DIMS) -> pd.DataFrame:
    """コメント種ごとに、埋め込みを PCA（fit_before より前の行で fit）で dims 次元に落とす。コメントなしは NaN。"""
    from sklearn.decomposition import PCA
    idx = {t: i for i, t in enumerate(texts)}
    m = asof_prev_comment(td, zkb)
    fit_mask = (pd.to_datetime(td["race_date"]) < pd.Timestamp(fit_before)).values
    out = pd.DataFrame(index=td.index)
    for k in ZKB_COMMENTS:
        pos = m[k].map(lambda t: idx.get(t, -1) if isinstance(t, str) and t else -1).values
        ok = pos >= 0
        pca = PCA(n_components=dims, random_state=0).fit(emb[pos[ok & fit_mask]])
        z = np.full((len(td), dims), np.nan, dtype=np.float32)
        z[ok] = pca.transform(emb[pos[ok]])
        for j in range(dims):
            out[f"zkb_{k}_pc{j + 1}"] = z[:, j]
    return out


def prev_diff(td: pd.DataFrame, values: pd.DataFrame, cols: list[str], prefix: str) -> pd.DataFrame:
    """同じ馬の前走（training_data の中で日付順に1つ前）の値との差と、直近3走平均との差。"""
    d = td[["horse_id", "race_date"]].copy()
    d["_row"] = np.arange(len(d))
    for c in cols:
        d[c] = values[c].values
    d = d.sort_values(["horse_id", "race_date", "_row"])
    out = pd.DataFrame(index=d.index)
    g = d.groupby("horse_id", sort=False)
    for c in cols:
        prev = g[c].shift(1)
        mean3 = g[c].transform(lambda s: s.shift(1).rolling(3, min_periods=1).mean())
        out[f"{prefix}{c}_diff1"] = d[c] - prev
        out[f"{prefix}{c}_diff3"] = d[c] - mean3
    out["_row"] = d["_row"]
    return out.sort_values("_row").drop(columns="_row").reset_index(drop=True)


def join_keys(td: pd.DataFrame, df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    k = td[KEYS].astype({"horse_number": int}).reset_index(drop=True)
    r = df[KEYS + cols].astype({"horse_number": int}).drop_duplicates(KEYS, keep="last")
    j = k.merge(r, on=KEYS, how="left")
    assert len(j) == len(k)
    return j[cols]


def cha_seq_features(td: pd.DataFrame, cha: pd.DataFrame) -> pd.DataFrame:
    c = join_keys(td, cha, ["training_index", "last_f_index", "intensity_code"])
    c["intensity_code"] = pd.to_numeric(c["intensity_code"], errors="coerce")
    c = c.astype(float)
    return prev_diff(td, c, ["training_index", "last_f_index", "intensity_code"], "cha_seq_")


def cya_features(td: pd.DataFrame, cya: pd.DataFrame) -> pd.DataFrame:
    cols = [c for c in cya.columns if c.startswith("cya_")]
    c = join_keys(td, cya, cols)
    s = prev_diff(td, c, ["cya_shiage_index", "cya_oikiri_index"], "seq_")
    return pd.concat([c, s], axis=1)


def tyb_frame(td: pd.DataFrame, tyb: pd.DataFrame) -> pd.DataFrame:
    return join_keys(td, tyb, [c for c in tyb.columns if c.startswith("tyb_")])


def tyb_wx_features(td: pd.DataFrame, tyb: pd.DataFrame) -> pd.DataFrame:
    """当日（発走約17分前）の馬場状態・天候。レース内で1つの値（最頻値）にそろえる。"""
    t = tyb_frame(td, tyb)
    out = pd.DataFrame(index=t.index)
    for c in ["tyb_track_code", "tyb_weather_code"]:
        out[c] = t[c].groupby(td["race_id"].values).transform("median").values
    return out


def odds_move_features(td: pd.DataFrame, tyb: pd.DataFrame) -> pd.DataFrame:
    """発走約17分前の単複オッズと、前日の基準オッズ（base_odds）からの変化・レース内順位の変化。"""
    t = tyb_frame(td, tyb)
    race = td["race_id"].values
    win = t["tyb_win_odds"].where(t["tyb_win_odds"] > 0)
    base = td["base_odds"].reset_index(drop=True).where(td["base_odds"].reset_index(drop=True) > 0)
    out = pd.DataFrame({"tyb_win_odds": win, "tyb_place_odds": t["tyb_place_odds"].where(t["tyb_place_odds"] > 0)})
    out["odds_move_log"] = np.log(win) - np.log(base)
    r_now = win.groupby(race).rank(method="average")
    r_base = base.groupby(race).rank(method="average")
    out["odds_move_rank"] = r_now - r_base
    out["tyb_win_odds_rank"] = r_now
    return out


ARM_BUILDERS = ("text", "cha_seq", "cya", "tyb_wx", "odds_move")


def load_td_keys(td_path: str) -> pd.DataFrame:
    import db_dtypes  # noqa: F401
    td = pd.read_parquet(td_path, columns=KEYS + ["horse_id", "race_date", "base_odds", "finish_position"])
    td["race_date"] = pd.to_datetime(td["race_date"].astype(str)).dt.date
    return td.reset_index(drop=True)


def run_features(td_path: str, out: Path, fit_before: str = "2025-05-31") -> None:
    td = load_td_keys(td_path)
    built = {}
    if (out / "emb.npy").exists():
        zkb = pd.read_parquet(out / "zkb.parquet")
        texts = pd.read_parquet(out / "emb_texts.parquet")["text"].tolist()
        built["text"] = text_features(td, zkb, np.load(out / "emb.npy"), texts,
                                      datetime.date.fromisoformat(fit_before))
    built["cha_seq"] = cha_seq_features(td, pd.read_parquet(out / "cha.parquet"))
    built["cya"] = cya_features(td, pd.read_parquet(out / "cya.parquet"))
    tyb = pd.read_parquet(out / "tyb.parquet")
    built["tyb_wx"] = tyb_wx_features(td, tyb)
    built["odds_move"] = odds_move_features(td, tyb)
    cover = {}
    for arm, f in built.items():
        f = pd.concat([td[KEYS], f.reset_index(drop=True)], axis=1)
        f.to_parquet(out / f"arm_{arm}.parquet", index=False)
        nn = f.iloc[:, 2:].notna().any(axis=1)
        by_year = nn.groupby(pd.to_datetime(td["race_date"]).dt.year).mean().round(3)
        cover[arm] = {"columns": f.shape[1] - 2, "coverage": round(float(nn.mean()), 3),
                      "coverage_by_year": {int(k): float(v) for k, v in by_year.items()}}
        print(arm, cover[arm], flush=True)
    json.dump(cover, open(out / "coverage.json", "w"), indent=1, ensure_ascii=False)


# ---------------------------------------------------------------------------
# 分離（本番モデルの予測に足したときの伸び）
# ---------------------------------------------------------------------------

def race_z(race: np.ndarray, x: np.ndarray) -> np.ndarray:
    s = pd.Series(x)
    g = s.groupby(race)
    return ((s - g.transform("mean")) / g.transform("std").replace(0, np.nan)).fillna(0).values


def design(race: np.ndarray, X: pd.DataFrame) -> np.ndarray:
    """列ごとにレース内で標準化し、欠損は0・欠損フラグを足す（ロジスティック回帰用）。"""
    cols = []
    for c in X.columns:
        x = X[c].astype(float).values
        miss = np.isnan(x)
        if miss.all():
            continue
        cols.append(race_z(race, np.where(miss, np.nanmean(x), x)))
        if miss.any() and not miss.all():
            cols.append(miss.astype(float))
    return np.column_stack(cols) if cols else np.zeros((len(X), 0))


LGBM_SEP_PARAMS = {"objective": "binary", "learning_rate": 0.05, "num_leaves": 15, "min_data_in_leaf": 200,
                   "feature_fraction": 0.8, "bagging_fraction": 0.8, "bagging_freq": 1, "lambda_l2": 10.0,
                   "verbose": -1, "seed": 0}


def _fit_predict(learner: str, X_tr: np.ndarray, y_tr: np.ndarray, X_te: np.ndarray) -> np.ndarray:
    if learner == "logit":
        from sklearn.linear_model import LogisticRegression
        return LogisticRegression(C=1.0, max_iter=2000).fit(X_tr, y_tr).predict_proba(X_te)[:, 1]
    import lightgbm as lgb
    m = lgb.train(LGBM_SEP_PARAMS, lgb.Dataset(X_tr, y_tr), num_boost_round=300)
    return m.predict(X_te)


def crossfit_auc(y: np.ndarray, base: np.ndarray, extra: np.ndarray, fold: np.ndarray,
                 learner: str = "logit") -> dict:
    """2分割（開催日で分けた fold）で交差: base だけ / base + extra の AUC と log loss。

    learner: logit（ロジスティック回帰）か lgbm（小さな LightGBM の二値分類・300本固定。非線形・交互作用も拾う）。
    """
    from sklearn.metrics import log_loss, roc_auc_score
    res = {}
    for name, X in (("base", base[:, None]), ("plus", np.column_stack([base, extra]))):
        p = np.zeros(len(y))
        for f in np.unique(fold):
            tr, te = fold != f, fold == f
            p[te] = _fit_predict(learner, X[tr], y[tr], X[te])
        res[name] = (roc_auc_score(y, p), log_loss(y, p))
    return {"auc_base": res["base"][0], "auc_plus": res["plus"][0], "d_auc": res["plus"][0] - res["base"][0],
            "d_logloss": res["plus"][1] - res["base"][1]}


def run_separation(td_path: str, out: Path, pred_dir: Path, arms: list[str] | None = None) -> pd.DataFrame:
    """検証3期間それぞれで、本番パラメータの LightGBM（6シード平均）の予測に案の列を足して 3着内を当てる。

    分離の指標は 3着内 AUC の伸び（d_auc）と log loss の変化。どちらも開催日で2分割した交差で測る。
    比べのため、単独（市場の前日オッズだけに足す）も出す。
    """
    import db_dtypes  # noqa: F401
    td = load_td_keys(td_path)
    td["horse_number"] = td["horse_number"].astype(int)
    arms = arms or [a for a in ARM_BUILDERS if (out / f"arm_{a}.parquet").exists()]
    feats = {a: pd.read_parquet(out / f"arm_{a}.parquet") for a in arms}
    rows = []
    for ve_dir in sorted(p for p in pred_dir.iterdir() if p.is_dir()):
        pr = pd.read_parquet(ve_dir / "lgbm.parquet")
        pr["horse_number"] = pr["horse_number"].astype(int)
        score = pr.groupby(KEYS, sort=False)["score"].mean().reset_index()
        v = td.reset_index().merge(score, on=KEYS, how="inner")
        v = v[v["finish_position"].fillna(0).astype(int) > 0].reset_index(drop=True)  # 取消・除外を除く
        race = v["race_id"].values
        y = (v["finish_position"].astype(int) <= 3).astype(int).values
        fold = (pd.Series(v["race_date"]).rank(method="dense").astype(int).values % 2)  # 開催日で交互に分ける
        base_model = race_z(race, v["score"].values)
        base_mkt = race_z(race, -np.log(v["base_odds"].clip(lower=1.0).values))
        for a in arms:
            X = feats[a].iloc[v["index"].values, 2:].reset_index(drop=True)
            E = design(race, X)
            # lgbm にはレース内で標準化した値に加えて元の値も渡す（レース単位の列は元の値でしか交互作用を持てない）
            E_raw = np.column_stack([E, X.astype(float).values])
            cov = float(X.notna().any(axis=1).mean())
            for learner, extra in (("logit", E), ("lgbm", E_raw)):
                for base_name, b in (("model", base_model), ("market", base_mkt)):
                    r = crossfit_auc(y, b, extra, fold, learner)
                    rows.append({"period": ve_dir.name, "arm": a, "learner": learner, "base": base_name,
                                 "coverage": round(cov, 3), **{k: round(float(x), 5) for k, x in r.items()}})
                    print(rows[-1], flush=True)
    res = pd.DataFrame(rows)
    res.to_csv(out / "separation.csv", index=False)
    return res


# ---------------------------------------------------------------------------
# 図（別 venv: umap）
# ---------------------------------------------------------------------------

def run_plot(out: Path, fig_dir: Path, min_count: int = 30) -> None:
    """コメント種ごとに、件数 min_count 以上の文の埋め込みを PCA / UMAP で2次元にし、次走の3着内率で色を付ける。"""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import umap
    from sklearn.decomposition import PCA
    try:
        import japanize_matplotlib  # noqa: F401
    except ImportError:
        pass
    fig_dir.mkdir(parents=True, exist_ok=True)
    emb = np.load(out / "emb.npy")
    texts = pd.read_parquet(out / "emb_texts.parquet")["text"].tolist()
    idx = {t: i for i, t in enumerate(texts)}
    rows = pd.read_parquet(out / "text_rows.parquet")  # features で書く（行ごとのコメントと3着内）
    summary = []
    fig, axes = plt.subplots(2, len(ZKB_COMMENTS), figsize=(5 * len(ZKB_COMMENTS), 9))
    for j, k in enumerate(ZKB_COMMENTS):
        g = rows[rows[k].fillna("") != ""].groupby(k)["top3"].agg(["mean", "size"])
        g = g[g["size"] >= min_count]
        E = emb[[idx[t] for t in g.index]]
        overall = rows.loc[rows[k].fillna("") != "", "top3"].mean()
        summary.append({"comment": k, "texts": len(g), "rows": int(g["size"].sum()),
                        "rate_sd_between_texts": round(float(np.sqrt(np.average((g["mean"] - overall) ** 2, weights=g["size"]))), 4),
                        "rate_min": round(float(g["mean"].min()), 3), "rate_max": round(float(g["mean"].max()), 3)})
        for i, (name, xy) in enumerate((("PCA", PCA(2, random_state=0).fit_transform(E)),
                                        ("UMAP", umap.UMAP(n_neighbors=15, min_dist=0.1, random_state=0).fit_transform(E)))):
            ax = axes[i, j]
            sc = ax.scatter(xy[:, 0], xy[:, 1], c=g["mean"], s=np.clip(np.sqrt(g["size"]), 3, 60),
                            cmap="coolwarm", vmin=overall - 0.15, vmax=overall + 0.15, alpha=0.8)
            ax.set_title(f"{k}・{name}（{len(g)}文・件数{min_count}以上）")
            ax.set_xticks([]); ax.set_yticks([])
        fig.colorbar(sc, ax=axes[:, j], shrink=0.6, label="次走の3着内率")
    fig.savefig(fig_dir / "zkb_embedding.png", dpi=110, bbox_inches="tight")
    pd.DataFrame(summary).to_csv(out / "text_rate_spread.csv", index=False)
    print(pd.DataFrame(summary).to_string())


def write_text_rows(td_path: str, out: Path) -> None:
    """図用: 行ごとの前走コメントと3着内（取消除く・2019-09〜2025-05 の学習期間）。"""
    td = load_td_keys(td_path)
    m = asof_prev_comment(td, pd.read_parquet(out / "zkb.parquet"))
    fp = td["finish_position"].fillna(0).astype(int)
    keep = (fp > 0) & (pd.to_datetime(td["race_date"]) >= "2019-09-01") & (pd.to_datetime(td["race_date"]) < "2025-05-31")
    r = m.loc[keep.values, list(ZKB_COMMENTS)].copy()
    r["top3"] = (fp[keep] <= 3).astype(int).values
    r.to_parquet(out / "text_rows.parquet", index=False)


# ---------------------------------------------------------------------------
# A/B
# ---------------------------------------------------------------------------

def run_ab(td_path: str, out: Path, arms: list[str]) -> None:
    """base = training_data のまま、案 = base + arm_<案>.parquet の列。本番パラメータ固定・シードごとに学習・評価する。

    結果は ab_te_<予測日>.csv（te_audit.summarize_ab で対 base の差を集計できる形）。
    """
    import db_dtypes  # noqa: F401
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
        new_cols: set[str] = set()
        if arm != "base":
            for a in arm.split("+"):
                rep = pd.read_parquet(out / f"arm_{a}.parquet")
                new_cols |= set(rep.columns[2:])
                if not (rep["race_id"].values == df["race_id"].values).all():
                    raise SystemExit(f"{a}: 行順が training_data と一致しない")
                for c in rep.columns[2:]:
                    df[c] = rep[c].values.astype(np.float32)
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
            gain = pd.Series(r.model.feature_importance("gain"), index=r.model.feature_name())
            new = [c for c in X_tr.columns if c in new_cols]
            row = {"arm": arm, "seed": seed, "best_iter": r.model.best_iteration, "n_features": X_tr.shape[1],
                   "gain_share_new": round(float(gain[new].sum() / gain.sum()), 5) if new else 0.0,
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
    print(res.groupby("arm", sort=False)[["ndcg@5", "recall@5", "auc", "best_iter", "gain_share_new"]].mean().round(5))


def main() -> None:
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "parse":
        out = Path(sys.argv[2]); out.mkdir(parents=True, exist_ok=True)
        run_parse(out, [Path(p) for p in sys.argv[3:]])
    elif cmd == "fetch_cha":
        out = Path(sys.argv[2]); out.mkdir(parents=True, exist_ok=True)
        run_fetch_cha(out, sys.argv[3] if len(sys.argv) > 3 else os.environ["GCP_PROJECT_ID"])
    elif cmd == "embed":
        run_embed(Path(sys.argv[2]))
    elif cmd == "features":
        run_features(sys.argv[2], Path(sys.argv[3]))
        write_text_rows(sys.argv[2], Path(sys.argv[3]))
    elif cmd == "separation":
        run_separation(sys.argv[2], Path(sys.argv[3]), Path(sys.argv[4]), sys.argv[5:] or None)
    elif cmd == "plot":
        run_plot(Path(sys.argv[2]), Path(sys.argv[3]))
    elif cmd == "ab":
        from te_audit import summarize_ab
        run_ab(sys.argv[2], Path(sys.argv[3]), sys.argv[4:])
        summarize_ab(Path(sys.argv[3]))
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
