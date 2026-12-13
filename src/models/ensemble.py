"""
再学習版 LGBMRankerMulti の複勝率アンサンブル（Issue #549）

同じ LGBMRankerMulti を月次で再学習した版どうしの、校正後 win_place_prob を平均する。
1本ごとに数pt のぶれがあり、期待値フィルタはぶれで高く出た馬を拾いやすい。平均でぶれを打ち消す。
（#493 で不採用にした別アルゴリズムとの混合とは別物）

推論（predict.py）・バックテスト（run_backtest.py）・戦略最適化（optimize_strategy.py）・
月次再学習（monthly_retrain.py）は、すべてこのモジュールの predict_ensemble を通して確率を作る。
そのため、どのパスでも同じモデル構成なら同じ確率になる（Issue #417 の原則）。

対象モデルの決め方（config/model_config.yaml の ensemble 節）:
  - enabled: false のときは GCS の最新1本だけ（従来どおり）
  - min_version 以降（既定 20260927）の版から、exclude を除き、新しい順に max_models 本
  - models に版（YYYYMMDD）を並べると、それだけを使う（一覧の上書き）
  - 重みは等重み。各モデルの確率はレース内合計 min(3, 頭数)・1頭 ≤1 なので、平均しても保たれる

特徴量の扱い:
  各モデルには config の exclude_columns を外した同じ行列を渡し、モデルの feature_names に足りない列は
  NaN で補う（LGBMRanker._prepare_prediction_data）。20260927 が学習に使った #496 の6列
  （finish_time_normalized など）は、単日の推論パスでは全馬同じ値になり、training_data でも日によって
  作られ方がそろっていない。実際の値を渡すとバックテストと本番の入力がずれるため、全パスで NaN にそろえる
  （docs/ensemble_issue549/README.md）。
"""

import logging
import re
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd

from src.models.calibration import apply_model_calibration

logger = logging.getLogger(__name__)

DEFAULT_MIN_VERSION = "20260927"
DEFAULT_MAX_MODELS = 3
MODEL_PREFIX = "lgbm_ranker_multi/"

_VERSION_RE = re.compile(r"(\d{8})")


@dataclass
class EnsembleSettings:
    """アンサンブル対象の決め方（config の ensemble 節）"""

    enabled: bool = False
    min_version: str = DEFAULT_MIN_VERSION
    max_models: int = DEFAULT_MAX_MODELS
    models: list[str] | None = None
    exclude: list[str] = field(default_factory=list)


def load_ensemble_settings(config: dict) -> EnsembleSettings:
    """設定辞書の ensemble 節を読む。節がなければ無効（最新1本）として扱う。"""
    section = config.get("ensemble") or {}
    models = section.get("models")
    return EnsembleSettings(
        enabled=bool(section.get("enabled", False)),
        min_version=str(section.get("min_version", DEFAULT_MIN_VERSION)),
        max_models=int(section.get("max_models", DEFAULT_MAX_MODELS)),
        models=[str(m) for m in models] if models else None,
        exclude=[str(m) for m in section.get("exclude") or []],
    )


def model_version(path: str) -> str:
    """モデルのパスから版（YYYYMMDD）を取り出す。ファイル名 → 親フォルダの順に探し、なければファイル名の stem。"""
    p = Path(path)
    for part in (p.name, p.parent.name):
        m = _VERSION_RE.search(part)
        if m:
            return m.group(1)
    return p.stem


def select_ensemble_paths(paths: list[str], settings: EnsembleSettings) -> list[str]:
    """候補のモデルパスから、アンサンブルに使うものを古い順に返す。

    enabled=False のときは最新1本。models 指定時はその版だけ（GCS にない版はエラー）。
    """
    by_version: dict[str, str] = {}
    for path in paths:
        by_version[model_version(path)] = path
    if not by_version:
        raise FileNotFoundError("アンサンブルの候補モデルがありません")

    if not settings.enabled:
        return [by_version[max(by_version)]]

    if settings.models:
        missing = [v for v in settings.models if v not in by_version]
        if missing:
            raise FileNotFoundError(f"設定 ensemble.models の版が見つかりません: {missing}")
        return [by_version[v] for v in sorted(settings.models)]

    eligible = sorted(
        v for v in by_version
        if v >= settings.min_version and v not in settings.exclude
    )
    if not eligible:
        raise FileNotFoundError(
            f"min_version={settings.min_version} 以降で使えるモデルがありません"
            f"（候補 {sorted(by_version)}、除外 {settings.exclude}）"
        )
    return [by_version[v] for v in eligible[-settings.max_models:]]


def list_model_uris(project_id: str, bucket_suffix: str = "keiba-models", prefix: str = MODEL_PREFIX) -> list[str]:
    """GCS の {prefix}{YYYYMMDD}/*.txt を gs:// URI で列挙する。"""
    from google.cloud import storage

    bucket_name = f"{project_id}-{bucket_suffix}"
    client = storage.Client(project=project_id)
    blobs = client.bucket(bucket_name).list_blobs(prefix=prefix)
    return [f"gs://{bucket_name}/{b.name}" for b in blobs if b.name.endswith(".txt")]


def resolve_production_model_paths(
    project_id: str,
    config: dict,
    bucket_suffix: str = "keiba-models",
    extra_paths: list[str] | None = None,
) -> list[str]:
    """本番で使うモデルの一覧（古い順）を GCS から決める。

    extra_paths は GCS にまだ置いていない候補（月次再学習で学習した直後のローカルモデル）。
    同じ版が GCS にもあれば extra_paths の方を使う。
    """
    candidates = {model_version(p): p for p in list_model_uris(project_id, bucket_suffix)}
    for path in extra_paths or []:
        candidates[model_version(path)] = path
    selected = select_ensemble_paths(list(candidates.values()), load_ensemble_settings(config))
    logger.info(f"本番のモデル構成: {[model_version(p) for p in selected]}")
    return selected


def cli_model_paths(
    model_paths: list[str] | None,
    use_ensemble: bool,
    project_id: str,
    config: dict,
) -> list[str]:
    """CLI の --model-path（複数可）と --ensemble からモデルの一覧を決める。

    --ensemble は本番と同じ決め方（config の ensemble 節・GCS）。enabled: false でも
    アンサンブルとして解決する（有効化の前に再最適化・検証するため）。--model-path を併せて
    渡すと、GCS にまだない候補（学習直後のローカルモデル）として加える。
    """
    if use_ensemble:
        forced = dict(config)
        forced["ensemble"] = {**(config.get("ensemble") or {}), "enabled": True}
        return resolve_production_model_paths(
            project_id, forced,
            bucket_suffix=(config.get("gcs") or {}).get("bucket_suffix", "keiba-models"),
            extra_paths=model_paths,
        )
    if not model_paths:
        raise ValueError("--model-path か --ensemble を指定してください")
    return list(model_paths)


def ensemble_label(model_paths: list[str]) -> str:
    """daily_predictions.model_version に入れる版の一覧（例 20260927+20261207）"""
    return "+".join(sorted(model_version(p) for p in model_paths))


def load_rankers(model_paths: list[str], project_id: str, tmp_dir: str) -> list[tuple[str, object]]:
    """モデル（gs:// は meta.json ごと）を読み込み、(版, ranker) の一覧を返す。"""
    from src.models.lgbm_ranker_multi import LGBMRankerMulti
    from src.models.predict import _download_model_from_gcs

    rankers = []
    for path in model_paths:
        local = _download_model_from_gcs(project_id, path, tmp_dir) if path.startswith("gs://") else path
        ranker = LGBMRankerMulti()
        ranker.load(local)
        rankers.append((model_version(path), ranker))
    return rankers


def predict_ensemble(
    df: pd.DataFrame,
    rankers: list[tuple[str, object]],
    config: dict,
    n_places: int = 3,
) -> pd.DataFrame:
    """各モデルの校正後 win_place_prob を等重みで平均する。

    Args:
        df: race_id を含む特徴量 DataFrame
        rankers: load_rankers の戻り値（(版, ranker) の一覧）
        config: 設定辞書（data.exclude_columns / categorical_columns を使う）
        n_places: 複勝対象着順数

    Returns:
        df と同じ index の DataFrame。列は pred_score・win_place_prob・model_version と、
        2本以上のときはモデルごとの score_{版}・prob_{版}。
        1本のときは pred_score がそのモデルの raw score で、今までの単体推論と同じ値になる。
        2本以上のときは pred_score = win_place_prob（平均確率）で、順位はこれで決める。
    """
    from src.models.train import build_feature_matrix

    if not rankers:
        raise ValueError("rankers が空です")

    data_config = config["data"]
    X = build_feature_matrix(
        df,
        exclude_columns=data_config["exclude_columns"],
        categorical_columns=data_config.get("categorical_columns", []),
    )

    out = pd.DataFrame(index=df.index)
    out["race_id"] = df["race_id"].values
    probs = []
    for version, ranker in rankers:
        work = out[["race_id"]].copy()
        work["pred_score"] = ranker.predict(X)
        work = apply_model_calibration(work, ranker, n_places=n_places)
        if len(rankers) == 1:
            out["pred_score"] = work["pred_score"]
            out["win_place_prob"] = work["win_place_prob"]
        else:
            out[f"score_{version}"] = work["pred_score"]
            out[f"prob_{version}"] = work["win_place_prob"]
        probs.append(work["win_place_prob"].to_numpy(dtype=float))

    if len(rankers) > 1:
        mean_prob = np.mean(np.vstack(probs), axis=0)
        out["win_place_prob"] = mean_prob
        out["pred_score"] = mean_prob

    out["model_version"] = "+".join(sorted(v for v, _ in rankers))
    return out.drop(columns=["race_id"])
