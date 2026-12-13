"""
ローカル月次モデル再学習・本番反映オーケストレータ

毎月第1月曜 AM1:00 に launchd（scripts/monthly_retrain_local.sh 経由）から起動され、
以下を無人で実行する。各ステップ失敗・品質ゲート不合格で即停止し、結果を通知する。

  1. 特徴量再生成      : scripts/generate_features.py --truncate（全期間）
  2. 学習             : src.models.train.train_pipeline(tune=True, test_days=...)
     ├─ train/valid/testの3分割。train+validでハイパラ調整・Early Stopping
     ├─ train+validを結合し、決まったラウンド数固定でリフィット（testには一切触れない）
     ├─ リフィットモデルをtest（真に未見データ）で評価 → 品質ゲート①: 市場比NDCG@5/AUC
  3. 戦略再最適化      : scripts/optimize_strategy.py（testの前半・校正済み確率）
  4. ホールドアウト検証: run_full_strategy_backtest_pipeline（testの後半・真に未見）
     ├─ 品質ゲート②   : 回収率が閾値以上か（未満ならデプロイせず停止）
  5. デプロイ         : build_and_push.sh → deploy_cloud_run.sh

データ分割設計（Issue #430）:
  train/valid の2分割だけだと、validはEarly Stopping・Optunaハイパーパラメータ
  選定に使われるため「モデル選択済み」のデータになる。このvalidと同じ・重なる期間で
  戦略パラメータを最適化・検証すると、モデル選択で既に「見た」データの上でさらに
  戦略を最適化するリークが生じる（実際に発生していた不具合）。

  対応として train/valid/test の3分割にする:
    1. train/valid/testに分割する（testはtrain_pipeline()にtest_daysを渡すことで
       validの終端を実行日からその日数分手前に切り上げて確保する）
    2. train+validでハイパーパラメータ調整・Early Stopping（従来通り）
    3. train+validを結合し、Early Stoppingで決まったラウンド数固定でリフィット
       （testには一切触れない）
    4. リフィットしたモデルをtest（真に未見データ）で評価する（＝品質ゲート①）
    5. このモデルを使って戦略パラメータを最適化する。最適化データはtestを使い、
       test内でさらに前半（最適化用）/後半（ホールドアウト用）に分割する
  testはモデルの学習・選定のどちらにも一切使われていないため、モデルの汎化性能評価
  （ゲート①）と戦略パラメータ最適化・ホールドアウト検証（ゲート②）の両方に
  安全に使い回せる。optimize_strategy.py 自身のdocstringが定める「学習・検証期間に
  含まれない日付を指定すること」というOOS原則にも、この設計で整合する。

アンサンブル（Issue #549）:
  config/model_config.yaml の ensemble.enabled が true のときは、本番で使う構成
  （GCS の 20260927 以降のモデル＋今回のモデルから直近 max_models 本）の平均確率で判定する。
  ステップ2の後に test 期間で ①新モデル単体 ②既存の構成 ③新モデルを加えた構成 を評価してログに残し、
  ゲート①は③で、ステップ3・4（戦略最適化・ホールドアウト）も③の確率で行う。
  古いモデルは新モデルの test 期間を学習に使っていないので、この比較は公平になる。
  無効（既定）のときは今までどおり新モデル単体で判定する。

背景: 旧 weekly-model-retrain（Cloud Run Job）は毎週 OOM でサイレント失敗していたため廃止し、
本フローに移行した。校正器はモデル meta.json に保存され本番予測で適用される（PR #421 と整合）。

使い方:
    .venv/bin/python scripts/monthly_retrain.py                # フル実行（デプロイまで）
    .venv/bin/python scripts/monthly_retrain.py --dry-run      # 実行順とコマンドを表示のみ
    .venv/bin/python scripts/monthly_retrain.py --skip-deploy  # ゲート②まで検証しデプロイしない
"""

import argparse
import datetime
import logging
import os
import subprocess
import sys
import time
from pathlib import Path

import yaml
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from scripts.run_backtest import (  # noqa: E402
    _load_strategy_config,
    fetch_historical_features,
    fetch_historical_results,
    generate_predictions,
    run_full_strategy_backtest_pipeline,
)
from src.models.ensemble import (  # noqa: E402
    ensemble_label,
    load_ensemble_settings,
    resolve_production_model_paths,
)
from src.models.predict import resolve_model_path  # noqa: E402
from src.models.train import (  # noqa: E402
    compute_market_metrics,
    compute_validation_boundaries,
    evaluate_predictions,
    load_config,
    train_pipeline,
    upload_model_to_gcs,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger("monthly_retrain")

# --- 品質ゲート①既定値（Issue #481） ---
# NDCG@5 は評価期間の難易度で±0.008ほど動くため、絶対値ではなく同じtest期間の
# 市場ベースライン（基準オッズ順）との差で判定する。過去モデルの再評価では
# 正常モデル +0.006〜+0.010（SE≈0.003）、リーク期の不良モデル −0.015〜+0.001。
# 「市場の並びより悪いモデルは出さない」として下限0.0とする。
# AUC は正常 0.80〜0.82 / 不良 0.70〜0.74 で分かれるため絶対値のまま。
DEFAULT_AUC_MIN = 0.78
DEFAULT_NDCG5_VS_MARKET_MIN = 0.0
DEFAULT_RECOVERY_MIN = 95.0  # ホールドアウト OOS 回収率 (%)
DEFAULT_HOLDOUT_MIN_BETS = 150  # ホールドアウト賭け数の参考下限（60日分の目安。未達は警告のみ）
# これを下回る賭け数では回収率が実質ノイズ（数件のまぐれ的中で95%ラインを超えうる）となるため、
# 回収率の値によらずデプロイを止める絶対下限（Issue #430レビュー対応）
DEFAULT_HOLDOUT_MIN_BETS_HARD = 30
# 戦略最適化の min_prob_threshold 探索下限。下限なしだと低確率・高配当馬を狙う解が選ばれ、
# 最適化期間では高回収率でもホールドアウトで崩壊する（2026-09-08: 155.7%/DD33.9%、
# 2026-09-28: 最適化274%→ホールドアウト42.2%/DD133.9%）。0.1 版はいずれもホールドアウトで安定。
DEFAULT_MIN_PROB_THRESHOLD_FLOOR = 0.1

# --- 期間の既定値 ---
FEATURE_START = "2016-01-01"
# train/validのどちらにも使わず確保するtest期間（日数）。旧設計（Issue #422時点）の
# ホールドアウト期間（60日）と同等の統計的サンプル数を確保するため、
# test期間=前半90日(戦略最適化)+後半60日(ホールドアウト)=150日とする。
TEST_DAYS = 150
STRATEGY_OPTIMIZE_DAYS = 90  # test期間のうち前半を戦略最適化に使う日数（残りはホールドアウト）
assert STRATEGY_OPTIMIZE_DAYS < TEST_DAYS, (
    "STRATEGY_OPTIMIZE_DAYS は TEST_DAYS 未満である必要があります"
    "（ホールドアウト用に少なくとも1日は残す）"
)


def notify(subject: str, body: str) -> None:
    """結果を通知する。LINE 設定があれば push、無ければログのみ（best-effort）。"""
    message = f"[月次再学習] {subject}\n{body}"
    logger.info(message.replace("\n", " | "))

    token = os.environ.get("LINE_CHANNEL_ACCESS_TOKEN")
    to = os.environ.get("LINE_NOTIFY_TO")
    if not token or not to:
        return
    try:
        from src.utils.line_notify import push_messages, text_message

        push_messages(token, to, [text_message(message[:4900])])
    except Exception as exc:  # 通知失敗で本処理を止めない
        logger.warning(f"LINE通知に失敗しました: {exc}")


def fail(subject: str, body: str) -> None:
    """通知して異常終了する。"""
    notify(f"❌ {subject}", body)
    sys.exit(1)


def run_cmd(cmd: list[str], dry_run: bool) -> None:
    """サブプロセスを実行する。dry_run 時はコマンド表示のみ。失敗で fail。"""
    printable = " ".join(cmd)
    if dry_run:
        logger.info(f"[dry-run] {printable}")
        return
    logger.info(f"$ {printable}")
    result = subprocess.run(cmd, cwd=str(PROJECT_ROOT))
    if result.returncode != 0:
        fail("コマンド失敗", f"exit={result.returncode}\n{printable}")


DOCKER_WAIT_SEC = 180  # Docker Desktop を起動してから使えるようになるまで待つ上限


def _docker_ready() -> bool:
    try:
        return subprocess.run(["docker", "info"], capture_output=True, timeout=30).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def ensure_docker(dry_run: bool, wait_sec: int = DOCKER_WAIT_SEC, interval: int = 5) -> None:
    """デプロイ（build_and_push.sh）の前に Docker が使えることを確かめる。

    使えなければ Docker Desktop を起動し、wait_sec まで待つ。それでも使えなければ fail で止める。
    2026-12-07 の月次実行は、両ゲート合格後に Docker が起動していなかったためビルドで失敗した。
    """
    if dry_run:
        logger.info("[dry-run] Docker の起動を確認（使えなければ open -a Docker）")
        return
    if _docker_ready():
        return
    logger.info("Docker が使えないため Docker Desktop を起動します")
    subprocess.run(["open", "-a", "Docker"], check=False)
    deadline = time.monotonic() + wait_sec
    while time.monotonic() < deadline:
        time.sleep(interval)
        if _docker_ready():
            logger.info("Docker が使えるようになりました")
            return
    fail("Docker が起動しない → デプロイ中止",
         f"{wait_sec}秒待っても docker info が成功しませんでした。モデルは GCS に配置済みなので、"
         f"Docker を起動して build_and_push.sh と deploy_cloud_run.sh を手動で実行してください。")


def evaluate_gate1(metrics: dict, market_metrics: dict | None, args: argparse.Namespace) -> tuple[bool, str]:
    """品質ゲート①: 市場比NDCG@5とAUCで判定し、(合否, ログ用サマリ) を返す（Issue #481）

    市場ベースラインが計算できなかった場合は判定できないため不合格にする。
    """
    if not market_metrics:
        return False, "市場ベースライン（base_odds順）の指標がないため判定不能"
    ndcg5_diff = metrics["ndcg@5"] - market_metrics["ndcg@5"]
    passed = metrics["auc"] >= args.auc_min and ndcg5_diff >= args.ndcg5_vs_market_min
    summary = (
        f"NDCG@5={metrics['ndcg@5']:.4f}(市場{market_metrics['ndcg@5']:.4f}, "
        f"差{ndcg5_diff:+.4f}≥{args.ndcg5_vs_market_min:+}) "
        f"AUC={metrics['auc']:.4f}(≥{args.auc_min}) "
        f"[参考] Recall@5={metrics['recall@5']:.4f}(市場{market_metrics['recall@5']:.4f}) "
        f"NDCG@3={metrics['ndcg@3']:.4f} Recall@3={metrics['recall@3']:.4f}"
    )
    return passed, summary


def evaluate_model_sets(
    project_id: str,
    model_sets: dict[str, list[str]],
    start_date: datetime.date,
    end_date: datetime.date,
    config: dict,
) -> tuple[dict[str, dict], dict | None]:
    """期間内の各モデル構成を、校正後の平均確率（本番の win_place_prob）で評価する（Issue #549）

    Returns:
        ({構成名: evaluate_predictions の指標}, 市場ベースライン（基準オッズ順）の指標)
    """
    features_df = fetch_historical_features(
        project_id=project_id, dataset="features", table="training_data",
        start_date=start_date, end_date=end_date,
    )
    results_df = fetch_historical_results(project_id, start_date, end_date)
    local = {p: resolve_model_path(p, project_id) for paths in model_sets.values() for p in paths}

    results: dict[str, dict] = {}
    market = None
    for name, paths in model_sets.items():
        pred = generate_predictions(features_df, results_df, [local[p] for p in paths], config)
        pred = pred.merge(
            features_df[["race_id", "horse_number", "base_odds"]], on=["race_id", "horse_number"], how="left",
        )
        groups = pred.groupby("race_id", sort=False).size().tolist()
        results[name] = evaluate_predictions(
            y_true_positions=pred["finish_position"].fillna(0).values.astype(int),
            y_pred=pred["win_place_prob"].to_numpy(dtype=float),
            groups=groups,
        )
        if market is None:
            market = compute_market_metrics(pred, groups)
    return results, market


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")

    parser = argparse.ArgumentParser(description="ローカル月次モデル再学習・本番反映")
    parser.add_argument("--project-id", default=os.environ.get("GCP_PROJECT_ID"))
    parser.add_argument("--python", default=sys.executable, help="使用するPython実行ファイル")
    parser.add_argument("--dry-run", action="store_true", help="実行順とコマンドを表示のみ")
    parser.add_argument("--skip-deploy", action="store_true", help="ゲート②まで検証しデプロイしない")
    parser.add_argument("--n-trials", type=int, default=500, help="戦略最適化のOptuna試行回数")
    parser.add_argument(
        "--reoptimize-strategy",
        action="store_true",
        help="ステップ3で戦略の数値を Optuna で選び直す（既定は選び直さず、今の strategy_config.yaml のまま"
             "ホールドアウトで確かめる）。90日の短い期間で毎回選び直すと、約2年の前進型の検証で固定より"
             "約20〜25pt悪かったため（Issue #532・#533）",
    )
    parser.add_argument("--auc-min", type=float, default=DEFAULT_AUC_MIN)
    parser.add_argument(
        "--ndcg5-vs-market-min",
        type=float,
        default=DEFAULT_NDCG5_VS_MARKET_MIN,
        help="ゲート①: NDCG@5(モデル) − NDCG@5(基準オッズ順) の下限",
    )
    parser.add_argument("--recovery-min", type=float, default=DEFAULT_RECOVERY_MIN)
    parser.add_argument(
        "--min-prob-threshold-floor",
        type=float,
        default=DEFAULT_MIN_PROB_THRESHOLD_FLOOR,
        help="戦略最適化の min_prob_threshold 探索下限（0.0 で制約なし）",
    )
    args = parser.parse_args()

    if not args.project_id:
        parser.error("--project-id または GCP_PROJECT_ID 環境変数が必要です")

    today = datetime.date.today()
    date_str = today.strftime("%Y%m%d")
    py = args.python

    logger.info("=" * 60)
    logger.info("ローカル月次モデル再学習を開始します")
    logger.info(f"  プロジェクト: {args.project_id}")
    logger.info(
        f"  ゲート①: AUC>={args.auc_min} NDCG@5(モデル−市場)>={args.ndcg5_vs_market_min:+}（test期間で評価）"
    )
    logger.info(f"  ゲート②: 回収率>={args.recovery_min}%（test期間後半のホールドアウト）")
    logger.info(f"  dry_run={args.dry_run} skip_deploy={args.skip_deploy}")
    logger.info("=" * 60)
    notify("開始", f"{today} 再学習を開始（dry_run={args.dry_run}, skip_deploy={args.skip_deploy}）")

    # --- ステップ1: 特徴量再生成（全期間・TRUNCATE） ---
    logger.info("[1/5] 特徴量再生成 features.training_data")
    run_cmd(
        [
            py, "scripts/generate_features.py",
            "--project-id", args.project_id,
            "--start-date", FEATURE_START,
            "--end-date", today.isoformat(),
            "--truncate",
        ],
        args.dry_run,
    )

    # --- ステップ2: 学習（train/valid/test3分割・リフィット・Optunaチューニング・GCSアップロード） ---
    logger.info("[2/5] モデル学習 train_pipeline(tune=True)")
    config = load_config()
    ensemble_enabled = load_ensemble_settings(config).enabled
    logger.info(f"アンサンブル（Issue #549）: {'有効' if ensemble_enabled else '無効（新モデル単体で判定）'}")
    if args.dry_run:
        logger.info(
            f"[dry-run] train_pipeline(project_id={args.project_id}, tune=True, "
            f"test_days={TEST_DAYS}, calibration_days={STRATEGY_OPTIMIZE_DAYS})"
        )
        gcs_uri = f"gs://{args.project_id}-keiba-models/lgbm_ranker_multi/{date_str}/lgbm_ranker_multi_{date_str}.txt"
        model_path = f"models/lgbm_ranker_multi_{date_str}.txt"
        production_paths = [model_path]
        metrics = {"ndcg@5": 0.0, "recall@5": 0.0, "ndcg@3": 0.0, "recall@3": 0.0, "auc": 0.0}
        # dry-runではモデルを学習しないため、train_pipeline内部と全く同じ関数
        # （compute_validation_boundaries）で検証期間・test期間を再現する
        # （日付計算ロジックの二重実装によるドリフトを防ぐ・Issue #430）。
        # 実行時（train_pipeline()の戻り値）にはtrain_from/train_rows/test_rows等も
        # 含まれるが、ここではステップ3以降が参照する日付4項目のみを意図的に用意する
        # （dry-run専用の簡略版。他のキーへのアクセスを追加する場合は実行時分岐も要確認）。
        validation_months = config["model"]["training"]["validation_months"]
        boundaries = compute_validation_boundaries(today, validation_months, TEST_DAYS)
        training_period = {
            "valid_from": boundaries["valid_start"].isoformat(),
            "valid_to": boundaries["valid_end"].isoformat(),
            "test_from": boundaries["test_start"].isoformat(),
            "test_to": boundaries["test_end"].isoformat(),
        }
    else:
        result = train_pipeline(
            project_id=args.project_id,
            execution_date=today,
            config=config,
            tune=True,
            test_days=TEST_DAYS,
            # test期間の末尾（ホールドアウト）が真に未見のままになるよう、
            # キャリブレーションもtest期間の先頭90日（戦略最適化と同じ範囲）だけでフィットする。
            # ここをSTRATEGY_OPTIMIZE_DAYSからずらすと、ステップ4のホールドアウトの実績が
            # キャリブレーションに混入する「一段深いモデル選択リーク」が再発する（Issue #430追加修正）。
            calibration_days=STRATEGY_OPTIMIZE_DAYS,
            # GCS には品質ゲート①②の合格後（ステップ5の直前）にだけ置く。本番の予測は GCS の最新モデルを
            # 自動で使うため、学習の時点で置くと、ゲートに落ちても次の開催日から新モデルで予測してしまう
            skip_gcs_upload=True,
        )
        model_path = result["model_path"]
        production_paths = [model_path]
        gcs_uri = f"gs://{args.project_id}-keiba-models/lgbm_ranker_multi/{date_str}/lgbm_ranker_multi_{date_str}.txt"
        metrics = result["metrics"]
        training_period = result["training_period"]
        logger.info(f"学習完了: metrics(test評価)={metrics} model_path={model_path}（GCS 未アップロード）")
        logger.info(f"検証期間: {training_period['valid_from']} 〜 {training_period['valid_to']}")
        logger.info(
            f"test期間（真に未見データ）: {training_period['test_from']} 〜 "
            f"{training_period['test_to']}"
        )
        # 過学習チェック（可視化のみ・非ブロッキング）: train(リフィット学習データ) vs test の指標差。
        # プラスが大きいほどtrainの方が良く過学習寄り（meta.jsonにも保存済み・Issue #430追加）
        logger.info(
            f"過学習チェック: train_metrics={result['train_metrics']} "
            f"overfit_gap(train-test)={result['overfit_gap']}"
        )

        # --- 本番で使う構成（アンサンブル・Issue #549） ---
        gate_metrics, gate_market = metrics, result.get("market_metrics")
        if ensemble_enabled:
            bucket_suffix = config["gcs"]["bucket_suffix"]
            production_paths = resolve_production_model_paths(
                args.project_id, config, bucket_suffix=bucket_suffix, extra_paths=[model_path],
            )
            model_sets = {"新モデル単体": [model_path], "新を加えた構成": production_paths}
            try:  # 今の本番の構成（GCS に対象の版がまだなければ比較しない）
                model_sets["既存の構成"] = resolve_production_model_paths(
                    args.project_id, config, bucket_suffix=bucket_suffix,
                )
            except FileNotFoundError as exc:
                logger.warning(f"既存の構成を評価できません: {exc}")
            set_metrics, gate_market = evaluate_model_sets(
                args.project_id, model_sets,
                datetime.date.fromisoformat(training_period["test_from"]),
                min(datetime.date.fromisoformat(training_period["test_to"]), today),
                config,
            )
            for name, m in set_metrics.items():
                logger.info(
                    f"test期間の評価（校正後確率）{name} {ensemble_label(model_sets[name])}: "
                    f"NDCG@5={m['ndcg@5']:.4f} AUC={m['auc']:.4f} Recall@5={m['recall@5']:.4f}"
                )
            gate_metrics = set_metrics["新を加えた構成"]
            logger.info(f"ゲート①・②は本番の構成 {ensemble_label(production_paths)} で判定する")

        # --- 品質ゲート①（test期間で評価した、本番で使う構成の指標） ---
        gate1, summary = evaluate_gate1(gate_metrics, gate_market, args)
        if not gate1:
            fail(
                "品質ゲート①不合格（モデル劣化）→ デプロイ中止",
                f"{summary}\nモデルはローカル（{model_path}）にだけ保存し、GCS には置かない（本番は今のモデルのまま）。",
            )
        logger.info(f"品質ゲート①合格: {summary}")

        if not Path(model_path).exists():
            fail("学習済みモデル未検出", f"train_pipeline の model_path={model_path} がありません")

    # --- ステップ3: 戦略再最適化（校正済み確率・prob_weight_r=1.0 固定） ---
    # 最適化期間はステップ2で確保したtest期間の前半（STRATEGY_OPTIMIZE_DAYS日）を使う。
    # test期間はモデルの学習・検証・選定のどちらにも使われていないため、
    # optimize_strategy.py 自身が定めるOOS原則（学習・検証期間に含まれない日付を
    # 指定すること）に適合する（Issue #430）。
    # 既存configのuse_harvilleを引き継ぐ: optimize_strategy.pyは実行時の
    # フラグでconfig/strategy_config.yamlのuse_harville/gammaを上書き保存するため、
    # ここで--use-harvilleを付けずに実行すると、運用者が手動でHarvilleモデルに
    # 切り替えていた場合でも毎月の再学習で独立積へ無言で戻ってしまう。
    test_from = datetime.date.fromisoformat(training_period["test_from"])
    # test_to は saturday-1 由来のため、週前半（月〜水）の実行では「今日」より
    # 数日先になり得る（split_train_valid_predictのvalid_end等と同じ既存の性質）。
    # 未来日を指定してもクエリ側は該当データなしで自然に空振りするだけで実害はないが、
    # ログ・実際の問い合わせ範囲としては「今日」で頭打ちにしておく方が誤解がない。
    test_to = min(datetime.date.fromisoformat(training_period["test_to"]), today)
    optimize_start = test_from
    optimize_end = min(
        test_from + datetime.timedelta(days=STRATEGY_OPTIMIZE_DAYS - 1), test_to
    )
    holdout_start = optimize_end + datetime.timedelta(days=1)
    holdout_end = test_to
    if holdout_start > holdout_end:
        fail(
            "ホールドアウト期間の計算が不正（設定不整合）→ デプロイ中止",
            f"holdout_start={holdout_start} > holdout_end={holdout_end}。"
            f"TEST_DAYS({TEST_DAYS})とSTRATEGY_OPTIMIZE_DAYS({STRATEGY_OPTIMIZE_DAYS})の"
            f"関係、またはtest_to({test_to})のクランプを確認すること。",
        )

    prev_strat = _load_strategy_config()
    prev_use_harville = bool(prev_strat.get("use_harville", False))
    (logger.info if args.reoptimize_strategy else logger.debug)(
        f"[3/5] 戦略パラメータ再最適化 optimize_strategy.py "
        f"（期間={optimize_start}〜{optimize_end}, use_harville={prev_use_harville}引き継ぎ）"
    )
    # optimize_strategy.py の --min-total-bets 既定値(600)は約6ヶ月の期間を前提とした
    # 値のため、STRATEGY_OPTIMIZE_DAYS（既定90日）の期間比で按分した値を明示的に渡す
    # （指定しないと600固定のままとなり、短い期間では大半の試行が制約落ちしてしまう）。
    optimize_min_bets = max(50, round(600 * STRATEGY_OPTIMIZE_DAYS / 180))
    optimize_cmd = [
        py, "scripts/optimize_strategy.py",
        "--project-id", args.project_id,
        "--model-path", *production_paths,
        "--start-date", optimize_start.isoformat(),
        "--end-date", optimize_end.isoformat(),
        "--n-trials", str(args.n_trials),
        "--min-total-bets", str(optimize_min_bets),
        "--min-prob-threshold-floor", str(args.min_prob_threshold_floor),
    ]
    if prev_use_harville:
        optimize_cmd.append("--use-harville")
    if args.reoptimize_strategy:
        run_cmd(optimize_cmd, args.dry_run)
    else:
        logger.info(
            "[3/5] 戦略の数値は選び直さない（--reoptimize-strategy なし）。"
            "今の config/strategy_config.yaml のままステップ4で確かめる（Issue #533）"
        )

    # --- ステップ4: ホールドアウト検証（test期間の後半・真に未見データでのOOS回収率） ---
    logger.info(f"[4/5] ホールドアウト検証 {holdout_start}〜{holdout_end}")
    if args.dry_run:
        logger.info("[dry-run] run_full_strategy_backtest_pipeline(...) で OOS 回収率を検証")
    else:
        strat = _load_strategy_config()
        _, bt_metrics = run_full_strategy_backtest_pipeline(
            project_id=args.project_id,
            model_path=production_paths,
            start_date=holdout_start,
            end_date=holdout_end,
            config=config,
            budget_per_race=float(strat.get("budget_per_race", 3000)),
            min_prob_threshold=float(strat.get("min_prob_threshold", 0.0)),
            expected_return_threshold=float(strat.get("expected_return_threshold", 1.2)),
            prob_weight_r=float(strat.get("prob_weight_r", 1.0)),
            top_n=int(strat.get("top_n", 5)),
            max_wide_odds=strat.get("max_wide_odds"),
            enabled_bet_types=strat.get("enabled_bet_types"),
            gamma=float(strat.get("gamma", 1.0)),
            use_harville=bool(strat.get("use_harville", False)),
        )
        recovery = float(bt_metrics.get("recovery_rate", 0.0)) if bt_metrics else 0.0
        total_bets = int(bt_metrics.get("total_bets", 0)) if bt_metrics else 0
        logger.info(f"ホールドアウト回収率={recovery:.1f}% 賭け数={total_bets}")
        if total_bets < DEFAULT_HOLDOUT_MIN_BETS_HARD:
            fail(
                "ホールドアウトの賭け数が少なすぎる（統計的に無意味）→ デプロイ中止",
                f"賭け数={total_bets} < {DEFAULT_HOLDOUT_MIN_BETS_HARD}（回収率={recovery:.1f}%）。"
                f"少数のまぐれ的中で回収率ゲートを通過しうるため、回収率の値によらず停止する。",
            )
        if total_bets < DEFAULT_HOLDOUT_MIN_BETS:
            logger.warning(
                f"ホールドアウトの賭け数が少なく（{total_bets}件）統計的信頼性は低いが、"
                f"デプロイ停止の絶対下限（{DEFAULT_HOLDOUT_MIN_BETS_HARD}件）は上回っているため継続する"
                f"（参考値扱い）。"
            )
        if recovery < args.recovery_min:
            fail(
                "品質ゲート②不合格（回収率劣化）→ デプロイ中止",
                f"OOS回収率={recovery:.1f}% < {args.recovery_min}%（賭け数={total_bets}）\n"
                f"モデルはローカル（{model_path}）にだけ保存し、GCS には置かない（本番は今のモデルのまま）。\n"
                f"config/strategy_config.yaml を git で元に戻すこと（git checkout -- config/strategy_config.yaml）。",
            )
        logger.info(f"品質ゲート②合格: 回収率={recovery:.1f}% (≥{args.recovery_min}%)")

    # --- ステップ5: デプロイ ---
    if args.skip_deploy:
        logger.info("[5/5] --skip-deploy 指定のためデプロイと GCS へのアップロードをスキップ")
        notify("✅ 検証完了（デプロイ省略）",
               f"モデル {date_str} は両ゲート合格。ローカル {model_path} を GCS に置き、デプロイは手動で実施してください。")
        return 0

    logger.info(f"[5/5] モデルを GCS に置く（両ゲート合格後）: {gcs_uri}")
    if args.dry_run:
        logger.info(f"[dry-run] upload_model_to_gcs({model_path})")
    else:
        uploaded = upload_model_to_gcs(
            project_id=args.project_id,
            local_path=model_path,
            bucket_suffix=config["gcs"]["bucket_suffix"],
            model_prefix="lgbm_ranker_multi",
            execution_date=today,
        )
        if not uploaded:
            fail("GCS アップロード失敗 → デプロイ中止", f"model_path={model_path}")
        gcs_uri = uploaded
        logger.info(f"GCS アップロード完了: {gcs_uri}")

    logger.info("[5/5] Cloud Run デプロイ")
    ensure_docker(args.dry_run)
    run_cmd(["bash", "infrastructure/scripts/build_and_push.sh"], args.dry_run)
    run_cmd(["bash", "infrastructure/scripts/deploy_cloud_run.sh"], args.dry_run)

    notify(
        "✅ 本番反映完了",
        f"モデル {date_str} を学習・戦略最適化・検証・デプロイしました。\n{gcs_uri}",
    )
    logger.info("月次再学習・本番反映が完了しました")
    return 0


if __name__ == "__main__":
    sys.exit(main())
