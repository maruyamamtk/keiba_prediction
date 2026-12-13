# 競馬予測MLシステム 設計仕様書

このドキュメントは、競馬予測MLシステムの設計思想、目的、および実装方針を記載します。
**機能の実行手順については [README.md](./README.md) を参照してください。**

---

## 1. プロジェクト概要

### 1.1 目的
競馬の馬券購入を支援する機械学習システムを構築し、回収率100%以上を目指す。

### 1.2 対象馬券
- **主対象**: 単勝・複勝
- **予測内容**: 各馬の3着以内に入る確率を予測
- **購入判断**: 予測確率とオッズを考慮し、期待回収率が高い馬券を選定

### 1.3 目標指標
- **回収率**: 100%以上
- **評価指標**: NDCG@3, Recall@3
- **バックテスト期間**: 最低6ヶ月以上

---

## 2. システムアーキテクチャ

### 2.1 実装状況

現在のシステムは以下の3つのレイヤーで構成されています。

#### Data Layer ✅ 実装済み
- Cloud Run（FastAPI）による日次/全件データパイプライン
- JRDBダウンロード → GCSアップロード → BigQueryロード（MERGE UPSERT）
- ロード履歴管理による重複スキップ

#### Feature Engineering Layer ✅ 実装済み
- BigQuery SQL駆動方式（feature_query_raw.sql）
- 5段階CTE: ベース → 過去走 → 集計 → 馬マスター → 差分指標
- 出力: features.training_data（664カラム、約444,000行）
- Cloud Run APIエンドポイント（同期/非同期）

#### Model Training Layer ✅ 実装済み
- LightGBM LambdaRank（ランク学習）
- 二値ラベル化（3着以内=1, それ以外=0）による複勝券予測
- Optunaベイズ最適化によるハイパーパラメータチューニング
- 時系列分割（学習/検証/推論）
- 評価指標: NDCG@3, Recall@3, AUC
- モデルファイルのGCS保存・読み込み

#### Backtest Layer ✅ 実装済み
- 期待回収率フィルタ（win_place_prob × odds > threshold）
- 評価指標: 回収率・的中率・最大ドローダウン・シャープレシオ
- BigQuery（features.training_data, raw.race_results, raw.payouts）からの期間指定データ取得
- 結果のCSV保存・BigQuery保存・グラフ出力
- `select_bets_for_race()` を使用（`budget_per_race` 固定・オッズ逆数比率配分・複勝/ワイド/馬連。三連複は `enabled_bet_types` で本番除外）← **本番と同じロジック**

#### Prediction & Operation Layer 🔧 一部実装済み
- 日次予測パイプライン（Cloud Schedulerからの自動推論・BQ/GCS保存） ✅ Issue #117
  - `POST /api/v1/predict/daily`: `model_path` 未指定時はGCSから最新モデルを自動取得（`ensemble.enabled: true` なら再学習版の平均・Issue #549）
  - `predictions.daily_predictions` テーブルへのUPSERT保存
  - GCS保存（`gs://{project}-keiba-predictions/{date}/predictions.csv`）
- リアルタイムオッズスクレイパー ✅ Issue #131 → JRA公式（#505）→ **取得元の自動切り替え（Issue #547）**
  - `POST /api/v1/odds/scrape`: `raw.race_info` の当日レースについて、単複・馬連・ワイドのオッズを取得元の優先順に試す
  - 優先順位は環境変数 `ODDS_SOURCES`（既定 `yahoo,jra`）。例外・空なら次の取得元へ。HTTP 403/429 を返した取得元はその呼び出しの残りで使わない（ヘッダー偽装などで回避しない）
  - 1番手: Yahoo!スポーツナビ（`sports.yahoo.co.jp/keiba/race/odds/{tfw,ur,wide}/{YY場回日R}`・`yahoo_odds_scraper.py`）
  - 2番手: JRA公式（`jra_odds_scraper.py`）。2026-12-12 から 403 だが、解除されれば自動で使われる
  - netkeiba は 2026-12-05 からヘッドレスChromiumに403を返すため本番では不使用（過去オッズ一括取得スクリプト用に `netkeiba_scraper.py` は残置）
  - 競馬ブック（robots.txt で全面禁止）・極ウマ（会員制）・ZBAT!/keibaodds（JS描画）は取得元にしない（#547 で調査済み）
  - 切り替えは `src/automation/data/odds_sources.py`（BQ保存関数は `netkeiba_scraper.py` のものを再利用）
  - 発走前のオッズが取れないまま購入の判断に進んだレースが当日3件に達したら、購入の tick が LINE に一度だけ通知する（`odds_freshness.py`・Issue #554）。「朝のまま」は10時ではなく発走時刻と比べて数える（1R は発走が10時前）
- 通知システム（LINE Messaging API） ✅ 実装済み Issue #25
  - `POST /api/v1/line/webhook`: HMAC-SHA256署名検証 + 「日付 競馬場名 レース番号」形式のメッセージ解析
  - メッセージ1: 予測テーブル（予測順・馬番・馬名・スコア・複勝率・オッズ・期待値）
  - メッセージ2: 推奨馬券リスト（馬券種・馬番・馬名・オッズ・賭け金・合計投資額）
  - `src/automation/api/line_webhook.py` + `src/utils/line_notify.py` に実装
- Webダッシュボード（Streamlit） ✅ 実装済み Issue #24

詳細なアーキテクチャ図と実行手順は [README.md](./README.md) を参照してください。

### 2.2 GCPリソース構成（設計）

#### 2.2.1 Cloud Storage (GCS)
- `gs://${PROJECT_ID}-keiba-raw-data/`: JRDBダウンロード生データ
- `gs://${PROJECT_ID}-keiba-models/`: 学習済みモデル
- `gs://${PROJECT_ID}-keiba-predictions/`: 予測結果

#### 2.2.2 BigQuery
- `raw`: 生データテーブル（実装済み）
- `features`: 特徴量テーブル（実装済み）
- `predictions`: 予測結果テーブル（実装済み）。`predictions.daily_predictions` で日次予測を保存、`predictions.daily_odds` でリアルタイムオッズを保存。
- `backtests`: バックテスト結果テーブル（実装済み）

詳細なテーブル構成は [README.md](./README.md#bigqueryテーブル構成) を参照してください。

#### 2.2.3 Cloud Run
- `keiba-pipeline`: データパイプライン・特徴量生成
- `dashboard-service`: Webダッシュボード

APIエンドポイントの詳細は [README.md](./README.md#apiエンドポイント) を参照してください。

#### 2.2.4 Cloud Scheduler
稼働中ジョブの詳細は [SCHEDULE.md](./SCHEDULE.md) を参照してください。

---

## 3. データ管理方針

### 3.1 データ取得フロー

JRDB → GCS → BigQuery → features.training_data の流れでデータを取得・加工します。

**実装済みの詳細は [README.md](./README.md#データパイプライン) を参照してください。**

### 3.2 BigQueryテーブル構成

詳細なテーブル構成は [README.md](./README.md#bigqueryテーブル構成) を参照してください。
スキーマ仕様は [SCHEMA.md](./SCHEMA.md) を参照してください。

---

## 4. 特徴量エンジニアリング

### 4.1 実装方針

特徴量生成はBigQuery SQL駆動方式を採用しています。
- SQL（`src/ml/features/feature_query_raw.sql`）で一括処理
- 5段階CTE: ベース → 過去走 → 集計 → 馬マスター → 差分指標
- 出力: features.training_data（664カラム、約444,000行）

**実装済みの詳細は [README.md](./README.md) および [ML_FEATURE.md](./ML_FEATURE.md) を参照してください。**

### 4.2 リーク対策チェックリスト
- [ ] 発走後に確定する情報を使用していない（確定オッズ、確定馬体重など）
- [ ] 条件別成績は当該レースを除外して計算
- [ ] 同一レース内の情報漏洩がない
- [ ] 時系列分割でバックテスト実施

---

## 5. モデル設計

### 5.1 LightGBM ランク学習 ✅ 実装済み

#### 5.1.1 モデル概要（現行: LGBMRankerMulti 単一構成）
- **アルゴリズム**: LightGBM LambdaRank（**多値ラベル**）
- **目的関数**: `lambdarank`
- **評価指標**: `ndcg@5`
- **グループ単位**: レースID
- **ラベル形式**: **JRA賞金ウェイトによる多値ラベル**（着順別に重み付け。`jra_prize_weights` で 1着=120, 2着=90, ... と段階設定）

**重要な設計変更:**
旧構成（Issue #85 の二値ラベル `LGBMRanker`）から **`LGBMRankerMulti`（多値ラベル LambdaRank）単一構成** に移行済み。
GCSモデルは `lgbm_ranker_multi/` プレフィックス配下に保存される（旧 `lgbm_ranker/` は不使用）。
- 本番GCSパス: `gs://{PROJECT_ID}-keiba-models/lgbm_ranker_multi/{YYYYMMDD}/lgbm_ranker_multi_{YYYYMMDD}.txt`

#### 5.1.2 実装済みの内容
- `src/models/lgbm_ranker_multi.py`: **現行モデルクラス** `LGBMRankerMulti`（学習・予測・保存・読み込み）
- `src/models/lgbm_ranker.py`: 旧モデルクラス `LGBMRanker`（二値ラベル・後方互換のみ・本番未使用）
- `src/models/train.py`: 学習パイプライン（時系列分割、評価、GCS保存。model_prefix=`lgbm_ranker_multi`）
- `src/models/predict.py`: 推論パイプライン（今週末レース予測）
- `src/models/tuning.py`: Optunaハイパーパラメータチューニング（Issue #86）
- `config/model_config.yaml`: 設定ファイル（パラメータ、チューニング範囲）

詳細は [src/models/README.md](./src/models/README.md) を参照してください。

#### 5.1.3 再学習版のアンサンブル（Issue #549）
- `src/models/ensemble.py`: 20260927 以降の再学習版から直近 `max_models` 本（既定3）の**校正後 `win_place_prob` を等重みで平均**する。設定は `config/model_config.yaml` の `ensemble` 節（`enabled`・`min_version`・`max_models`・`models`・`exclude`）
- 推論（`predict_pipeline`）・バックテスト（`generate_predictions`）・戦略最適化・月次再学習のゲート判定が同じ `predict_ensemble` を使う。モデルが1本なら今までと同じ確率
- `run_backtest.py`・`optimize_strategy.py` は `--model-path` を複数渡せる。`--ensemble` で本番と同じ構成を GCS から選ぶ
- `daily_predictions.model_version` に使った版（例 `20260927+20261207`）を保存
- **2026-12-13 から `enabled: true`**（20260927+20261207 の平均）。購入ルールの数値は #550 の検証で据え置きと決めた（未見期間で 101.4%）。構成が変わる設定変更は、アンサンブル確率で戦略を確かめてからデプロイする。検証結果は [docs/ensemble_issue549/README.md](./docs/ensemble_issue549/README.md)・[docs/purchase_volume_issue550/README.md](./docs/purchase_volume_issue550/README.md)

### 5.2 モデル評価
1. **NDCG@3**: ランキングの質を評価
2. **Recall@3**: 上位3頭の中に複勝圏内の馬が含まれる割合
3. **AUC**: 3着以内予測の二値分類性能（ROC-AUC）
4. **回収率**: 実際の投資に基づく評価
5. **的中率**: 3着以内予測の精度


## 6. バックテスト設計 ✅ 実装済み

### 6.0 バックテスト概要
- **目的**: 過去データで実際の投資をシミュレーション
- **期間**: 最低6ヶ月以上
- **評価**: 回収率、的中率、最大ドローダウン

### 6.1 実装済みファイル
- `src/backtest/__init__.py`: モジュール初期化
- `src/backtest/simulator.py`: Kelly基準・BacktestSimulatorクラス
- `src/backtest/metrics.py`: 評価指標（回収率・的中率・最大ドローダウン・シャープレシオ）
- `src/backtest/strategy.py`: 投資戦略（Kelly基準・期待回収率フィルタ）
- `src/backtest/strategy_optimizer.py`: 戦略パラメータ最適化
- `scripts/run_backtest.py`: CLIバックテスト実行スクリプト
- `tests/test_backtest_simulator.py`: シミュレーターテスト（24件）
- `tests/test_backtest_metrics.py`: 指標テスト（24件）

**実行手順は [README.md](./README.md#6-バックテスト) を参照してください。**

### 6.2 投資戦略

#### 6.2.1 投資ルール
1. **閾値設定**: 予測確率 > 閾値 の馬のみ購入
2. **期待値フィルタ**: 期待回収率 = 予測確率 × オッズ > 1.2 の馬のみ
3. **賭け金配分**: オッズ逆数比率方式（1レース合計 = `budget_per_race` 固定）
4. **1レースあたり固定予算**: 2000円（`budget_per_race`）

---

## 7. 運用設計

### 7.1 実装済み機能

日次データパイプライン、Cloud Runデプロイ、APIエンドポイントの詳細は [README.md](./README.md) および [infrastructure/README.md](./infrastructure/README.md) を参照してください。

### 7.2 予測・オッズ取得パイプライン設計

#### 7.2.1 実行タイミング
- **当日AM 8:00**: 推論実行 → `predictions.daily_predictions` 保存
- **当日AM 8:15**: オッズ取得（Yahoo→JRA の順に切り替え） → `predictions.daily_odds` 保存
- **当日AM 8:30**: 投資戦略策定（dry_run=true、BQ保存なし）
- **土日 8:00〜17:55 の5分おき（10〜6月）/ 8:00〜19:55 の5分おき（7〜9月・夏競馬ナイター対応）**: 発走5分前レースの投資判断を最新オッズで上書き → IPAT購入

#### 7.2.2 実装方針
- Cloud Schedulerから Cloud Run HTTPエンドポイントをトリガー
- 予測結果を `predictions.daily_predictions` に保存
- リアルタイムオッズを `predictions.daily_odds` に保存
- 発走直前に `_refresh_investment_decisions_for_race()` で最新オッズで投資判断を再計算しBQ保存
- 詳細は [SCHEDULE.md](./SCHEDULE.md) を参照

---

## 8. 通知システム

### 8.1 LINE通知（✅ 実装済み - Issue #25）

LINE Messaging APIを使った双方向Botを実装済み。

**実装済み機能:**
- **オンデマンド問い合わせ**: ユーザーがLINEで「日付 競馬場名 レース番号」形式のメッセージ送信 → Webhookで受信 → 予測テーブルと推奨馬券リストを返信

**実装ファイル:**
- `src/automation/api/line_webhook.py`: LINE Webhookハンドラ
  - `verify_line_signature()`: HMAC-SHA256署名検証
  - `parse_race_query()`: 「日付 競馬場名 レース番号」形式のメッセージ解析
  - `handle_race_query()`: BQデータ取得 + 2通の返答メッセージ生成
  - `process_webhook_events()`: Webhookイベント処理
- `src/utils/__init__.py`: utilsパッケージ初期化
- `src/utils/line_notify.py`: LINE リプライ/プッシュ通知ヘルパー
  - `reply_messages()`: リプライ API
  - `push_messages()`: プッシュ API
  - `text_message()`: テキストメッセージオブジェクト生成
- `tests/test_line_webhook.py`: ユニットテスト35件

**必要な環境変数:**

| 変数名 | 説明 |
|--------|------|
| `LINE_CHANNEL_SECRET` | Webhook署名検証用シークレット |
| `LINE_CHANNEL_ACCESS_TOKEN` | リプライ送信用アクセストークン |

**APIエンドポイント:**
- Webhook受信: `POST /api/v1/line/webhook`（Cloud Runに実装済み）
- `predictions.daily_predictions` と `predictions.daily_odds` を参照し投資戦略を計算
- `src/backtest/strategy.py` の `select_bets_for_race()` を流用

---

## 9. リスク管理

### 11.1 技術的リスク

| リスク | 対策 |
|--------|------|
| データ品質問題 | データ検証パイプライン、異常値検知 |
| モデル過学習 | 時系列CV、正則化、Early Stopping |
| リーク | チェックリスト、レビュー体制 |
| 予測遅延 | タイムアウト設定、非同期処理 |

### 11.2 運用リスク

| リスク | 対策 |
|--------|------|
| GCPコスト超過 | 予算アラート、クエリ最適化 |
| モデル性能劣化 | 継続的モニタリング、週次再学習 |
| データ取得失敗 | リトライ処理、アラート通知 |

### 11.3 投資リスク

| リスク | 対策 |
|--------|------|
| 連続損失 | 1日あたり投資上限、Fractional Kelly |
| 過度な賭け | Kelly基準、1レースあたり上限 |
| 予測精度低下 | バックテスト継続、閾値調整 |

---

## 10. モニタリング・改善

### 12.1 KPI

| 指標 | 目標 | 測定頻度 |
|------|------|----------|
| 回収率 | 100%以上 | 週次 |
| 的中率 | 30%以上 | 週次 |
| NDCG@3 | 0.7以上 | 月次 |
| Recall@3 | 0.8以上 | 月次 |
| AUC | 0.7以上 | 月次 |

### 12.2 改善サイクル

1. **日次**: 予測結果と実績の比較
2. **週次**: パフォーマンスレビュー、閾値調整
3. **月次**: モデル再学習、特徴量追加検討
4. **四半期**: システム全体の見直し

---

## 11. 参考資料

### 13.1 プロジェクトドキュメント
- [README.md](./README.md): 実装済み機能の実行手順、APIエンドポイント、テーブル構成
- [ML_FEATURE.md](./ML_FEATURE.md): 特徴量設計詳細、リーク対策
- [SCHEMA.md](./SCHEMA.md): JRDBデータスキーマ詳細
- [infrastructure/README.md](./infrastructure/README.md): インフラセットアップ完全ガイド

### 13.2 外部リソース
- [JRDB公式](http://www.jrdb.com/): JRDBデータ提供元
- [LightGBM Documentation](https://lightgbm.readthedocs.io/): LightGBMドキュメント
- [GCP Documentation](https://cloud.google.com/docs): Google Cloud Platform ドキュメント

---

---
## 実装時の注意事項
### 環境情報
- 開発環境: Apple Silicon Mac (Dockerビルド時は必ず `--platform linux/amd64` を指定)
- 言語/ツール: Python 3.13, pip3 を使用
- シェル設定: 改行コードは LF を使用 (CRLFは避ける)
- プロジェクト概要: JRDB競馬データパイプライン (BigQuery, GCS, Cloud Run)

### Python実行環境（重要）
- システムのpython3は3.9のため、**必ず `.venv` の Python/pytest を使用**すること
- テスト実行: `.venv/bin/pytest tests/`
- Python実行: `.venv/bin/python`
- スクリプト実行: `.venv/bin/python scripts/xxx.py`
- `python3` や `pytest` を直接呼び出さない（システムの3.9が使われてしまう）

### 開発ワークフロー
GitHub Issueの実装時は以下の手順を遵守してください:
1. ブランチ作成 (feature/issue-XX)
  - この手順については全ての実装時に必ず守ること
2. 実装 & テスト作成
3. テスト実行と修正
4. **特徴量・モデル変更を含む場合は必ずモデル精度比較を実施**（PR作成前）
  - `scripts/compare_features.py` を実行して新旧モデルの学習・検証期間と精度を比較
  - 比較結果（学習期間・検証期間・NDCG@3・AUC・Recall@3）をPR説明文に記載
  - コマンド例:
    ```bash
    .venv/bin/python scripts/compare_features.py \
        --project-id <PROJECT_ID> \
        --skip-feature-pipeline \
        --n-trials 50 --timeout 1800
    ```
5. PR作成 & 自己レビュー
6. マージ

### テストと検証
- ファイルの移動または名前変更後は、すべてのテストファイルでモックターゲットパスとインポートパスを必ず更新すること
- BigQueryスキーマまたは列参照を変更した後は、実際のテーブルスキーマに列名が存在することを使用前に確認すること
- パーサーフィールド位置を変更した後は、サンプルデータでテスト解析を実行し、固定長TXTスキーマとの整合性を確認すること

### 投資戦略の重要な設計メモ
- **prob_weight_r**: アイソトニック校正（Issue #416）後は **1.0 固定・最適化探索対象外**（Issue #417）。
  - 選定スコア = `odds × win_place_prob^r`。校正後は `odds × prob` がそのまま真の期待回収率（EV）であり、r=1（純EV順）が原理的に正解。期待値フィルタ（`prob × odds > threshold`）と指数が一致し戦略が解釈しやすくなる。
  - `strategy_optimizer.run_optuna_search` は `prob_weight_r` を suggest せず 1.0 固定（params には後方互換で 1.0 を格納）。`optimize_strategy.py` も `config["prob_weight_r"]=1.0` を書き込む。
  - `expected_return_threshold` は校正後も残す**リスクマージン**であり r とは別物（引き続き最適化対象）。
- **校正のバックテスト/deploy前適用（Issue #417）**: `run_backtest.py`・`predict.py` は共通関数 `apply_model_calibration(df, ranker)`（calibration.py・アイソトニック→温度→T=1.0）でモデル保存済み校正器を適用。バックテストの `win_place_prob` が本番予測パスと一致する。運用順序は **retrain（校正器フィット）→ 校正済み確率でバックテスト → 戦略再最適化（r=1）→ deploy**（retrain-and-deploy ステップ3.5）。校正を本番反映する際は戦略再最適化を deploy 前に必ず実施。
- **min_prob_threshold**: 複勝単体買いだけでなく、ワイド・三連複の top_n 候補馬にも適用（PR #245）
  - `select_base_bets` 内で `sorted_df[prob * N/18 >= min_prob_threshold].head(top_n)` で候補馬を絞る
  - これにより低人気馬（低確率馬）がいかなる馬券にも混入しない
- **save_decisions_to_bq**: `target_date` 引数で2つの保存モードを持つ（PR #246）
  - `target_date` 指定（日次全件置換）: `race_date = date` で全削除 → INSERT
  - `target_date` 省略（1レース更新）: `race_id` で削除 → MERGE（`_refresh_investment_decisions_for_race` 向け）
  - 過去日付の再実行時は `--target-date YYYY-MM-DD` を指定すること（ベットなしになったレースの旧データも確実に消える）

### デプロイ時のチェックリスト
Cloud Run または Cloud Function のデプロイメント完了を宣言する前に：
1. 必要なすべての API が有効化されていることを確認する（`gcloud services enable ...`）
2. IAM 権限が付与されていることを確認する
3. リソース名（例：バケットパス）に重複するプロジェクト ID がないか確認する
4. デプロイに使用するスクリプト（deploy.sh）をクリーンな状態でエンドツーエンドでテストする

### レートリミット(Rate limit)への配慮
大規模なタスクに取り組む際は、探索よりも実装を優先してください。
複数のGitHubイシューを扱うタスクでは、順次実装し、各イシュー完了後にコミットして進捗を記録しましょう。これにより、使用制限に達した場合でも作業が失われることを防げます。

---

**End of Document**
