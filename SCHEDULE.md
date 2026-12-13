# Cloud Scheduler ジョブ一覧

このドキュメントでは、競馬予測MLシステムで稼働中のすべてのCloud Schedulerジョブを説明します。

---

## 稼働中ジョブ一覧

| ジョブ名 | スケジュール (JST) | cron式 | ターゲットエンドポイント | 用途 |
|---------|-----------------|--------|----------------------|------|
| `daily-data-pipeline` | 毎日 AM 6:00 | `0 6 * * *` | `POST /api/v1/load/daily` | JRDBデータロード |
| `te-daily-batch` | 毎日 AM 7:45 | `45 7 * * *` | `POST /api/v1/features/te-daily` | entity_te_daily 計算・追記（予測高速化） |
| `race-day-predict` | 毎日 AM 8:00 | `0 8 * * *` | `POST /api/v1/predict/daily` | レース予測・BQ/GCS保存 |
| `race-day-odds-scrape` | 毎日 AM 8:15 | `15 8 * * *` | `POST /api/v1/odds/scrape` | オッズ取得（Yahoo→JRA の順に切り替え） |
| `race-day-strategy` | 毎日 AM 8:30 | `30 8 * * *` | `POST /api/v1/strategy/daily` | 投資戦略策定（dry_run=true） |
| `race-day-purchase` | 土日 8:00〜17:00 5分おき（10〜6月） | `*/5 8-17 * 1-6,10-12 6,0` | `POST /api/v1/purchase/daily` | 発走直前IPAT自動馬券購入 |
| `race-day-purchase-summer` | 土日 8:00〜19:00 5分おき（7〜9月・夏競馬ナイター対応） | `*/5 8-19 * 7-9 6,0` | `POST /api/v1/purchase/daily` | 発走直前IPAT自動馬券購入（夏場延長） |

> **モデル再学習は Cloud Scheduler から外れました。** 旧 `weekly-model-retrain`（Cloud Run Job
> `keiba-model-retrain` 起動）は毎週 OOM でサイレント失敗していたため**廃止**し、**ローカル月次
> 自動フロー**（`scripts/monthly_retrain.py`・launchd・毎月第1月曜 AM1:00）へ移行しました。
> 詳細は下記「モデル再学習（ローカル月次自動フロー）」を参照。

**全ジョブ共通設定:**
- 認証: OIDCトークン（`keiba-pipeline-sa` サービスアカウント）
- タイムアウト: 900秒（15分）
- リトライ: 最大3回、バックオフ 5秒〜300秒（`daily-data-pipeline` のみ 10分〜60分。下記参照）
- タイムゾーン: Asia/Tokyo

---

## 各ジョブの詳細

### daily-data-pipeline — 日次データロード

**スケジュール**: 毎日 AM 6:00 JST

**概要**: JRDBからその日のデータをダウンロードし、GCS→BigQueryへロードします。当日から直近7日間のファイルを対象とします（既存のSECでも中身が速報版なら取り直す）。

**処理フロー**:
1. JRDBから当日データをダウンロード（lzh解凍・CP932→UTF-8変換）
2. GCSへアップロード（MD5重複チェック）
3. BigQueryへMERGE/UPSERTロード（`raw.load_history` で重複スキップ）
4. 成績欠損チェック（Issue #440）: 7〜35日前の開催日で `race_results` が不完全（IDM NULL率20%超＝速報版のまま、または成績行なし）な日を検知し、SECをJRDBから再取得→再ロード（1回あたり古い順に最大5日）。再取得に失敗した日があれば `partial`（JRDBにSECがない開催中止日は失敗扱いにしない）。修復結果は月次再学習の `training_data` 全期間再生成で反映される
5. 特徴量生成（`features.training_data` 更新）

**リトライ（PR #468）**: JRDBのデータ一覧（`dataindex.html`）を取得できない場合（401等）は HTTP 500 を返す。バックオフ 10分〜60分・最大3回で、AM 6:10 / 6:30 / 7:10 頃に再試行される（AM 7:45 の `te-daily-batch` より前）。以前は空振りでも `success` を返していたため、当日のレースが未ロードのまま推論0件になった（2026-10-23/24）。

**リクエストボディ**: `{}` （空ボディ、当日日付を自動使用）

---

### race-day-predict — レース予測

**スケジュール**: 毎日 AM 8:00 JST

**概要**: GCSから最新の学習済みモデルを自動取得し、当日レースの着順予測スコアを計算してBigQueryとGCSに保存します。

**処理フロー**:
1. GCSバケット `{project}-keiba-models/lgbm_ranker_multi/` から最新モデルを自動選択
2. `features.training_data` から当日レースデータを取得
3. LightGBM LambdaRankで予測スコアを計算
4. `predictions.daily_predictions` にUPSERT保存
5. GCS `gs://{project}-keiba-predictions/{date}/predictions.csv` にCSV保存

**リクエストボディ**: `{}` （空ボディ）

**前提条件**: `daily-data-pipeline` が正常完了していること。

---

### race-day-odds-scrape — リアルタイムオッズ取得

**スケジュール**: 毎日 AM 8:15 JST

**概要**: 取得元を優先順に切り替えながら（環境変数 `ODDS_SOURCES`、既定 Yahoo!スポーツナビ→JRA公式・Issue #547。JRA公式が 2026-12-12 から 403 を返すため）当日全レースの単勝・複勝オッズ、および組み合わせ馬券オッズ（馬連・ワイド）を取得してBigQueryに保存します（Issue #505 で netkeiba から切替。netkeiba は 2026-12-05 からヘッドレスChromiumに403を返すようになったため）。

**処理フロー**:
1. `raw.race_info` から当日のレース一覧（JRDB race_id）を取得し、レースごとに取得元を上から試す（例外・空なら次へ。403/429 の取得元はその回の残りで使わない）
   - Yahoo: race_id を `{YY}{場}{回2桁}{日2桁}{R}` に変換して `sports.yahoo.co.jp/keiba/race/odds/{tfw,ur,wide}/` を読む
   - JRA公式: オッズ開催選択ページ → 当日の各開催場ページとたどり、各レースのページ（cname）を取得
2. 素のHTTP POSTで各レースの単複オッズページを取得（Playwright不要）
3. 単複オッズを `predictions.daily_odds` にUPSERT保存（キー: `race_id + horse_number`）
4. `include_combo=true` により組み合わせ馬券（馬連・ワイド。ワイドは下限値）を `predictions.daily_odds_combo` にUPSERT保存

**リクエストボディ**: `{"include_combo": true}`

**前提条件**: `daily-data-pipeline` が正常完了していること。

---

### race-day-strategy — 投資戦略策定

**スケジュール**: 毎日 AM 8:30 JST

**概要**: 予測スコアとリアルタイムオッズを組み合わせて投資判断を策定します。

**重要**: このジョブは **`dry_run=true`（デフォルト）** で実行されます。BQへの保存は行われません。実際のBQ保存は、発走直前に `race-day-purchase` ジョブが `_refresh_investment_decisions_for_race()` を呼び出して最新オッズで上書き保存します（Issue #231）。

**処理フロー**（dry_run=true の場合）:
1. `predictions.daily_predictions` から当日予測スコアを取得
2. `predictions.daily_odds` / `predictions.daily_odds_combo` からオッズを取得
3. `config/strategy_config.yaml` のパラメータでKelly基準・期待回収率フィルタを適用
4. 投資判断を計算（BQ保存はスキップ）

**リクエストボディ**: `{}` （`dry_run` フィールドを省略するとデフォルト `true`）

> **BQ保存が必要な場合**: `race-day-purchase` の発走直前処理（`_refresh_investment_decisions_for_race`）が最新オッズで `predictions.investment_decisions` を上書き保存します。手動でBQ保存する場合は `{"dry_run": false}` を指定してください。

**前提条件**: `race-day-predict` と `race-day-odds-scrape` が正常完了していること。

---

### モデル再学習（ローカル月次自動フロー）

**スケジュール**: 毎月第1月曜 AM1:00 JST（お使いの Mac の launchd `com.keiba.monthly-retrain`）

> **Cloud Scheduler / Cloud Run Jobs では実行しません。** 旧 `weekly-model-retrain` は毎週 OOM で
> サイレント失敗していたため廃止しました。再学習〜本番反映は **ローカルの `scripts/monthly_retrain.py`**
> が品質ゲート付きで自動実行します（無人で本番デプロイまで到達）。

#### 実行内容（`scripts/monthly_retrain.py`）

1. 特徴量再生成（`generate_features.py --truncate`・全期間）
2. 学習（`train_pipeline(tune=True, test_days=150)`）:
   - train/valid/testの3分割にする。モデルの検証期間終端を実行日の150日前で打ち切り、
     その後ろに学習・検証のどちらにも一切使わない「test期間」
     （`training_period["test_from"〜"test_to"]`）を確保する（Issue #430）
   - train+validでハイパーパラメータ調整・Early Stopping（従来通り）
   - train+validを結合し、Early Stoppingで決まったラウンド数固定でリフィット（testには一切触れない）
   - リフィットしたモデルをtestで評価 → **品質ゲート①**: NDCG@5（モデル − 同じtest期間の基準オッズ順）≥ 0.0 / AUC≥0.78（Issue #481。期間の難易度に左右されないよう市場比で判定）
3. 戦略再最適化（`optimize_strategy.py`・test期間の前半90日・校正済み確率・`prob_weight_r=1.0` 固定）
4. ホールドアウト（OOS）検証（test期間の後半60日・真に未見データ） → **品質ゲート②**: 回収率≥95%
5. デプロイ（`build_and_push.sh` → `deploy_cloud_run.sh`）

`config/model_config.yaml` の `ensemble.enabled` が true のとき（Issue #549）は、ステップ2の後に test 期間で
①新モデル単体 ②既存の構成 ③新モデルを加えた構成（20260927 以降の直近 `max_models` 本）を校正後の平均確率で評価してログに残し、
ゲート①とステップ3・4（戦略最適化・ゲート②）を③で行う。既定（false）は新モデル単体で判定する。

test期間はモデルの学習・検証（Early Stopping・ハイパーパラメータ選定）のどちらにも
一切使われていないため、モデルの汎化性能評価（ゲート①）と戦略パラメータ最適化・
ホールドアウト検証（ゲート②）の両方に安全に使い回せる（「モデル選択リーク」を回避）。
いずれかのステップ失敗・ゲート不合格で**即停止しデプロイしない**。
結果は LINE（`LINE_NOTIFY_TO`設定時）と macOS 通知で報告し、ログは `logs/monthly_retrain_YYYYMM.log` に残る。
保存先: `gs://{PROJECT_ID}-keiba-models/lgbm_ranker_multi/{YYYYMMDD}/…txt`。
翌 `race-day-predict`（AM 8:00）が GCS 最新モデル（`ensemble.enabled` なら直近 `max_models` 本の平均）を自動選択して予測に使う。

#### 手動実行・検証

```bash
# フル実行（デプロイまで）
.venv/bin/python scripts/monthly_retrain.py --project-id <PROJECT_ID>

# 実行順とコマンドを表示のみ（副作用なし）
.venv/bin/python scripts/monthly_retrain.py --dry-run

# ゲート②まで検証してデプロイしない
.venv/bin/python scripts/monthly_retrain.py --skip-deploy

# launchd 経由と同じ入口（第1月曜ガードを無視して即実行）
FORCE_RUN=1 ./scripts/monthly_retrain_local.sh
```

閾値は CLI で調整可（`--auc-min` / `--ndcg5-vs-market-min` / `--recovery-min`）。

#### launchd の導入・確認

```bash
# plist の __PROJECT_ROOT__ を実パスに置換して LaunchAgents へ配置
sed "s#__PROJECT_ROOT__#$(pwd)#g" infrastructure/launchd/com.keiba.monthly-retrain.plist \
  > ~/Library/LaunchAgents/com.keiba.monthly-retrain.plist
launchctl load ~/Library/LaunchAgents/com.keiba.monthly-retrain.plist
launchctl list | grep com.keiba.monthly-retrain      # 登録確認
# 解除: launchctl unload ~/Library/LaunchAgents/com.keiba.monthly-retrain.plist
```

---

### race-day-purchase / race-day-purchase-summer — 発走直前IPAT自動馬券購入

**スケジュール**:
- `race-day-purchase`: 土日 AM 8:00〜PM 5:55 の5分おき（10〜6月）
- `race-day-purchase-summer`: 土日 AM 8:00〜PM 7:55 の5分おき（7〜9月）

**夏競馬対応（2026-07-25追加）**: 夏場（7〜9月）は暑さを避けるためナイター開催が組まれ、最終レースの発走が19:00頃まで続く。通常スケジュール（〜17:55）のままでは19:00頃発走のレースを取りこぼすため、7〜9月のみ稼働する `race-day-purchase-summer`（〜19:55）を別ジョブとして追加した。処理ロジック・エンドポイントは `race-day-purchase` と完全に同一で、cron式の月フィールド（`1-6,10-12` と `7-9`）のみが異なる。

**概要**: 5分おきに起動し、現在時刻の2〜7分後に発走するレースが存在する場合に以下を実行します。最新オッズを取得元の優先順（Yahoo→JRA）に取得して `daily_odds` を上書きし、投資戦略を再計算して `investment_decisions` を更新した上で、JRA IPAT SP版（`https://www.ipat.jra.go.jp/sp/`）で馬券を自動購入します。

**対応馬券種**: 単勝・複勝・馬連・ワイド・馬単・三連複

**処理フロー**（両モード共通 → dry_run 分岐）:
1. `raw.race_info` から当日の発走時刻付きレース一覧を取得
2. 現在時刻の **2〜7分後**に発走するレースを抽出（`window_minutes_before=PURCHASE_CUTOFF_MINUTES_BEFORE_START+5, window_minutes_after=PURCHASE_CUTOFF_MINUTES_BEFORE_START`）
   - 下端はIPAT発売締切（`PURCHASE_CUTOFF_MINUTES_BEFORE_START`=発走2分前）。幅はtick間隔と同じ5分のため、各レースは締切前のtickでちょうど1回対象になる（Issue #465）。
     旧ウィンドウ（-5〜5分・Issue #433）は2回目のtickが常に締切後になり、締切済みレースを購入しに行ってタイムアウトしていた（2026-09-27 中山8R）。
   - `purchase_bets_for_race()` 冒頭でも発走2分前を過ぎていればブラウザ操作をせず「発売締切済み」で見送る（想定内の失敗としてLINE通知なし）。
     既に購入成功済み／要確認（need_confirmation）／処理中（in_progress。下記参照）のレースは
     `has_purchase_lock()` で除外し二重購入を防ぐ（読み取り専用の事前チェック。Issue #435）。
   - 対象レースが0件の場合はそのまま終了（skipped）
3. 対象レースの最新オッズを取得元の優先順（Yahoo→JRA）にリアルタイム取得 → `predictions.daily_odds` に上書き保存
   - 失敗時はフォールバック（既存の `daily_odds` を使用）
   - 取得に失敗したレースがあった tick では、当日「発走前のオッズが取れないまま購入の判断に進んだレース」（`daily_odds` の最後の取得が発走10分前より前、またはオッズなし）を数え、`STALE_ODDS_ALERT_THRESHOLD`（3件）に達したら LINE に一度だけ通知する（`src/automation/data/odds_freshness.py`・Issue #554。2026-11-08・12-05・12-12 は取得元の拒否が何時間も続いたのに気づけなかった）
4. [dry_run=false] 対象レースごとに、既に処理済み・処理中でなく、
   `_refresh_investment_decisions_for_race()` で最新オッズを反映した上で
   推奨馬券が1件以上ある場合のみ「購入対象」とする
   （購入対象が0件ならIPATへのログイン自体を行わない。この事前チェック時点でも
   オッズ再計算は行う点に注意——investment_decisionsはこの関数でしか書き込まれない
   ため、事前チェックで一切refreshしないと「まだ一度もrefreshされていないレース」が
   永久に購入対象と判定されないデッドロックになる。実購入直前（後述5-2-3）でも
   もう一度refreshし直すため、購入対象レースはrefreshを2回行う）
5. `dry_run` に応じて分岐:
   - `dry_run=true`: `_refresh_investment_decisions_for_race()` で最新オッズを反映した上で推奨馬券をLINE通知のみ
     （IPATログイン・購入は行わない）
   - `dry_run=false`: IPAT SP版にログイン → 購入対象レースごとに:
     1. `predictions.purchase_locks`（レース単位・1行）への`MERGE`文で購入ロックを
        アトミックに取得（`try_acquire_purchase_lock()`。並行tickによる直前の
        再確認と取得を単一のDML文で行う真の排他制御。Issue #435）
        （ログイン・リトライで処理時間が伸びても、次tick(5分後)が同じレースを
        重複購入しないようにするための一時ロック。IN_PROGRESS_STALE_MINUTES=15分で自然失効）

        > **デプロイ時の注意（Issue #435移行）**: 旧ロック機構（`purchase_history`
        > への`in_progress`マーカー）と新ロック機構（`predictions.purchase_locks`）は
        > 互いを一切参照しない。`infrastructure/scripts/deploy_cloud_run.sh`は
        > `--no-traffic`を使わない即時切替のデプロイのため、稼働中の購入tick
        > （発走2〜7分前の対象レース処理中）とデプロイが重なると、旧リビジョンの
        > インスタンスが処理を続けている間に新リビジョンが同じレースを別途
        > 処理してしまい、互いのロックが見えず二重購入しうる。このPR（Issue #435）
        > を含む本番デプロイは、土日 8:00〜19:55（`race-day-purchase`/
        > `race-day-purchase-summer`の稼働時間帯）を避けて実施すること。
     2. `_refresh_investment_decisions_for_race()` で最新オッズを使い投資戦略を再計算
        → `predictions.investment_decisions` を上書き保存（失敗時はフォールバック）
     3. 推奨馬券を取得し直し、予算チェック → ウィザード形式で馬券購入（`IpatPurchaser`）
        → `predictions.purchase_history` に保存（実際の馬券購入行のみ） → LINE通知
        → 結果確定後、`finalize_purchase_lock()` で購入ロックを最終ステータスへ更新
          （1のtry_acquire_purchase_lock()が返した取得時刻をCAS条件に使い、処理が
          15分を超えて長引く間に別tickへロックを奪われていた場合は上書きしない）
        - 投票送信**前**（通常投票クリック〜合計金額入力）の失敗は、発走まで余裕がある限り
          再ログインして最大3回まで自動リトライ
        - 投票送信**後**のエラー、または完了確認画面が既知の成功／失敗パターンに一致しない
          場合は、二重購入防止のため絶対にリトライせず `status=need_confirmation` として
          手動確認を促すLINE通知を送信
        - 失敗時は画面URL・表示文言・スクリーンショット（`gs://{project}-keiba-predictions/ipat_debug/`）を記録

**IPAT SP版購入ウィザード（`src/automation/data/ipat_purchaser.py`）**:
- ログイン: `https://www.ipat.jra.go.jp/sp/index.cgi`（SP版）
- 購入フロー: トップメニュー → 競馬場 → レース → 式別 → 投票形式 → 馬番選択 → 金額入力 → セット → 入力終了 → 合計金額確認 → 投票
- 馬番選択は jQuery Mobile の `tap` イベント（`trigger('tap')`）で制御（Playwright `click()` は JQM tap 非対応）
- 投票確認 confirm ダイアログは自動承認（`asyncio.create_task(d.accept())`）

**dry_run挙動**:

| 処理 | `dry_run=true` | `dry_run=false` |
|------|---------------|----------------|
| オッズ取得（daily_odds更新） | 実行 | 実行 |
| investment_decisions 再計算・上書き保存 | 実行 | 実行 |
| IPATログイン | スキップ | 実行 |
| 馬券購入 | スキップ | 実行 |
| purchase_history 保存 | スキップ | 保存（実際の購入結果） |
| purchase_locks 取得・更新 | スキップ | 実行（二重購入防止ロック） |
| LINE通知 | 送信（「ドライラン」表記） | 送信 |

**リクエストボディ**: `{}` （`dry_run` デフォルトは `false`・本番購入モード）

**必要なSecret Manager設定**:

| シークレット名 | 説明 |
|-------------|------|
| `ipat-member-id` | 加入者番号 |
| `ipat-pin` | 暗証番号（4桁） |
| `ipat-pat-number` | PAT番号 |
| `line-channel-access-token` | LINE push通知用アクセストークン |
| `line-user-id` | LINE通知送信先ユーザーID |

---

## ジョブ操作コマンド

### 手動実行（テスト）

```bash
# 日次データロード
gcloud scheduler jobs run daily-data-pipeline --location=asia-northeast1

# レース予測
gcloud scheduler jobs run race-day-predict --location=asia-northeast1

# オッズ取得
gcloud scheduler jobs run race-day-odds-scrape --location=asia-northeast1

# 投資戦略策定
gcloud scheduler jobs run race-day-strategy --location=asia-northeast1

# ※ モデル再学習は Cloud Scheduler ではなくローカル月次フロー（scripts/monthly_retrain.py）で実行

# 発走前購入（dry_run=falseの本番モード。10〜6月はrace-day-purchase、7〜9月はrace-day-purchase-summer）
gcloud scheduler jobs run race-day-purchase --location=asia-northeast1
gcloud scheduler jobs run race-day-purchase-summer --location=asia-northeast1
```

### 一時停止・再開

```bash
# 一時停止（例: race-day-purchase。夏場は race-day-purchase-summer も対象に）
gcloud scheduler jobs pause race-day-purchase --location=asia-northeast1
gcloud scheduler jobs pause race-day-purchase-summer --location=asia-northeast1

# 再開
gcloud scheduler jobs resume race-day-purchase --location=asia-northeast1
gcloud scheduler jobs resume race-day-purchase-summer --location=asia-northeast1
```

### ジョブ一覧確認

```bash
gcloud scheduler jobs list --location=asia-northeast1
```

### 旧再学習ジョブの削除（廃止済み）

モデル再学習用の旧ジョブは廃止済み。もし環境に残っていたら削除してください:

```bash
gcloud scheduler jobs delete weekly-model-retrain --location=asia-northeast1
gcloud run jobs delete keiba-model-retrain --region=asia-northeast1
```

### dry_runの本番切り替え

`race-day-purchase`（および夏場は `race-day-purchase-summer`）を本番購入モード（dry_run=false）に切り替える:

```bash
gcloud scheduler jobs update http race-day-purchase \
  --location=asia-northeast1 \
  --message-body='{"dry_run": false}' \
  --project=<PROJECT_ID>

gcloud scheduler jobs update http race-day-purchase-summer \
  --location=asia-northeast1 \
  --message-body='{"dry_run": false}' \
  --project=<PROJECT_ID>
```

dry_runモードに戻す:

```bash
gcloud scheduler jobs update http race-day-purchase \
  --location=asia-northeast1 \
  --message-body='{}' \
  --project=<PROJECT_ID>

gcloud scheduler jobs update http race-day-purchase-summer \
  --location=asia-northeast1 \
  --message-body='{}' \
  --project=<PROJECT_ID>
```

---

## ログ確認

### Cloud Schedulerジョブの実行履歴

```bash
# 直近10件のスケジューラログ
gcloud logging read 'resource.type="cloud_scheduler_job"' --limit=10

# 特定ジョブのログ
gcloud logging read 'resource.type="cloud_scheduler_job" AND resource.labels.job_id="race-day-purchase"' --limit=20
```

### Cloud Runのアプリケーションログ

```bash
# 直近50件
gcloud run services logs read keiba-pipeline --region=asia-northeast1 --limit=50

# ERRORレベルのみ
gcloud logging read 'resource.type="cloud_run_revision" AND severity>=ERROR' --limit=20
```

---

## 障害時の対応手順

### 日次データロードが失敗した場合

1. ログを確認し原因を特定:

```bash
gcloud logging read 'resource.type="cloud_run_revision" AND severity>=ERROR' --limit=20
```

2. 手動で再実行:

```bash
gcloud scheduler jobs run daily-data-pipeline --location=asia-northeast1
```

3. ロード状態を診断:

```bash
python3 scripts/diagnose_bq_load.py --show-errors
```

### レース予測が失敗した場合

1. モデルがGCSに存在するか確認:

```bash
gcloud storage ls gs://<PROJECT_ID>-keiba-models/lgbm_ranker_multi/
```

2. 手動でCLI実行（デバッグ用）:

```bash
python3 -m src.models.predict --project-id <PROJECT_ID> \
  --model-path gs://<PROJECT_ID>-keiba-models/lgbm_ranker_multi/<YYYYMMDD>/model.txt
```

### オッズ取得が失敗した場合

まずログの `単複オッズ取得完了: N/M レース, 取得元別={...}` と、`{取得元} が単複オッズの取得を拒否しました`（403/429）・`すべての取得元で単複オッズが取れませんでした` を確認してください（`src/automation/data/odds_sources.py`）。

- **Yahoo が拒否（403/429）**: その回は自動で JRA公式に切り替わります。両方拒否なら取得元を追加するまで購入は止まります。ヘッダー偽装などで回避しないこと
- **Yahoo が「空でした」**: HTML変更の可能性。`tbody#raceodds_table`（単複: td が [枠, 馬番, 馬名, 単勝, 複勝]）と `table.hr-tableLeftTop--oddsW`（馬連・ワイド）を確認（`src/automation/data/yahoo_odds_scraper.py`）。「開催日が … ではありません」は race_id の変換ずれ
- **取得元の順番を変える**: Cloud Run の環境変数 `ODDS_SOURCES`（例 `jra,yahoo`）

JRA公式サイトのHTML変更（`table.tanpuku` / `td.num` / `td.odds_tan` / `td.odds_fuku`、cname形式）が原因の可能性があります。ログの `JRAレース一覧取得: N レース` が0なら cname の正規表現、レース数はあるのに単複が空ならテーブル構造を確認してください（`src/automation/data/jra_odds_scraper.py`）。

1. 手動でジョブ再実行:

```bash
gcloud scheduler jobs run race-day-odds-scrape --location=asia-northeast1
```

2. ローカルで手動スクレイプ（特定日付）:

```bash
python3 scripts/scrape_historical_odds.py \
  --project-id <PROJECT_ID> \
  --start-date <YYYY-MM-DD> \
  --end-date <YYYY-MM-DD> \
  --mode all
```

### 投資戦略策定が失敗した場合

予測データまたはオッズデータが不足している可能性があります。

1. BQに当日データが存在するか確認:

```bash
# 当日の予測件数確認
bq query --nouse_legacy_sql \
  "SELECT COUNT(*) FROM \`<PROJECT_ID>.predictions.daily_predictions\` WHERE race_date = CURRENT_DATE('Asia/Tokyo')"
```

2. 手動でスクリプト実行（dry_run=false でBQ保存）:

```bash
python3 scripts/run_strategy.py --project-id <PROJECT_ID> --target-date <YYYY-MM-DD>
```

### IPAT自動購入が失敗した場合

1. IPATのログイン情報（Secret Manager）を確認:

```bash
gcloud secrets list --project=<PROJECT_ID>
```

2. ローカルE2Eテストスクリプトで動作確認（実購入・ローカルのみ）:

```bash
IPAT_MEMBER_ID=xxx IPAT_PIN=xxx IPAT_PAT_NUMBER=xxx \
  .venv/bin/python scripts/test_ipat_e2e.py \
    --venue "中山(日)" --race 11 --bet-type wide --horses 1 12 --amount 100

# dry-runモード（ログインのみ、購入しない）
IPAT_MEMBER_ID=xxx IPAT_PIN=xxx IPAT_PAT_NUMBER=xxx \
  .venv/bin/python scripts/test_ipat_e2e.py --dry-run
```

3. dry_runモードでCloud Run経由の動作確認:

```bash
curl -X POST <CLOUD_RUN_URL>/api/v1/purchase/daily \
  -H "Authorization: Bearer $(gcloud auth print-identity-token)" \
  -H "Content-Type: application/json" \
  -d '{"dry_run": true}'
```

---

## ジョブ設定スクリプト

### Cloud Scheduler ジョブの作成・更新

```bash
./infrastructure/scripts/setup_scheduler.sh
```

日次パイプライン・予測・オッズ・戦略・IPAT購入の Cloud Scheduler ジョブを作成／更新します。
モデル再学習ジョブは含みません（ローカル月次フローへ移行済み）。

詳細なインフラセットアップ手順は [infrastructure/README.md](./infrastructure/README.md) を参照してください。
