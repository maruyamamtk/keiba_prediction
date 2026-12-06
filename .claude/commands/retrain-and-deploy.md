特徴量・モデルコードの変更を本番に反映する完全フローを実行してください。
以下のステップを順番に実施し、各ステップの完了を確認してから次へ進んでください。
エラーが発生した場合は直ちに停止し、原因を報告してください。

> **注記**: この一連のフローは通常、毎月第1月曜 AM1:00 に `scripts/monthly_retrain.py`
> （launchd `com.keiba.monthly-retrain`）が品質ゲート付きで**自動実行**します。
> 本コマンドは、特徴量・モデルコードを変更して**臨時に手動で本番反映したい場合**に使います。

---

## ステップ1: pedigree 再構築 → 特徴量パイプラインを実行（features.training_data を全件再生成）

```bash
.venv/bin/python scripts/generate_features.py \
    --project-id keiba-prediction-1768734113 \
    --start-date 2016-01-01 \
    --end-date $(date +%Y-%m-%d) \
    --truncate
```

- スクリプト実行前に `raw.pedigree` を自動再構築します（母馬TE特徴量の dam_id 解決率を最大化）
- `--truncate` は必須です。TRUNCATE TABLE → WRITE_TRUNCATE の冪等操作で重複を防ぎます。
- SQL（`feature_query_raw.sql`）の変更を training_data に反映するため、全期間を再生成します
- 完了ログから「Inserted X rows」を確認してください。**正常ベースラインは約 442,000 行 / 664 カラム**（2016〜現在）。年あたり約 41,000〜45,000 行・約 2,900〜3,000 レースが一貫していれば正常です（特定の固定値ではなく**年次分布の一貫性**で判断すること）。
- 完了まで10〜30分かかる場合があります

## ステップ2: ローカルでモデルを学習（LGBMRankerMulti）

```bash
.venv/bin/python -m src.models.train \
    --tune \
    --project-id keiba-prediction-1768734113 \
    --test-days 150 \
    --calibration-days 90
```

- 現行 train.py は `LGBMRankerMulti` 単一構成のため `--model-type` 引数は存在しません（指定するとエラー）。
- `--test-days 150 --calibration-days 90` は `scripts/monthly_retrain.py` の自動フローと同じ値。
  train/valid/testの3分割＋リフィットを行い、**NDCG@5/Recall@5/AUC（参考で@3）はtest（学習・検証のどちらにも
  一切使われていない真に未見データ）で評価**される（Issue #430）。省略するとtrain/valid2分割の
  従来動作に戻り、ステップ3.5のリーク対策と整合しなくなるため、手動実行時も必ず指定すること。
- 完了まで数時間かかる場合があります（Optunaチューニングあり）
- 完了後、検証指標 **NDCG@5 / AUC** と、同じtest期間の市場ベースライン（`market_metrics`・基準オッズ順）を確認してください。月次自動フローの品質ゲート①と同じく **NDCG@5(モデル) − NDCG@5(市場) ≥ 0.0 かつ AUC ≥ 0.78** を合格の目安とする（Issue #481。参考水準: 20260927モデルで NDCG@5 0.654 / 市場 0.644 / AUC 0.800。着順0除外後の値）

## ステップ3: GCSへのアップロードを確認

```bash
gcloud storage ls gs://keiba-prediction-1768734113-keiba-models/lgbm_ranker_multi/
```

本日日付のフォルダが作成されていることを確認してください。

## ステップ3.5: 校正済み確率で戦略パラメータを再最適化（校正本番反映時は必須・Issue #417）

> **注記（Issue #532・#533、2026-12-07）**: 90日程度の短い期間で戦略の数値を選び直すと、約2年の前進型の検証で
> 固定より約20〜25pt悪かった。月次再学習（`monthly_retrain.py`）は既定で選び直さない（`--reoptimize-strategy` で有効）。
> 手動でもこのステップは原則省略し、今の `strategy_config.yaml` のままステップ3.5末尾のホールドアウト確認だけを行う。
> 数値を変えるときは `docs/rolling_origin/README.md` の方法で長い期間を評価してから、別のプルリクエストで変える。

学習（ステップ2）で保存された **アイソトニック校正器（meta.json）** を適用した校正済み確率で
戦略パラメータを再最適化します。**校正を本番反映する場合、戦略再最適化を deploy 前に必ず実施**
してください（最適化したパラメータが本番の確率分布と食い違うのを防ぐため）。

**重要（Issue #430）**: `--start-date`/`--end-date` には、ステップ2で学習したモデルの
**検証期間（valid_from〜valid_to）と重ならない**日付を指定してください。モデルの
Early Stopping・Optunaハイパーパラメータ選定はvalid期間の成績を基準に行われるため、
同じ期間で戦略を最適化すると「モデル選択で既に見たデータ上での二重最適化」になり
バックテストの数字が楽観的に出ます。モデルのmeta.jsonの`training_period.valid_to`
より後の日付から使ってください（`gsutil cat gs://.../lgbm_ranker_multi_$(date +%Y%m%d).meta.json`
で確認可能）。自動フロー（`monthly_retrain.py`）は`train_pipeline(..., test_days=150)`で
train/valid/testの3分割にし、testを学習・検証のどちらにも使わず戦略最適化専用に
確保しているので、手動実行時も同様の考え方（`training_period.test_from`以降）で期間を選ぶこと。

```bash
# 校正済み確率（optimize_strategy.py は内部で run_backtest.generate_predictions を呼び、
# meta.json の校正器を自動適用）で再最適化。prob_weight_r は校正後 1.0 固定・探索対象外（Issue #417）。
# --start-date は training_period.test_from、--end-date はそこから89日後（calibration_days=90と
# 揃える）を指定する。test期間の残り（末尾）はホールドアウトとして残し、
# scripts/run_backtest.py で回収率が維持されていることを確認してからデプロイに進むこと。
.venv/bin/python scripts/optimize_strategy.py \
    --project-id keiba-prediction-1768734113 \
    --model-path gs://keiba-prediction-1768734113-keiba-models/lgbm_ranker_multi/$(date +%Y%m%d)/lgbm_ranker_multi_$(date +%Y%m%d).txt \
    --start-date <training_period.test_from> \
    --end-date <test_fromの89日後> \
    --n-trials 500 \
    --min-total-bets 300 \
    --min-prob-threshold-floor 0.1
```

- `--min-prob-threshold-floor 0.1` は必須。下限なしだと低確率・高配当馬狙いの解が選ばれ、
  最適化期間では高回収率でもホールドアウトで崩壊する（2026-09-28: 最適化274%→ホールドアウト42.2%/DD133.9%。
  0.1 版は 166.6%/DD13.6%）。`monthly_retrain.py` も既定で 0.1 を渡す。

- `--min-total-bets`（デフォルト600）は約6ヶ月の期間を前提とした値（Issue #399）。上記の
  期間が数ヶ月に満たない場合は、期間の長さに応じて `--min-total-bets` を明示的に下げること
  （デフォルトのままだとほぼ全試行が制約落ちする）。
- `--min-total-bets 300` は90日の期間に合わせた値（`monthly_retrain.py` と同じ按分）。
- 最適化対象は `expected_return_threshold` / `top_n` / `min_prob_threshold` / `max_wide_odds`。
  `prob_weight_r` は 1.0 固定（校正後は odds × prob がそのまま真の EV のため純 EV 順が正解）。
- 結果は `config/strategy_config.yaml` に自動反映されます。`prob_weight_r: 1.0` であることを確認。
- 反映後、上記の最適化期間よりさらに後（真に未見）の直近データで回収率が維持されていることを
  `scripts/run_backtest.py` で検証してからデプロイに進んでください（バックテストのwin_place_probは
  本番予測パスと同一校正器で一致します）。

## ステップ4: Cloud Runへデプロイ

```bash
./infrastructure/scripts/build_and_push.sh
./infrastructure/scripts/deploy_cloud_run.sh
./infrastructure/scripts/setup_scheduler.sh
```

## ステップ5: デプロイ後の動作確認

```bash
./infrastructure/scripts/verify_deployment.sh
```

- `POST /api/v1/predict/daily` のテストは無効な型を送って **422（バリデーション正常）** を確認するスキーマチェックです。実予測は起動しません。
- 万一 `000`（タイムアウト/接続不可）が出た場合でも、Cloud Run ログで該当リクエストが `200 OK` で完了していれば**デプロイは正常**です（誤検知）。確認コマンド:
  ```bash
  gcloud run services logs read keiba-pipeline --region=asia-northeast1 --limit=30 | grep -iE "predict/daily|日次予測"
  ```
  未来日（今週末）の予測は full SQL フォールバックで約70〜90秒かかるため、短いクライアントタイムアウトでは 000 になりやすい点に注意。

---

## 完了報告

全ステップが完了したら以下を報告してください：

- 特徴量パイプライン: 生成行数・カラム数
- 学習結果（ranker_multi）: NDCG@5（市場比）/ AUC / Recall@5（参考で@3）
- GCS保存先: `gs://keiba-prediction-1768734113-keiba-models/lgbm_ranker_multi/{YYYYMMDD}/`
- デプロイしたCloud Runリビジョン名
- 翌日 AM 8:00 の `race-day-predict` が自動推論を使用することを案内（model_path未指定で最新GCSモデルを自動採用）
