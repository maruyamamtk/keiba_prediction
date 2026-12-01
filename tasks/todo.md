# Issue #488: Adversarial Validation（学習・検証・推論時の分布のずれ・2026-12-01）

データ: features.training_data のキャッシュ（2026-11-30 取得・457,988行・A/B の base と同じ）。特徴量は本番モデルと同じ列（build_feature_matrix）。
- [x] scripts/adversarial_validation.py（開催日単位 GroupKFold・OOF AUC・gain/SHAP・KS・欠損率差）
  - レース単位で分けると馬場差（日・場で1つの値）から日付を覚えて AUC≈1.0 になったため、開催日単位に変更
- [x] 3期間 × (学習全体 vs 検証 / 前年同期 vs 検証): AUC 0.989〜0.996 / 0.982〜0.990。期間による差はない
- [x] 前年同期の推移（2017〜2026）: 0.967〜1.000。毎回の最上位は馬場差（turf_bias/dirt_bias）
- [x] 原因の分類: KAA ロード漏れ（#495）・母馬成績の左打ち切り・馬場の高速化（本当の変化）・季節・京都改修
- [x] 推論時: 本番 pred_score と training_data のスコアの本命一致 99.3%。推論パスで6列が定数（#496、精度影響なし）
- [x] 除外案の A/B（5案 × 3期間 × 6シード）: NDCG@5 3期間平均 −0.0004〜+0.0006 → 除外は不採用
  - 2026-05〜11 は base のシードの偏り（SD 0.0025、早期終了が早いシード）でどの案もプラスに出る → 適性 A/B の反転もこれ
- [x] レポート docs/adversarial_validation/README.md、別 Issue #495（KAA ロード漏れ）・#496（推論パスの定数列）

# Issue #478: raw.horse_master に2023年以前のUKCが欠けている（2026-11-30）→ PR #487 マージ

原因: 2016〜2023年と2025年の UKC は一度もロードされていなかった（load_history は2024・2026年のみ。GCS Jrdb/ は2026年分30件だけ）。
副次: TE の元表 temp_te_history_base が horse_master と INNER JOIN しており、騎手・調教師TEも欠けた出走を除いて計算されていた。

- [x] scripts/backfill_horse_master.py（ない馬だけ INSERT → raw.pedigree 再構築 → 年別欠損率）＋テスト7件
- [x] バックフィル実行: 24,330頭 INSERT（34,613→58,943頭）。全年の欠損 0.0%・重複0・既存行の変化0
- [x] A/B（3期間×3シード・20260927パラメータ固定）: NDCG@5 −0.0001（SE 0.0012・3/9勝）→ 同等。データ修正として採用
- [x] 旧モデルに新TEを入れても 09-28〜11-29 で NDCG@5 0.6584→0.6591・本命一致98.7% → 本番影響なし
- [x] /issue-review 要修正なし → マージ。ab478_* テーブル削除済み
- 残: raw.horse_master_backup_issue478 / raw.pedigree_backup_issue478 は次回 retrain 反映後に削除

# Issue #471: 人気馬・少頭数本命の過大評価（校正の見直し・2026-11-29）

- [x] 原因: 校正前のアイソトニックは10頭以下の本命も正しい（+0.2pt）。少頭数では校正値の合計が平均2.85で、
      比例配分で3に戻すときに本命まで押し上げていた（−3.9pt）
- [x] 案の比較（モデル20260927・05-02〜11-28・レース50/50分割×20回）: 頭数帯別校正は Brier 悪化、市場ブレンド・順位補正は同等。
      ロジットシフト再正規化を採用（10頭以下の本命 −3.9→−1.8pt / 1番人気 −1.0→−0.7pt / LogLoss 0.4232→0.4221 / 順位不変）
- [x] 実装: 校正器に renorm="logit"。キーのない既存モデルは比例配分のまま（本番は次回retrainから切替）
- [x] バックテスト（ホールドアウト 07-31〜11-28）: 本番パラメータ固定 109.8→113.9% / 再最適化 140.3→100.0%（最適化のぶれ）/
      同じ108組で対応比較 平均+3.6pt・中央値−0.9pt・48勝 → 回収率は同等
- [x] 7頭以下（複勝2着まで）: 2025年以降 11/5621レース。min_prob×N/18 で実質買わないため対応なし
- [x] PR #486 マージ（レビュー要修正なし）。本番反映は次回retrainから（コードのデプロイだけでは確率は変わらない）

# Issue #469: 過去走の欠損を中央値で埋めない（2026-11-29）→ 不採用・close

#330 の目的: 同一レース内の相対評価で NULL 馬の情報が欠けるのを防ぐ（TE 低頻度マスク・デビュー馬など）。
予測SQL（generate_predict_query）は feature_query_raw.sql の補完部分をそのまま使うため、学習と予測の定義は自動的に揃う。

- [x] 補完256列のうち馬の過去走由来118列を対象にした（騎手/調教師/種牡馬/母馬TE・母馬実績・調教・コースは補完を残す）
- [x] 4案を同時生成: base / nofill / count（+past_race_count）/ nofill_count。対象外の列の差分0
- [x] 3シード A/B と出走歴別の校正ズレ（検証の前半で校正、後半で評価）
  - nofill: NDCG@5 −0.0036 / AUC −0.0011。count: 精度は同等で gain≈0。ズレは base でも全区分 ±1pt 以内（0走は n=20）で、どの案でも 0.1pt 程度しか変わらない
- [x] 結果を Issue にコメントして close（not planned）。PR なし。ab469_* テーブルは削除済み
- 誤差分析の 1〜2走 −1.8pt は今回の検証では再現しなかった → 期間や校正時期の影響と考えられる。本番で続くなら #471（区分別校正）で扱う

# モデル改善: 誤差分析（2026-11-29・本番モデル 20260927）

- [x] HTMLをリポジトリへ: reports/model_report_20260927.html（生成 scripts/build_model_report.py、入力 reports/feature_shap_20260927.csv + reports/error_analysis_20260927.json）
- [x] 誤差分析 scripts/analyze_errors.py（テスト 2026-05-02〜09-22、1221レース・16,832頭、取消127頭除外）
  - [x] 全体: モデル NDCG@3 0.541 / 市場(想定オッズ) 0.530 / 確定オッズ 0.552
  - [x] 校正表・頭数別の本命校正・ワーストTop20・外れの共通点・セグメント別・特徴量値域ごとの残差
- [x] 結果をHTMLに追加・公開（同じアーティファクトURL）

## 分析で分かったこと → 次の候補
1. 過去走が少ない馬を過大評価（1〜2走 −1.8pt / 0走 −3.4pt）。原因: 254列をレース内中央値で補完（#330）→ NaNのまま or キャリア数特徴量
2. 想定→確定で人気が上がった馬を過小評価（+6.6pt, z=10）→ 10時オッズ/当日オッズ比で発走前の2段目補正
3. race_class: グレードコード5（特別戦）を 'Listed' に変換するパーサー不具合 → クラス情報が302レース(25%)で消失
4. 人気馬・少頭数本命の過大評価（10頭以下の本命 予測75%→実際69%）→ 頭数別/人気帯別校正・市場ブレンド
5. evaluate_predictions が着順0（取消）を3着以内扱い（Recall@3 0.4996→0.5137）
6. upside_rate も着順0を計算に含む（前回確認）
- [x] 起票: 1→#469 / 3→#470 / 4→#471 / 5→#472（k=5 の提案も #472 に記載）。開発は未着手
- 2（オッズ）の調査: 10時オッズは2016〜ほぼ全行、発走約4分前オッズは購入処理の上書きで2026-04〜約2,000レース分が daily_odds に残っている。
  ロジスティック2段目補正の試算（テスト後半）: 10時 AUC +0.006・NDCG@3 +0.0015 / 4分前 +0.007・+0.0015 / 確定オッズ +0.013・+0.017。
  → 確定オッズの効果の大半は締切直前の票で、購入時点では使えない。費用対効果は小さい
- 次: Adversarial Validation（計画書の2本目）

# 並行作業（worktree・2026-09-27 #458/#460）

- worktree: ../keiba_prediction-worktrees/issue-458（feature/issue-458-stale-ky-values）/ issue-460（feature/issue-460-predict-query-cte）
- [x] #460 → PR #462（2段目は失敗ではなく未到達＝翌日分の entity_te_daily が未生成。ブロック外参照 CTE 11個を移動、学習SQLの値は不変、dry run 通過）
  - 後続: 2段目の horse_*_te_diff_avg / *_rank_avg 24列が training_data と相関0.7程度（predict_te.sql の近似差）
- [x] #458 → PR #461（6列 517,624行バックフィル、対象外列の差分0。backup: raw.horse_results_backup_issue458、features.ab_{old,new}_issue458）
- [x] #458 A/B: NDCG@3 +0.0015（3シードすべてプラス）/ Recall@3 +0.0011 / AUC +0.0001 → 採用。PR にコメント済み
- [x] #461/#462 マージ、#458 close
- [x] #463 起票 → PR #464 マージ（予測SQLの馬TE・TE_diff を学習SQLと同じ定義に。24列 相関0.47〜0.89 → 1.0）
  - 判明: 2026-09-27 の entity_te_daily は #458 バックフィル前のデータで作られていた（騎手・調教師TEがズレ）。明日以降は解消
  - 判明: 1日分なら full SQL と2段目の処理時間・スキャン量はほぼ同じ
- [x] monthly_retrain.py --skip-deploy → 品質ゲート①不合格（test NDCG@3 0.5390 < 0.54）。同じ期間で本番 20260908 は 0.5404 で同等。不合格モデルは gs://…/lgbm_ranker_multi_rejected/20260927/ に退避
- [x] 9/27 06:00 に旧パーサーで取り込まれた KYF260927・SEC260926 を再バックフィル（KYF列/blinker 620行・horse_weight_diff 313行、対象外列の差分0。スナップショット raw.horse_results_backup_20260927）
- [ ] 本番反映: ユーザーが全レース終了後（19:55以降）に retrain-and-deploy を手動実行
- [ ] 反映後: 翌開催日の取り込みで新パーサー値を確認 → backup 表（horse_results_backup_{issue441,issue452,issue458,20260927} / race_results_backup_issue450 / horse_master_backup_issue449 / pedigree_backup_issue449）と features.ab_{old,new}_issue458、GCS rejected/20260927 を削除

# 並行作業（worktree・2026-09-26〜27）

- [x] #450 → PR #456 マージ（horse_weight_diff の NULL 率 41.5%→9.9%、全期間バックフィル済み）
- [x] #445 → PR #459 マージ（ブリンカー9列。A/B NDCG@3 +0.0013・3シードすべてプラス。gain は約0.05% と小さく根拠は弱い）
- [x] #442 / #443 / #444 / #455 → A/B の差がぶれ（±0.003）の範囲内のため不採用。結果を Issue にコメント。ブランチは push 済み・PR なし
- 起票: #458（古い行の誤値）/ #460（generate_predict_query で CTE 未定義）
- 残: #455 の除外理由のコメント更新、#325（raw.pedigree の再構築が必要なため単独で）、本番反映（#452+#445+#450 をまとめて Cloud Run 再デプロイ + 再学習）、BQ の ab_* / training_data_issue* / backup 表の削除、worktree の削除

# Issue #452: KYF パーサーの文字位置ズレ修正（2026-09-26）

仕様（kyi_doc.txt 第11版）のバイト位置 → UTF-8 文字位置は、全角フィールド（馬名36B/騎手名12B/調教師名12B/所属4B/馬主名40B）の
手前までの圧縮量を引いて計算。実データ（KYF250113 1行目）で全フィールドが仕様どおりに並ぶことを確認済み。
Issue の表（67〜152）に加え、後半もズレていた: 枠番(251→291)・印7種(286→294)・芝ダ適性(293→301)・位置指数(342→341)・
道中/後3F/ゴール順位差内外・展開記号(各+1ズレ)・確定馬体重(373→364)・性別(363→371)・馬主名(379→372)。
bracket_number（特徴量で使用）は BQ で 0 が 42万行＝前走レースキー先頭を読んでいた。

- [x] parse_kyf_line を仕様位置に修正（improvement / rotation も取得）
- [x] テスト: 実データ2行（2025/2017）で全フィールドを固定。旧パーサーでは6件失敗
- [x] 全ローカル KY 999,430行で値域チェック（枠1〜8・性別1〜3・脚質0〜4）。枠番は JRA 枠番ルール違反0（race_results に枠番列なし）。全角欄に半角混じりの8行は既知の制約
- [x] scripts/backfill_kyf_columns.py → 2025-01（3,620行）→ 全期間 517,317行 UPDATE、対象外列の差分0。バックアップ raw.horse_results_backup_issue452
  - 副次効果: #290 前にロードされた旧オッズ誤値（例 9.814→19.8）も正しくなった
- [x] training_data 再生成（451,325行）・A/B（3シード平均 NDCG@3 +0.0010 / Recall@3 +0.0003 / AUC +0.0004）
- [x] 後続: gain=0 除外列（running_style/improvement/bracket_number/stable_index）再評価 → Issue #455
- [x] compare_features.py: NDCG@3 -0.0054 / AUC +0.0017 / Recall@3 -0.0072。既存モデル自体が新データで +0.0025 伸びたことと compare 固有の条件差による（#451 でも -0.003）
- [x] PR #457・/issue-review（要修正なし）・マージ（2026-09-26）。後続 #455（除外列再評価）/ #458（古い行の誤値）
- 残: Cloud Run 再デプロイ + 再学習をセットで実施（10/5 月次再学習前）、再デプロイまでの取り込み分の再バックフィル、backup/ab 表の削除

# Issue #441: KYF ブリンカー読み取り位置の修正（2026-09-26）

JRDB KYI仕様でブリンカーはバイト171（1:初装着, 2:再装着, 3:ブリンカ）→ 馬名36バイト=18文字のため UTF-8 文字位置152（騎手名の直前）。
blinker は feature_query_raw.sql で gain=0 除外（#296）のため training_data・モデルには影響なし。

- [x] 仕様書（kyi_doc.txt）と実データで位置152を確認
- [x] `parse_kyf_line` を `line[152:153]` に修正（空白は None）
- [x] 隣接フィールド監査 → 文字位置67〜152 がほぼ全てズレ（人気指数・調教指数・激走指数等の使用中特徴量を含む）→ Issue #452
- [x] テスト: 実データ行で 1/2/3/空白 + 他フィールド非回帰
- [x] `scripts/backfill_blinker.py`（blinker 列のみ UPDATE・バックアップ突合）。欠落24日分（2026-04-11〜06-28）の KYF を JRDB から取得
- [x] 段階実施: 2025-01 → 3,620行 UPDATE・突合差分0
- [x] /issue-review 指摘: KYG 取り込み日・部分KYFの取りこぼし → KYF/KYG/KYH をレース網羅で判定に修正（全期間 dry-run 517,317行＝全行−race_info未登録28行）
- [x] PR #453 マージ（2026-09-26、Refs #441 のため Issue は OPEN のまま）
- [ ] 全期間バックフィル → 年別分布確認（Issue #454 に分離）
- [ ] 翌開催日の日次パイプラインで blinker 取り込み確認（Cloud Run 再デプロイ後）

# Issue #449: raw.horse_master の horse_id 重複解消（2026-09-26）

原因: 重複ペアの created_at が同一マイクロ秒/1秒以内 → ロードの並行実行で (a) 一時テーブル名(秒単位)が衝突し同じ行を2回 MERGE、(b) 同一馬を含む別ファイルの MERGE が同時に NOT MATCHED で INSERT。UKC ファイル内重複はなし。
注: age_segment_* の非決定性は row_number() の idm タイが原因で、重複解消では直らない（Issue記述を訂正）。

- [x] load_to_bq: 一時テーブル名を uuid で一意化（USING 重複排除は原因に効かず他テーブルの挙動を変えるため不採用）
- [x] 特徴量SQL（feature_query_raw / te_daily / predict_te）の horse_master JOIN を1馬1行に
- [x] raw.horse_master をバックアップ → 重複解消（最新 data_date を残す）→ 検証、pedigree 再構築
- [x] 旧SQL×旧データ vs 新SQL×新データ の列突合（行数=ユニークキー数、非重複キーの変化の説明）
- [x] 同期間 A/B 学習で精度比較
- [x] PR #451・/issue-review（要修正なし）・マージ（2026-09-26）。結果: training_data 451,325行・重複0、A/B NDCG@3 +0.0022
- 残: Cloud Run 再デプロイ、バックアップ表 raw.horse_master_backup_issue449 / raw.pedigree_backup_issue449、ab_*_issue449 表の削除

# Issue #446: corner_position_1〜4 の実装（2026-09-26）

方針: パーサーに独立ブロックで追加し、既存行は **corner_position_1〜4 の列だけを UPDATE** してバックフィルする。
全列を上書きする MERGE での再ロードは行わず、既存の正常な列が構造上変わらないようにする。

- [x] 実データ（SEC250210/SEC170805）で仕様書のバイト位置 309/311/313/315 → UTF-8 位置 237/239/241/243(+o) を確認
- [x] `jrdb_parser.parse_sec_line` に corner_position_1〜4 を追加（"00"・空白は NULL）
- [x] テスト: 新規フィールド + 既存フィールドの非回帰（実データ2行の全フィールドを固定）
- [x] 全ローカルSEC 494,553行で新旧パーサーの出力が corner 以外すべて一致
- [x] `scripts/backfill_corner_positions.py`: 一時テーブル → corner 列のみ UPDATE、バックアップと突合検証
- [x] 欠落22日分（2026-04-11〜06-21）の SEC を JRDB からローカル取得
- [x] 段階実施: バックアップ → 2025-01 → 突合(差分0) → 全期間 517,002行 → 突合(差分0)
- [x] training_data 再生成で行数 454,133→457,597 に増加 → 原因: temp_gate_style_te が非空化し horse_master 重複行と掛け合わせ → qualify で1キー1行に修正し 454,133 行に復帰
- [x] 旧SQL+旧データ vs 新SQL+新データの列突合: 変化はコーナー依存36列のみ（他は age_segment_* の既存の非決定性、rank のULPレベルのタイ反転のみ）
- [x] compare_features でモデル精度比較（同等）＋同期間A/B（3シード平均 NDCG@3 +0.0020 / AUC +0.0010、採用）
- [x] PR #448 作成・/issue-review（要修正なし）・マージ（2026-09-26）

フォローアップ: バックアップ表は削除済み。派生Issue #449（horse_master重複）/ #450（horse_weight_diff「- 2」NULL）を起票


# 馬場状態(良/稍重/重/不良)特徴量の拡張

計画詳細: `/Users/michika_maruyama/.claude/plans/spicy-painting-emerson.md`（承認済み, 2026-09-26）

## 事前調査（完了）
- [x] 当日の馬場状態データがリークしていないか調査 → リーク無し（確定値は過去走のみ、対象レースは前日予報値のみ使用）
- [x] 既存の馬場状態関連特徴量の実装状況調査 → `condition_top1/2/3_finish_rate`実装済み、血統×馬場状態・脚質×馬場状態は未実装
- [x] KAA(venue_info)当日ロードタイミングの検証 → 完了保証なしと判明（Issue Aの動機）

## Issue A: KAA当日ロードの鮮度チェック（[#437](https://github.com/maruyamamtk/keiba_prediction/issues/437)、[PR #439](https://github.com/maruyamamtk/keiba_prediction/pull/439)でマージ済み）✅
- [x] GitHub Issue作成
- [x] `feature/issue-437-kaa-freshness-check` ブランチ作成
- [x] `src/models/predict.py` に `check_track_condition_freshness()` 追加
- [x] `src/automation/api/app.py` の `_run_predict` にチェック呼び出し＋LINE通知組み込み
- [x] `tests/test_predict.py`・`tests/test_app_predict.py`・`tests/test_line_notify.py` にテスト追加
- [x] テスト実行・PR作成・セルフレビュー2回（`/code-review high`）・指摘対応・マージ（2026-09-26）

## Issue B: 馬場状態の交互作用特徴量（[#438](https://github.com/maruyamamtk/keiba_prediction/issues/438)、Issue Aマージ後に着手）
- [x] GitHub Issue作成
- [ ] `feature/issue-438-track-condition-features` ブランチ作成
- [ ] B-1: `sire_track_condition_te` / `broodmare_sire_track_condition_te` CTE追加（track_conditionコード体系の整合性を要確認）
- [ ] B-2: `gate_style_track_condition_te` CTE追加
- [ ] B-3: `track_condition_expected` 列追加＋`config/model_config.yaml`の`categorical_columns`更新（死んだ`"track_condition"`エントリ整理も検討）
- [ ] NULL補完パターン（`temp_null_fill_med`/`temp_null_filled`）へ追加列を反映
- [ ] `tests/test_features.py` に `TestTrackConditionInteractionFeature` 追加
- [ ] `/check-leak` スキルでリーク検証
- [ ] `scripts/compare_features.py`（または`/model-compare`）でモデル精度比較
- [ ] 比較結果を見て`track_condition_expected`の採否判断
- [ ] `ML_FEATURE.md` 更新
- [ ] PR作成・自己レビュー・マージ

## レビューセクション（完了後に記入）

### Issue A（PR #439, 2026-09-26マージ）
- 実装: `check_track_condition_freshness()`（raw.venue_infoを直接クエリし当日分の馬場状態予報欠損を検知）＋`_run_predict`への統合（欠損率30%超でLINE通知、予測処理自体は継続）。
- `_send_line`の重複実装を`src/utils/line_notify.py`の`send_notification()`に共通化。
- `/code-review high`を2回実施し、以下を修正:
  1. 鮮度チェック呼び出しの例外未捕捉（予測保存全体を巻き込む不具合）→ try/exceptで保護
  2. race_dateにNaT混入時のTypeError → 修正
  3. course_typeが想定外値の場合にturf扱いされる検知漏れ → 安全側（欠損扱い）に修正
  4. 過去日付のon-demand/バックテスト実行での誤アラート → 対象日が全て過去なら鮮度チェック自体をスキップ
  5. venue_infoクエリのvenue_code絞り込み漏れ → 追加
- 見送った指摘: QUALIFY ROW_NUMBER()デデュープロジックのSQL/Python間共通化、鮮度チェックの非同期化（いずれも過剰実装と判断）。
- CI `claude-review`は失敗しているが、GitHub App未インストールという既存インフラ問題（過去マージ済みPR #434でも同じ失敗）であり本PRの内容とは無関係と確認済み。
- テスト: `tests/test_predict.py`・`tests/test_app_predict.py`・`tests/test_line_notify.py`・`tests/test_predict_daily_endpoint.py` 全62件パス。

---

# 直接対戦・大敗補正・ブリンカー特徴量（2026-09-26 計画）

発端: シリウスS(09264811)でルシュヴァルドールが2着 → 現行モデルは16頭中12位・複勝率7.4%。
直近5走 IDM: -49(カノープスS 14着/15.3秒差) / 68 / NULL(プロキオンS G2 3着) / 56 / 46 → mean_idm≈30 vs max_idm=68。

## 調査で判明した前提データの問題
- `race_results.idm` が 2026-01/02 のみ約40%欠損（例年3.7%）→ #440
- `horse_results.blinker` が全件 NULL/'-'。パーサーが `line[131]` を読んでいるが正しくは `line[152]`（値 ' '/1/2/3）→ #441

## 実行順序（#438 完了後）
- [ ] #440 idm欠損の原因調査・再ロード（特徴量Issueの前提）
- [ ] #441 KYFブリンカー位置修正 → horse_results バックフィル（時間がかかるので早めに開始）
- [ ] #442 ② 大敗外れ値に頑健なIDM集約（最も軽量・今回の事例に直結）
- [ ] #443 ② メンバーレベル補正（過去10走抽出CTEを共通化）
- [ ] #444 ① 直接対戦成績（#443の共通CTEを利用・BQコスト確認）
- [ ] #445 ③ ブリンカー特徴量（#441完了後）
- [ ] 全マージ後: training_data 再生成 → retrain-and-deploy（校正→バックテスト→戦略再最適化→deploy）

## 設計判断
- 各Issueで個別に /model-compare を実施し採否判断（まとめて入れると寄与が分離できない）
- ルシュヴァルドールの事例は確認用。採否は全体指標＋セグメント評価で判断（単一事例への過学習を避ける）
- `winner_time_diff` は1着馬で2着との差（正値）が入る → 1着=0扱い
- h2hの「相手IDM」は今回レースの発走前IDM（horse_results.idm）を使用

## #440 実装（PR #447 でマージ済み・2026-09-26）✅
- [x] 速報版SECの判定を中身（IDM NULL率20%超）で行う `is_preliminary_sec_file`（jrdb_downloader）
- [x] ダウンローダーは既存でも速報版SECなら取り直す（退避→置換、失敗時復元）
- [x] `src/automation/data/result_integrity.py`: BQでの欠損検知（IDM NULL率・成績行なし）＋再取得→GCS→BQ再ロード→再検査
- [x] `scripts/refetch_sec.py`: 日付指定/自動検知のバックフィル
- [x] 日次パイプライン `repair_results` ステップ（7〜35日前、1回あたり最大5日）
- [x] 実データ修正: 2026-01/02 の8開催日＋ローカルの 2026-04-04/05（速報版残留を新たに発見）。全期間再検査で残り0件
- [x] テスト 186 passed、/code-review 9ラウンド（最終 medium で指摘なし）

### レビュー
- 当初は取得日時で速報版を推測したが、レビューで穴が次々に見つかり、中身判定に設計変更（tasks/lessons.md に記録）
- 未反映: 本番 Cloud Run へのデプロイ（`/deploy`）がまだ。デプロイまで `repair_results` とダウンローダーの中身判定は本番で動かない
- 未修正（JRDB側）: 2024-08-25 新潟12R（確定版にも無い）、2019-06-15（NULL率19%・403で取得不可）
- 見送った指摘: Cloud Run の target_date が UTC 基準（既存挙動）、再取得後も不完全な日は success 扱い（設計判断）

## 2026-09-27 retrain-and-deploy（#452/#445/#450/#458/#460/#463/#465 本番反映）
- [x] 1. pedigree再構築 + training_data 全件再生成（--truncate）→ 行数・年次分布確認
- [x] 2. ローカル学習（--tune --test-days 150 --calibration-days 90）→ NDCG@3/AUC/Recall@3
- [x] 3. GCS アップロード確認
- [x] 3.5 test期間で戦略再最適化 → ホールドアウトで run_backtest 検証
- [x] 4. build_and_push → deploy_cloud_run → setup_scheduler（20時以降）
- [x] 5. verify_deployment

### レビュー（2026-09-28 完了）
- training_data: 451,555行 / 673列、年次分布一貫・重複0
- モデル 20260927: test(2026-05-02〜09-22) NDCG@3 0.5416 / AUC 0.8014 / Recall@3 0.4996（本番20260908の同期間0.5404と同等以上）
- 戦略: 下限なし最適化(274%)はホールドアウト42.2%/DD133.9%で過剰適合 → --min-prob-threshold-floor 0.1 版を採用
  ホールドアウト(07-31〜09-22): 166.6% / 的中15.7% / DD13.6% / 230件（旧設定 154.8%/16.7%/26.0%）
- Cloud Run: keiba-pipeline-00108-4m5（100%）、verify_deployment 全OK
- 未コミット: config/strategy_config.yaml

# Issue #470: race_class のグレードコード5（特別戦）誤変換（2026-11-29）

実データ（ローカル BAA 1,112ファイル）: グレード 5 は 条件05/10/16/OP の特別戦、6 が OP のみ（=リステッド）、4 は重賞（非G）5件。
SCHEMA.md §4.14 も 1/2/3=G1〜G3, 4=重賞, 5=特別, 6=リステッド。

- [x] パーサー BAA: race_class = G1/G2/G3（1〜3）/ Listed（6）/ Open（条件OP）/ 条件コード。新列 grade_code（生コード）・is_special_race（グレード欄が空でない）
- [x] パーサー SEC: grade の 5→Listed を 6→Listed に（5 は None）
- [x] raw.race_info に grade_code / is_special_race 列を追加（create_tables.py も）
- [x] SQL: best_grade_achieved の ('OP','L') → ('Open','Listed')（パーサーの値と一致していなかった）、is_special_race を特徴量に追加
- [x] テスト（パーサー・SQL）
- [x] scripts/backfill_race_class.py: BAA/BAB/BAC 再パース → race_class/grade_code/is_special_race のみ UPDATE、race_results.grade も更新、対象外列差分0を検証
- [x] A/B（旧=バックアップ表×main SQL / 新=バックフィル後×新SQL、3シード）
- [x] PR → /issue-review → マージ

## レビュー（#470・PR #485 マージ済）
- バックフィル: race_info 37,733レース / race_results 524,824行。対象外列の差分0、Listed に条件戦0、クラス≠条件コード0
- 2026-04-11〜08-30 の BAA（42日）は GCS/ローカルになく JRDB から再取得（downloaded_files/Baa）
- A/B（3シード）: NDCG@5 −0.0002 / Recall@5 +0.0006 / NDCG@3 +0.0001 / AUC +0.0006 → 同等。is_special_race は gain≈0 で特徴量に不採用（raw 列のみ）
- best_grade_achieved の ('OP','L') 不一致も修正（文字列列で学習には未使用）
- 未了: Cloud Run 再デプロイは retrain-and-deploy とセット → デプロイ後にバックアップを消して 2026-11-30〜 を再バックフィル
