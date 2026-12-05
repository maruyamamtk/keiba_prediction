# モデル間の予測の多様性とアンサンブル（Issue #493・2026-12-04〜05）

いまの LightGBM（LambdaRank）とは別のアルゴリズムのモデルを作り、予測がどれだけ違うか（レース内の順位相関）と、
混ぜると精度が上がるかを調べました。比べたのは CatBoost・線形モデル（ロジスティック回帰）・ニューラルネット（MLP）の3つです。
ブレンド（重み付き平均）とスタッキングを A/B し、良さそうな案は校正後の回収率も見ています。

## 結論
**アンサンブルは入れない。今の LightGBM 単体を続ける。**
CatBoost と混ぜると NDCG@5 は +0.001 上がるが、そのうち半分は LightGBM のシード平均でも得られる。
回収率は上がらず、本番に入れるには依存ライブラリの追加・推論と校正の作り直し・月次再学習の手順変更が要る。

| 案 | 内容 | NDCG@5（base との差・3期間） | 平均 | AUC 平均 | 回収率（固定グリッド・base との差） | 判断 |
|---|---|---|---|---|---|---|
| base | LightGBM 単体（現行） | — | — | — | —（112.4 / 110.4 / 115.7%） | 継続 |
| catboost | CatBoost 単体 | −0.0002 / +0.0023 / −0.0009 | +0.0004 | −0.0016 | — | 同等 |
| lgbm2 | LightGBM 2シードの平均（対照） | +0.0003 / +0.0010 / +0.0003 | +0.0005 | +0.0003 | −0.8pt | — |
| lgbm6 | LightGBM 6シードの平均（対照） | +0.0005 / +0.0017 / +0.0006 | +0.0009 | +0.0005 | −3.7pt | — |
| **eq_catboost** | LightGBM + CatBoost の等重み平均 | +0.0004 / +0.0025 / +0.0003 | **+0.0011** | +0.0009 | +0.9pt | 不採用（下記） |
| blend_catboost | LightGBM + CatBoost、重みは前後半の交差で決める | +0.0006 / +0.0027 / +0.0001 | +0.0011 | +0.0006 | +0.2pt | 不採用 |
| blend_linear / eq_linear | LightGBM + 線形 | −0.0008 / +0.0009 / −0.0003 など | 0.0000 / −0.0010 | 0.0000 | — | 不採用 |
| blend_mlp / eq_mlp | LightGBM + MLP | | −0.0003 / −0.0032 | 0.0000 / −0.0011 | — | 不採用 |
| blend_all | 4モデル、重みは交差で決める | +0.0000 / +0.0023 / −0.0004 | +0.0007 | +0.0006 | — | 不採用 |
| stack | 4モデルのスタッキング（小さい LambdaRank） | −0.0045 / −0.0031 / −0.0065 | −0.0047 | −0.0029 | — | 不採用 |

期間は検証の終わり 2025-11-29 / 2026-05-29 / 2026-11-29。精度は 6シード平均、いずれも「木の数を交差で選ぶ」評価（下記）。
対応差のシード間 SE は NDCG@5 で 0.0003〜0.0012（`results/crossfit/blend_summary.csv`）。

1. **予測の相関はモデルで違う**（レース内の Spearman・3期間平均）。LightGBM のシード違い 0.989 に対して、
   CatBoost 0.966、線形 0.954、MLP 0.925。多様性はあるが、精度は LightGBM と CatBoost だけが同じ水準で、
   線形は −0.001〜−0.008、MLP は −0.010〜−0.013 低い
2. **混ぜて効くのは CatBoost だけ。** 等重み平均で +0.0011。ただし 2026-05 の期間（+0.0025）が大半で、ほかの2期間は +0.0003〜0.0004。
   同じ2モデルの平均でも LightGBM のシード違い（lgbm2）で +0.0005、6シード平均（lgbm6）で +0.0009 あり、
   CatBoost の「多様性」による上乗せは lgbm2 比で +0.0006 程度。期間による動き（±0.003）より小さい
3. **重みを学習しても良くならない。** 交差で選んだ CatBoost の重みは半分ごと・シードごとに 0.0〜0.7 とばらつき（`results/crossfit/blend.csv`）、
   等重みと同じ精度。スタッキングは学習に使える検証データ（半分 = 約700〜800 レース）が少なく、
   LightGBM 2シードのスタッキング（stack_lgbm2）でも −0.005 で、スタッキング自体が悪い
4. **回収率は上がらない。** 等重み（eq_catboost）は固定グリッドで +0.9pt（+3.8 / −2.1 / +1.0pt、SE 2.7〜3.8pt）。
   本番の戦略パラメータでは期間ごとに −15〜+20pt と大きく振れる。校正後の Brier も全案 0.128〜0.136 で base と同じ

### 早期終了の点を検証期間で選ぶと単体モデルが楽観的になる
はじめ、各モデルの木の数をこれまでの A/B と同じく検証期間の NDCG@5（早期終了）で決めて比べたところ、
CatBoost 単体が LightGBM を3期間とも上回り（+0.0013 / +0.0026 / +0.0013）、一方で LightGBM のシード平均は単体より**下がった**（lgbm6 −0.0005）。
シードを平均して悪くなるのは不自然で、原因は「検証期間で一番良い点を選んだ単体の値」が楽観的になることだった
（平均したモデルの木の数は検証期間で選び直していないので、この楽観が乗らない）。CatBoost は打ち切りの待ち（200）が長く、候補が多いぶん楽観も大きい。

そこで木の数も前半・後半で交差させて選び（前半で最良の木の数を後半に、後半で最良のものを前半に使う・`ITER_SELECT=crossfit`）、
選ぶデータと評価するデータを分けた。この評価では CatBoost 単体は同等（+0.0004）、シード平均はプラス（lgbm6 +0.0009）になり、上の表はこちらの値。
検証期間で選んだ版の結果は `results/`（参考）、交差で選んだ版は `results/crossfit/` にある。

案と base の差だけを見る従来の A/B（#488〜#492）は、base と案が同じ選び方なので条件はそろっている。
ただし案が「モデルを平均する」ものだと、単体の base だけが楽観的になり不利になる点に注意（アンサンブル・シード平均の比較では交差で選ぶ）。

## 本番に入れる場合のコスト（LightGBM + CatBoost の等重み）
実測（`results/cost_*.json`・2026-11-29 期間・Apple Silicon 10コア）:

| | LightGBM | CatBoost | 線形 | MLP |
|---|---|---|---|---|
| 学習時間（1モデル） | 20〜40秒 | 100〜250秒 | 3〜16秒 | 7〜17秒 |
| 学習のピークメモリ | 6.9 GB | 6.5 GB | 6.6 GB | 6.8 GB |
| モデルファイル | 0.9 MB | 1.1 MB | 0.01 MB | 2.1 MB |
| 1日分（302頭）の推論 | 0.006秒 | 0.017秒 | 0.023秒 | 0.021秒 |

学習のピークメモリはどのモデルもデータの準備（特徴量行列の作成）で決まり、学習そのものの上乗せは 0.1 GB 以下。

- **月次再学習（ローカル）**: CatBoost の学習が1回 2〜4分増える。メモリは今と同じ。
  手順は、校正器（アイソトニック）を混ぜたスコアで当て直す → 戦略の再最適化 → ホールドアウト検証、のままでよいが、
  品質ゲート①（市場比 NDCG@5）もブレンド後のスコアで測るように変える
- **Cloud Run の推論（2CPU・4GiB）**: 推論時間は誤差。catboost のパッケージ（約90 MB）でイメージが大きくなり、
  import で常駐メモリが約 100 MB 増える（4GiB に対しては問題なし）
- **コードの変更**: `predict.py` で2つのモデルのスコアをレース内 z-score にして平均 → 校正、meta.json に2つのモデルのパス、
  `train.py`・`monthly_retrain.py`・`run_backtest.py`（校正後の確率を本番と揃える #417）を2モデル対応に。テスト・デプロイの確認も要る
- 精度の上乗せ（+0.001）に対して、これらの負担と、学習・推論の経路が2つになる運用の危険の方が大きい

同じ +0.001 前後が欲しいなら、**LightGBM のシード平均**（6シードで +0.0009）の方が依存ライブラリを増やさずに済む
（学習 6倍 = 2〜4分、推論・校正は同じ作り）。ただしこれも回収率は上がっておらず（−3.7pt）、今は入れない。

## 方法（`scripts/model_diversity.py`）
- データ: `features.training_data` を `src.models.train.fetch_training_data`（着順・走破タイムを raw.race_results から JOIN）で取得（2026-12-05 時点、458,398 行）。
  #488〜#492 のキャッシュ（457,988 行）で一度回した結果と、精度・相関・ブレンドの表が小数4桁まですべて一致した（2025-11-29 の LightGBM seed1: NDCG@5 0.66778・154 ラウンド）。
  増えた行は検証期間（〜2026-11-29）より後の日付
- 学習期間・検証期間（6ヶ月）・特徴量は本番の学習と同じ（`split_train_valid_predict`・`build_feature_matrix`・`exclude_columns`）。3期間 × 6シード
- モデル
  - **lgbm**: 20260927 本番モデルのパラメータ固定、JRA 賞金ウェイトの LambdaRank（#492 の base と同じ）
  - **catboost**: `CatBoostRanker`、QueryRMSE・JRA 賞金ウェイトをラベル、深さ 6・学習率 0.15・カテゴリ列は CatBoost の扱い。
    YetiRank も試したが 800 ラウンドで同等の精度（0.6494 vs 0.6500）で 1.6 倍遅い。チューニングはしていない
  - **linear**: ロジスティック回帰（3着内）。数値列をレース内 z-score（±4 で切る・欠損は 0 = レース平均）＋頭数。
    C は 2025-11-29 の期間で {0.005, 0.05, 0.5} から選んだ（差はほぼない）。乱数を使わないのでシードによらず同じ予測
  - **mlp**: sklearn の MLPClassifier（256-64、学習データのランダム 10% で早期終了）、入力は線形と同じ。6〜7 エポックで止まる
- 相関（`corr`）: 検証期間のレース内 Spearman のレース平均（3頭未満は除く）。参照値として同じモデルのシード違い（次のシード）との相関も出す
- アンサンブル（`blend`）: 各モデルのスコアをレース内 z-score にしてから混ぜる
  - eq_*: 等重み。blend_*: LightGBM 側の重みを 0.3〜1.0（0.05 刻み）から、blend_all は合計 1 の 0.1 刻み（LightGBM ≥ 0.3）から、
    検証期間の前半で NDCG@5 最大のものを後半に、後半で最大のものを前半に使う
  - stack: 各モデルの z とレース内順位の割合・頭数を入力にした小さい LambdaRank（葉 7・200 ラウンド固定）を前後半の交差で学習
  - 対照: lgbm2（seed s と s+1 の平均）、lgbm6（6シードの平均。全シードで同じ値）、stack_lgbm2（LightGBM 2シードのスタッキング）
  - AUC は混ぜた z-score で計算する（base も z-score。NDCG は変わらない）
- 回収率: #492 の `label_objective_ab.py backtest` をそのまま使う（検証期間の前後半で交差させた本番と同じ校正 → `select_bets_for_race`、
  本番の戦略パラメータと固定グリッド9点、同じシード・同じ戦略の base との対応差）。対象は base・lgbm2・lgbm6・eq_catboost・blend_catboost
- コスト（`cost`）: 1モデルの学習時間・プロセスのピーク RSS・モデルファイル・検証期間の最終日（302頭）の推論時間。モデルごとに別プロセス
- 注意点
  - 検証期間は早期終了（の打ち切り）・重み・校正に使っている（いずれも前後半の交差）。打ち切りの上限（最良 + 200 ラウンド）は検証期間全体で決まるので、わずかに情報が入る
  - 回収率のシード間 SE は 2〜5pt、期間をまたいだぶれ（市場の当たり外れ）はさらに大きい。base の回収率は #492 の値と違う
    （木の数を交差で選んだモデル・z-score を校正にかけているため）

## 再現
```bash
C=~/.cache/keiba_prediction/md493; TD=$C/training_data.parquet
export MODEL_META=$C/lgbm_ranker_multi_20260927.meta.json SEEDS=1,2,3,4,5,6
# training_data: src.models.train.fetch_training_data の結果を parquet に保存。市場データは #492 と同じ
.venv/bin/python scripts/label_objective_ab.py fetch $C/md
for ve in 2025-11-29 2026-05-29 2026-11-29; do
  VALID_END=$ve .venv/bin/python scripts/model_diversity.py train $TD $C/md lgbm linear mlp catboost   # 1期間 約20分
  # 木の数を交差で選ぶ版（linear・mlp は検証期間を使わないので md の予測と ab_*.csv の行をコピーしておく）
  ITER_SELECT=crossfit VALID_END=$ve .venv/bin/python scripts/model_diversity.py train $TD $C/md_cf lgbm catboost
done
ln -sfn $C/md/market $C/md_cf/market
for d in md md_cf; do
  .venv/bin/python scripts/model_diversity.py corr $C/$d
  .venv/bin/python scripts/model_diversity.py blend $C/$d    # bt/preds/ に案ごとの予測も書き出す
done
# 回収率: md_cf/bt/preds から base lgbm2 lgbm6 eq_catboost blend_catboost を別フォルダ（＋market）にリンクして
WORKERS=6 .venv/bin/python scripts/label_objective_ab.py backtest $C/bt_sel   # 90件・約40分
for m in lgbm catboost linear mlp; do
  VALID_END=2026-11-29 .venv/bin/python scripts/model_diversity.py cost $TD $C/md $m
done
```
CatBoost が必要（`.venv/bin/pip install catboost`。分析用で本番の requirements.txt には入れていない）。
