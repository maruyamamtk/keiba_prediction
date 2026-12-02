# 多重共線性と Permutation／Null Importance による特徴量選択（Issue #490・2026-12-02）

特徴量 644 列のうち、使われていない列や強く相関する列がノイズになっていないかを調べた。
列ごとに Permutation／Null Importance を出し、閾値を変えて列を減らした6案を A/B で比べた。

## 結論
1. **列を減らしても精度は上がらない。どの案も採用しない（列はいまのまま）。**
   6案とも NDCG@5 の3期間平均は base の −0.0017〜+0.0001 で、上回る案はない。直近の期間（2026-05〜11）ではどの案も base を下回る（−0.0008〜−0.0059）
2. **約540列を除いて約100列にしても、NDCG@5 は −0.0005 しか下がらない（`null_p50`）。**
   ただし直近の期間では −0.0023（base のシード間 SD 0.0012 の約2倍）で、AUC も下がる。列が大きく減る利点はあるが、精度が同等とは言い切れないので採用しない
3. ノイズの列が精度を下げている形跡はない。LightGBM は効かない列をほとんど使わないため、残しても害がない。
   #489 の「特徴量の情報量で頭打ち」と合わせると、**列を整理するより、新しい情報を足すほうが精度に効く**（#491・#492・#494）
4. 強相関（|r| > 0.95）は 73 ペア・43 グループ。グループごとに1列だけ残す案（64列減）も NDCG@5 −0.0003、AUC −0.0006 で採用しない
5. 推論パス: 推論は `X.reindex(columns=モデルの列名)` なので、列を減らしたモデルは追加の対応なしで動く（テストで確認）。
   **ただし `exclude_columns` に列を足すと、再学習前の現行モデルではその列が NaN になる**。将来、列を減らす場合は学習時だけ除く設定にするか、再学習とデプロイをセットにする

## 1. 方法（`scripts/feature_selection.py`）
- データ: `features.training_data` のキャッシュ（2026-11-30 取得・457,988行。#488・#489 と同じ）。特徴量は今の設定の 644 列
- パラメータ: 20260927 本番モデルの値で固定（チューニングなし）
- **列の選択は A/B の検証期間より前のデータだけで行った**。A/B の各期間（予測日 P）について、P の6か月前を予測日として重要度を出し（その時点の直前6か月を検証、それより前を学習）、その結果で除く列を決めた。
  同じ検証データで列を選んで評価すると結果が良く出すぎるため

| A/B の予測日（検証期間） | 列の選択に使った重要度の時点（その検証期間） |
|---|---|
| 2025-11-29（2025-05-28〜11-28） | 2025-05-29（2024-11-30〜2025-05-25） |
| 2026-05-29（2025-11-29〜2026-05-28） | 2025-11-29（2025-05-28〜11-28） |
| 2026-11-29（2026-05-27〜11-27） | 2026-05-29（2025-11-29〜2026-05-28） |

（2026-11-29 時点の重要度も記録用に出した: `results/importance_2026-11-29.csv`）

- `corr`: 学習に使う数値列（639列）について、6万行を抽出して Pearson 相関。|r| > 0.95 のペアと、ペアをつないだグループ
- `importance`（各時点）
  - 本物のモデル: 3シード（早期終了あり）。gain の平均
  - Permutation: 検証データ内で1列ずつ行を混ぜ、NDCG@5・AUC の低下を測る（5回 × 3モデルの平均、SD は5回の繰り返しのばらつき）。強相関グループはまとめて混ぜた値も出した（`group_permutation_*.csv`）
  - Null: レースの中でラベル（着順の重み）を混ぜて 20 回学習し（本物と同じラウンド数・検証データなし）、gain を本物と比べる。
    `null_frac_ge` = Null の gain が本物以上だった回の割合（1 なら、偶然にも毎回負ける）
- A/B: `scripts/ab_drop_features.py`（除く列を `@ファイル` で渡せるようにした）。3期間 × 6シード、主指標 NDCG@5。
  base は #488 の `drop_inference_const` 案（同じ 644 列）と6シードすべて完全に一致した

## 2. 列ごとの重要度
- gain は上位に集中している（2026-11-29 時点）: 上位10列で 82%、50列で 89%、100列で 92%。
  1位 `popularity_index` 37%、2位 `base_odds` 23%、3位 `jockey_expected_win_rate` 12%
- Null と比べて「偶然以上」の列（`null_frac_ge` < 0.5）は 90〜110 列。残りの約540列は、ラベルを混ぜた学習で出る gain と同じか小さい
- Permutation は、使われている列なら混ぜるとほぼ必ず少しは下がる（正の偏り）。「低下 > 0」は有用の証拠にならないため、繰り返しの SD との比較（`perm_le2sd`）も案にした
- まとめて混ぜると効くグループ: `jockey_expected_win_rate,jockey_index,popularity_index`（NDCG@5 −0.13）、`ema_idm_diff,mean_idm_diff`（−0.0025）、`ema_finish_time,mean_finish_time`（−0.0016）。
  強相関の列は1列ずつ混ぜると相方が代わりをするので、1列ずつの値は小さく出る
- 時点による選択の安定性（4時点の Jaccard 係数の平均）: `null_p50` 0.91 / `perm_le2sd` 0.71 / `corr95` 0.66 / `null_min` 0.56 / `unused` 0.50 / `perm_le0` 0.30。
  少しだけ除く案ほど、どの列が選ばれるかが時点で入れ替わる（境目の列は重要度が0に近く、ばらつきで決まる）
- 4時点すべてで一度も使われない列（27列）: 前・中団の不利 `front_disadvantage_1〜5` `mid_disadvantage_1〜5`、`horse_g1/g2/g3_te`、`blinker_first_flag` `blinker_off_flag`、
  `prev*_straight_bias_outer(most)`、`dirt_condition_inner`、`improvement_code_1`、`is_strong_bias_race`、`new_surface_flag` など。除いても精度は変わらない（`unused` 案）

## 3. 強相関（|r| > 0.95）
73 ペア・43 グループ・107 列（`results/corr_pairs.csv` `results/corr_groups.csv`）。主なもの:
- 同じ量の別表現: `idm_1` と `idm_zone_potential_1`（0.999）、`track_bias_prevN` と `idm_zone_correctionN`（0.998）、`jockey_index` と `jockey_expected_win_rate`（0.998）
- 過去走の平均と EMA: `mean_idm`/`ema_idm`、`mean_finish_time`/`ema_finish_time` など 14 組
- 前走のコーナー通過順: `avg_corner_prevN` `corner1〜4_prev_N` `gate_style_prevN`（6列 × 3走）
- 母馬の距離（平均・最小・最大）、騎手 TE（全体・コース種別・回り）

## 4. A/B
| 案 | 除く列 | 除いた列数（3期間） | 2025-06〜11 | 2025-12〜2026-05 | 2026-05〜11 | NDCG@5 3期間平均（SE） | AUC 平均 | Recall@5 平均 |
|---|---|---|---|---|---|---|---|---|
| `unused` | gain = 0 | 72 / 59 / 53 | +0.0009 | +0.0004 | −0.0014 | −0.0000（0.0007・11/18） | −0.0000 | −0.0005 |
| `perm_le0` | Permutation の低下 ≤ 0 | 133 / 122 / 158 | +0.0007 | +0.0004 | −0.0008 | +0.0001（0.0005・8/18） | −0.0000 | −0.0004 |
| `null_min` | 本物の gain ≤ Null の全回 | 256 / 273 / 259 | +0.0001 | +0.0001 | −0.0016 | −0.0004（0.0006・7/18） | +0.0001 | −0.0012 |
| `corr95` | 強相関グループで gain 最大以外 | 64 / 64 / 64 | −0.0010 | +0.0008 | −0.0008 | −0.0003（0.0006・9/18） | −0.0006 | −0.0006 |
| `perm_le2sd` | Permutation の低下 ≤ 2SD | 489 / 544 / 562 | +0.0004 | +0.0005 | −0.0059 | −0.0017（0.0021・7/18） | −0.0013 | −0.0019 |
| `null_p50` | 本物の gain ≤ Null の半分以上の回 | 536 / 543 / 538 | +0.0010 | −0.0002 | −0.0023 | −0.0005（0.0010・8/18） | −0.0005 | −0.0009 |

（base との差の6シード平均。SE は期間平均の標準誤差、括弧の分数は base を上回ったシード数。base の NDCG@5 は 0.6679 / 0.6673 / 0.6509、シード間 SD 0.0016 / 0.0014 / 0.0012）

- どの案も検証期間のばらつき（±0.003）の中で、base を上回らない
- 直近の期間（2026-05〜11）では6案ともマイナス。列を大きく減らす案（`perm_le2sd` 約80列・`null_p50` 約100列）ほど下がり幅が大きい
- 判断: **不採用**。精度が同等でも列を減らす利点（学習が速い・解釈しやすい）は小さく、減らすと直近で下がる傾向がある。
  列を減らしたい場合は、gain = 0 の列（`unused`）だけが安全（除いても精度は同じ）

## 5. 推論パス
- `LGBMBase._prepare_prediction_data` はモデルの列名で `reindex` するので、列を減らしたモデルに推論パス（training_data → entity_te_daily → full SQL）の全列の行列を渡しても同じ予測になる（`tests/test_feature_selection.py::test_model_with_fewer_columns_predicts_from_full_matrix`）
- 推論パス側で列がなくても、モデルが使わない列なら影響はない。SQL を変える必要はない
- 注意: 列を除く方法として `config/model_config.yaml` の `exclude_columns` を使うと、推論時の行列からも列が消える。デプロイが再学習より先になると、現行モデルが使う列が NaN になる
  （#496 の6列は NaN でも精度が同じことを確かめたうえで足した）。多くの列を除くときは、再学習とデプロイをセットにする

## 6. ファイル
- `scripts/feature_selection.py`: `corr` / `importance` / `arms`（閾値ごとの除く列のファイル）
- `results/corr_pairs.csv` `results/corr_groups.csv`: 強相関のペア・グループ
- `results/importance_<時点>.csv`: 列ごとの gain・Null の分布（平均・中央値・75/90%点・最大・`null_frac_ge`・`null_score`）・Permutation（NDCG@5・AUC の低下と SD）
- `results/importance_models_<時点>.csv`: 重要度を出した本物のモデルの精度と Null のラウンド数
- `results/group_permutation_<時点>.csv`: 強相関グループをまとめて混ぜたときの低下
- `results/ab_drop_<予測日>.csv` `results/ab_summary.csv`: A/B のシードごとの結果と集計

再実行:
```bash
export MODEL_META=<lgbm_ranker_multi_20260927.meta.json>
.venv/bin/python scripts/feature_selection.py corr <training_data.parquet> <out>
for ve in 2025-05-29 2025-11-29 2026-05-29 2026-11-29; do
  VALID_END=$ve SEEDS=1,2,3 N_NULL=20 N_REPEAT=5 .venv/bin/python scripts/feature_selection.py importance <training_data.parquet> <out>
done
# A/B（予測日:選択に使う時点）
for pair in 2025-11-29:2025-05-29 2026-05-29:2025-11-29 2026-11-29:2026-05-29; do
  ve=${pair%%:*}; sel=${pair##*:}; A=<out>/arms_$sel
  .venv/bin/python scripts/feature_selection.py arms <out> $sel
  VALID_END=$ve SEEDS=1,2,3,4,5,6 .venv/bin/python scripts/ab_drop_features.py <training_data.parquet> <ab_out> base \
    unused:@$A/unused.txt perm_le0:@$A/perm_le0.txt null_min:@$A/null_min.txt corr95:@$A/corr95.txt \
    perm_le2sd:@$A/perm_le2sd.txt null_p50:@$A/null_p50.txt
done
```
（importance は1時点約25分、A/B は1回の学習が約30秒で全体約1時間）
