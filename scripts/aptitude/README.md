# 適性クラスタリング（#473〜#476）

計画書: [docs/horse_aptitude_clustering_plan.md](../../docs/horse_aptitude_clustering_plan.md)

出力先はすべて BigQuery の `aptitude` データセット（分析用）。本番の `raw` / `features` / `predictions` には書き込まない。

## テーブル

| テーブル | 作り方 | 内容 |
|---|---|---|
| `aptitude.race_inner_outer` | `build_race_inner_outer.py` | BAA から取り出した内外回り（raw.race_info にない列） |
| `aptitude.course_master` | `run_sql.py course_master` | `config/course_master.csv`（直線長・周長・高低差・ゴール前の坂・コース規模） |
| `aptitude.race_profile` | `run_sql.py race_profile` | 1レース1行。6カテゴリ・コース属性・ペース/上がりの標準化値 |
| `aptitude.horse_pedigree` | `build_horse_pedigree.py` | UKC を読み直した血統（raw.horse_master は2023年以前が欠けている: #478） |
| `aptitude.entry_residual` | `run_sql.py entry_residual` | 1出走1行。出来（市場との差・レース後 IDM・着順パーセンタイル）と8軸の説明変数 |
| `aptitude.pedigree_aptitude` / `horse_aptitude` | `pedigree_scores.py` / `horse_scores.py` | 9軸のスコア・高低・レース展開タイプ（下記） |

## 実行順

```bash
P=<PROJECT_ID>
.venv/bin/python scripts/aptitude/build_race_inner_outer.py --project-id $P \
    --local-dir downloaded_files/Baa --gcs-prefix gs://$P-keiba-raw-data/Baa/
.venv/bin/python scripts/aptitude/build_horse_pedigree.py --project-id $P \
    --local-dir downloaded_files/Jrdb --gcs-prefix gs://$P-keiba-raw-data/Jrdb/
.venv/bin/python scripts/aptitude/run_sql.py --project-id $P course_master race_profile
```

## #474 / #475 9軸のスコア・高低・レース展開タイプ

クラスタリングはやめた（2026-11-29）。軸ごとの高低（低 / 中間 / 高）と、上がり・ラップの形・全体時計の高低による
レース展開タイプ（8タイプ・2タイプの境目・はっきりしない）を出す。判定は `aptitude_types.py`。

```bash
.venv/bin/python scripts/aptitude/run_sql.py --project-id $P race_profile entry_residual
.venv/bin/python scripts/aptitude/pedigree_scores.py --project-id $P --target idm --out-json <出力先>/pedigree_scores_idm.json
.venv/bin/python scripts/aptitude/horse_scores.py --project-id $P --target idm --out-json <出力先>/horse_scores_idm.json
# 着順の物差しは --target pct（出力の JSON 名も _pct）
# レビュー用レポート: report/aptitude_report.html を4つの JSON（idm/pct × 馬/血統）と同じ場所に置いて開く
```

| 出力テーブル | 内容 |
|---|---|
| `aptitude.pedigree_aptitude`（pct は `_pct`） | 父馬/母父馬 × カテゴリ × 9軸のスコア・高低・タイプ |
| `aptitude.horse_aptitude`（pct は `_pct`） | 馬 × カテゴリ × 9軸のスコア・高低・タイプ |

- 物差し: レース後 IDM（`--target idm`）または着順パーセンタイル（`--target pct`）。どちらもレースのレベルで補正し、大敗は標準偏差の2.5倍で切り詰める
- 父馬・母父馬: 産駒の全出走を比べる（`--mode pooled`、既定）。中間の閾値は、カテゴリ内の父馬どうしの標準偏差の 0.25 倍（軸ごと）
- 馬: 同じ馬の中で比べる。父馬:母父馬 = 2:1 の値を事前分布にして更新。中間の閾値は、同じ馬の中での出来のばらつきの 3%
- 大逃げのレース（前半3F地点か残り600m地点で1番手と2番手の差が1.0秒以上）は推定から除外する

## 注意
- `race_profile.pace_z` / `agari_z` はレース後に確定する値。過去走の集計にだけ使う
- 標準化の平均・標準偏差は全期間で計算している（分析用）。TE（#476）で使うときは as-of にするか判断する
- `course_master.csv` の数値は JRA のコース紹介に基づく概数
