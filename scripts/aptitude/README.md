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

## 実行順

```bash
P=<PROJECT_ID>
.venv/bin/python scripts/aptitude/build_race_inner_outer.py --project-id $P \
    --local-dir downloaded_files/Baa --gcs-prefix gs://$P-keiba-raw-data/Baa/
.venv/bin/python scripts/aptitude/build_horse_pedigree.py --project-id $P \
    --local-dir downloaded_files/Jrdb --gcs-prefix gs://$P-keiba-raw-data/Jrdb/
.venv/bin/python scripts/aptitude/run_sql.py --project-id $P course_master race_profile
```

## 注意
- `race_profile.pace_z` / `agari_z` はレース後に確定する値。過去走の集計にだけ使う
- 標準化の平均・標準偏差は全期間で計算している（分析用）。TE（#476）で使うときは as-of にするか判断する
- `course_master.csv` の数値は JRA のコース紹介に基づく概数
