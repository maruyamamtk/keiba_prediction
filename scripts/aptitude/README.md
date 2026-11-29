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
| `aptitude.pedigree_aptitude` | `cluster_pedigree.py` | 父馬・母父馬 × カテゴリ（global + 6）の8軸スコアとクラスタ |

## 実行順

```bash
P=<PROJECT_ID>
.venv/bin/python scripts/aptitude/build_race_inner_outer.py --project-id $P \
    --local-dir downloaded_files/Baa --gcs-prefix gs://$P-keiba-raw-data/Baa/
.venv/bin/python scripts/aptitude/build_horse_pedigree.py --project-id $P \
    --local-dir downloaded_files/Jrdb --gcs-prefix gs://$P-keiba-raw-data/Jrdb/
.venv/bin/python scripts/aptitude/run_sql.py --project-id $P course_master race_profile
```

## #474 父馬・母父馬のクラスタリング

```bash
.venv/bin/python scripts/aptitude/run_sql.py --project-id $P --end-date 2026-04-30 entry_residual
.venv/bin/python scripts/aptitude/cluster_pedigree.py --project-id $P --target idm --out-json <出力先>/pedigree_clusters_idm.json  # 着順は --target pct
.venv/bin/python scripts/aptitude/cluster_horses.py --project-id $P --end-date 2026-11-29 --target idm --out-json <出力先>/horse_clusters_idm.json  # 着順は --target pct
# レビュー用レポート: report/pedigree_report.html を4つの JSON（idm/pct × 馬/血統）と同じ場所に置いて開く
```

- 物差し: レース後の IDM を馬ごとに中心化（同じ馬の中で条件による変化を見る）。市場との差は、オッズに血統の適性が織り込まれているため信号が弱い
- 推定: グループ内中心化の多変量 ridge。系統 → 父馬（共通）→ 父馬×カテゴリ の順に経験ベイズで縮約（`aptitude_model.py`）
- クラスタリング: 軸を標準化し、産駒分割の信頼性の平方根で重み付けした GMM（diag）。K は 3〜6 で BIC 最小

## 注意
- `race_profile.pace_z` / `agari_z` はレース後に確定する値。過去走の集計にだけ使う
- 標準化の平均・標準偏差は全期間で計算している（分析用）。TE（#476）で使うときは as-of にするか判断する
- `course_master.csv` の数値は JRA のコース紹介に基づく概数
