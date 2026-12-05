#!/bin/bash
cd /Users/michika_maruyama/Desktop/keiba_prediction
C=~/.cache/keiba_prediction/older_runs
for VE in 2025-11-29 2026-05-29 2026-11-29; do
  MODEL_META=~/.cache/keiba_prediction/md493/lgbm_ranker_multi_20260927.meta.json VALID_END=$VE SEEDS=1,2,3,4,5,6 \
    .venv/bin/python -W ignore scripts/older_runs_ab.py ab ~/.cache/keiba_prediction/md493/training_data.parquet $C base older career
done
