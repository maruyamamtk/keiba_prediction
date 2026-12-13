"""月次再学習: GCS へのモデルの配置は、品質ゲート合格後だけ行う"""

import sys
from pathlib import Path
from unittest.mock import patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import scripts.monthly_retrain as M  # noqa: E402


def _result(tmp_path, auc):
    model = tmp_path / "lgbm_ranker_multi_20261207.txt"
    model.write_text("x")
    return {"model_path": str(model), "gcs_uri": "", "metrics": {"ndcg@5": 0.65, "recall@5": 0.7, "ndcg@3": 0.54, "recall@3": 0.51, "auc": auc},
            "market_metrics": {"ndcg@5": 0.64, "recall@5": 0.69, "ndcg@3": 0.53, "recall@3": 0.5}, "train_metrics": {}, "overfit_gap": {},
            "training_period": {"valid_from": "2026-01-10", "valid_to": "2026-07-05",
                                "test_from": "2026-07-11", "test_to": "2026-12-05"}}


# 単体モデルの流れを確かめるテストは、config の ensemble.enabled によらず無効で動かす（Issue #549）
SINGLE_CONFIG = {**M.load_config(), "ensemble": {"enabled": False}}


def _run(tmp_path, auc, recovery, extra=()):
    with patch.object(M, "load_config", return_value=SINGLE_CONFIG), \
         patch.object(M, "train_pipeline", return_value=_result(tmp_path, auc)) as tp, \
         patch.object(M, "upload_model_to_gcs", return_value="gs://b/m.txt") as up, \
         patch.object(M, "run_full_strategy_backtest_pipeline",
                      return_value=(None, {"recovery_rate": recovery, "total_bets": 300})), \
         patch.object(M, "run_cmd") as rc, patch.object(M, "notify"), \
         patch.object(M, "ensure_docker"), \
         patch.object(sys, "argv", ["monthly_retrain.py", "--project-id", "p", *extra]):
        try:
            code = M.main()
        except SystemExit as e:
            code = e.code
    return code, tp, up, rc


def test_train_does_not_upload(tmp_path):
    _, tp, _, _ = _run(tmp_path, 0.80, 120.0)
    assert tp.call_args.kwargs["skip_gcs_upload"] is True


def test_gate1_failure_does_not_upload(tmp_path):
    code, _, up, rc = _run(tmp_path, 0.70, 120.0)
    assert code != 0 and not up.called


def test_gate2_failure_does_not_upload_or_deploy(tmp_path):
    code, _, up, rc = _run(tmp_path, 0.80, 70.0)
    assert code != 0 and not up.called
    assert not any("deploy_cloud_run.sh" in " ".join(map(str, c.args[0])) for c in rc.call_args_list)


def test_pass_uploads_then_deploys_without_reoptimizing(tmp_path):
    code, _, up, rc = _run(tmp_path, 0.80, 120.0)
    assert code == 0 and up.called
    cmds = [" ".join(map(str, c.args[0])) for c in rc.call_args_list]
    assert not any("optimize_strategy.py" in c for c in cmds)  # 既定では戦略を選び直さない
    assert any("deploy_cloud_run.sh" in c for c in cmds)


def test_skip_deploy_does_not_upload(tmp_path):
    code, _, up, _ = _run(tmp_path, 0.80, 120.0, ["--skip-deploy"])
    assert code == 0 and not up.called


def test_ensure_docker_starts_docker_and_waits():
    calls = iter([False, False, True])  # 最初は使えない → 起動 → 2回目の確認で使える
    with patch.object(M, "_docker_ready", side_effect=lambda: next(calls)), \
         patch.object(M.subprocess, "run") as run, patch.object(M.time, "sleep"):
        M.ensure_docker(False, wait_sec=60, interval=1)
    assert run.call_args.args[0] == ["open", "-a", "Docker"]


def test_ensure_docker_fails_when_never_ready():
    with patch.object(M, "_docker_ready", return_value=False), patch.object(M.subprocess, "run"), \
         patch.object(M.time, "sleep"), patch.object(M.time, "monotonic", side_effect=[0, 1, 1000]), \
         patch.object(M, "notify"):
        with pytest.raises(SystemExit):
            M.ensure_docker(False, wait_sec=10, interval=1)


def test_deploy_checks_docker_first(tmp_path):
    with patch.object(M, "_docker_ready", return_value=True) as ready, \
         patch.object(M, "load_config", return_value=SINGLE_CONFIG), \
         patch.object(M, "train_pipeline", return_value=_result(tmp_path, 0.80)), \
         patch.object(M, "upload_model_to_gcs", return_value="gs://b/m.txt"), \
         patch.object(M, "run_full_strategy_backtest_pipeline",
                      return_value=(None, {"recovery_rate": 120.0, "total_bets": 300})), \
         patch.object(M, "run_cmd"), patch.object(M, "notify"), \
         patch.object(sys, "argv", ["monthly_retrain.py", "--project-id", "p"]):
        assert M.main() == 0
    assert ready.called


# --- アンサンブル（Issue #549） ---
OLD = "gs://b/lgbm_ranker_multi/20260927/lgbm_ranker_multi_20260927.txt"


def _run_ensemble(tmp_path, ens_auc, extra=()):
    config = {**M.load_config(), "ensemble": {"enabled": True, "max_models": 3}}
    new_path = str(tmp_path / "lgbm_ranker_multi_20261207.txt")
    m = {"ndcg@5": 0.66, "recall@5": 0.7, "ndcg@3": 0.55, "recall@3": 0.52, "auc": ens_auc}
    market = {"ndcg@5": 0.64, "recall@5": 0.69, "ndcg@3": 0.53, "recall@3": 0.5}

    def fake_resolve(project_id, cfg, bucket_suffix="keiba-models", extra_paths=None):
        return [OLD, *(extra_paths or [])]

    with patch.object(M, "load_config", return_value=config), \
         patch.object(M, "resolve_production_model_paths", side_effect=fake_resolve), \
         patch.object(M, "evaluate_model_sets",
                      return_value=({"新モデル単体": {**m, "auc": 0.80}, "新を加えた構成": m, "既存の構成": m}, market)) as ev, \
         patch.object(M, "train_pipeline", return_value=_result(tmp_path, 0.80)), \
         patch.object(M, "upload_model_to_gcs", return_value="gs://b/m.txt") as up, \
         patch.object(M, "run_full_strategy_backtest_pipeline",
                      return_value=(None, {"recovery_rate": 120.0, "total_bets": 300})) as bt, \
         patch.object(M, "run_cmd") as rc, patch.object(M, "notify"), patch.object(M, "ensure_docker"), \
         patch.object(sys, "argv", ["monthly_retrain.py", "--project-id", "p", *extra]):
        try:
            code = M.main()
        except SystemExit as e:
            code = e.code
    return code, ev, up, bt, rc, new_path


def test_ensemble_gates_use_production_set(tmp_path):
    code, ev, up, bt, rc, new_path = _run_ensemble(tmp_path, 0.80, ["--reoptimize-strategy"])
    assert code == 0 and up.called
    sets = ev.call_args.args[1]
    assert sets["新モデル単体"] == [new_path]
    assert sets["新を加えた構成"] == [OLD, new_path]
    assert sets["既存の構成"] == [OLD]
    assert bt.call_args.kwargs["model_path"] == [OLD, new_path]  # ゲート②も本番の構成
    opt = next(c.args[0] for c in rc.call_args_list if "scripts/optimize_strategy.py" in c.args[0])
    i = opt.index("--model-path")
    assert opt[i + 1:i + 3] == [OLD, new_path]


def test_ensemble_gate1_fails_on_ensemble_metrics(tmp_path):
    """新モデル単体が合格でも、本番の構成の指標が基準未満なら止める"""
    code, _, up, _, _, _ = _run_ensemble(tmp_path, 0.70)
    assert code != 0 and not up.called


def test_evaluate_model_sets_uses_calibrated_mean_prob(tmp_path):
    import datetime

    import numpy as np
    import pandas as pd

    from tests.test_ensemble import _train_model

    paths = [_train_model(tmp_path, "20260927", 1), _train_model(tmp_path, "20261207", 2)]
    rng = np.random.default_rng(0)
    rows = []
    for r in range(20):
        for h in range(1, 11):
            rows.append({"race_id": f"R{r:02d}", "race_date": "2026-11-01", "horse_id": f"H{r}_{h}",
                         "horse_number": h, "base_odds": float(h * 2), "feature_a": rng.normal(),
                         "feature_b": rng.normal(), "feature_c": rng.normal()})
    feats = pd.DataFrame(rows)
    res = feats[["race_id", "horse_id"]].assign(finish_position=feats["horse_number"])
    config = {"data": {"exclude_columns": ["race_id", "horse_id", "race_date", "horse_number", "base_odds"],
                       "categorical_columns": []}}
    with patch.object(M, "fetch_historical_features", return_value=feats), \
         patch.object(M, "fetch_historical_results", return_value=res), \
         patch.object(M, "resolve_model_path", side_effect=lambda p, _pid: p):
        got, market = M.evaluate_model_sets(
            "p", {"a": paths[:1], "ab": paths}, datetime.date(2026, 11, 1), datetime.date(2026, 11, 1), config,
        )
    assert set(got) == {"a", "ab"} and got["a"]["num_races"] == 20
    assert market["ndcg@5"] == 1.0  # 基準オッズ順＝着順のデータなので市場は満点
    assert 0.0 <= got["ab"]["auc"] <= 1.0
