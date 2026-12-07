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


def _run(tmp_path, auc, recovery, extra=()):
    with patch.object(M, "train_pipeline", return_value=_result(tmp_path, auc)) as tp, \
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
         patch.object(M, "train_pipeline", return_value=_result(tmp_path, 0.80)), \
         patch.object(M, "upload_model_to_gcs", return_value="gs://b/m.txt"), \
         patch.object(M, "run_full_strategy_backtest_pipeline",
                      return_value=(None, {"recovery_rate": 120.0, "total_bets": 300})), \
         patch.object(M, "run_cmd"), patch.object(M, "notify"), \
         patch.object(sys, "argv", ["monthly_retrain.py", "--project-id", "p"]):
        assert M.main() == 0
    assert ready.called
