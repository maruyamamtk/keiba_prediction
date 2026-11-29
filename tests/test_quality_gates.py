"""品質ゲート判定のテスト（Issue #481）"""

import argparse
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from compare_features import is_passed  # noqa: E402
from monthly_retrain import (  # noqa: E402
    DEFAULT_AUC_MIN,
    DEFAULT_NDCG5_VS_MARKET_MIN,
    evaluate_gate1,
)


def _metrics(ndcg5: float, auc: float = 0.80) -> dict:
    return {"ndcg@5": ndcg5, "recall@5": 0.70, "ndcg@3": 0.54, "recall@3": 0.51, "auc": auc}


@pytest.fixture
def args() -> argparse.Namespace:
    return argparse.Namespace(auc_min=DEFAULT_AUC_MIN, ndcg5_vs_market_min=DEFAULT_NDCG5_VS_MARKET_MIN)


class TestGate1:
    def test_pass_when_model_beats_market(self, args):
        # 20260927 本番モデル相当（test期間: モデル 0.6536 / 市場 0.6444）
        passed, summary = evaluate_gate1(_metrics(0.6536), _metrics(0.6444, auc=0.79), args)
        assert passed
        assert "+0.0092" in summary

    def test_fail_when_model_below_market(self, args):
        # 20260615 リーク期モデル相当（モデル 0.6451 / 市場 0.6596）
        passed, _ = evaluate_gate1(_metrics(0.6451, auc=0.736), _metrics(0.6596), args)
        assert not passed

    def test_fail_on_low_auc_even_if_beats_market(self, args):
        # 20260617 相当: NDCG@5 は市場をわずかに上回るが AUC が低い
        passed, _ = evaluate_gate1(_metrics(0.6606, auc=0.734), _metrics(0.6596), args)
        assert not passed

    def test_absolute_level_does_not_matter(self, args):
        # 難しい期間で絶対値が低くても、市場を上回っていれば合格
        passed, _ = evaluate_gate1(_metrics(0.62), _metrics(0.61), args)
        assert passed

    def test_fail_without_market_metrics(self, args):
        passed, summary = evaluate_gate1(_metrics(0.70), None, args)
        assert not passed
        assert "判定不能" in summary


class TestCompareFeaturesPass:
    def test_judged_on_at5_and_auc(self):
        base = {"ndcg@5": 0.65, "recall@5": 0.70, "auc": 0.80, "ndcg@3": 0.54, "recall@3": 0.51}
        # @3 が大きく悪化しても @5 と AUC が基準内なら合格
        new = dict(base, **{"ndcg@3": 0.50, "recall@3": 0.45})
        assert is_passed(base, new, 0.005)

    def test_fail_when_recall5_drops(self):
        base = {"ndcg@5": 0.65, "recall@5": 0.70, "auc": 0.80}
        new = dict(base, **{"recall@5": 0.69})
        assert not is_passed(base, new, 0.005)
