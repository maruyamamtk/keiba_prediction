"""発走前のオッズの取得漏れ検知（Issue #554）のテスト"""

import datetime
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pytest

from src.automation.data.odds_freshness import (
    FRESH_MINUTES_BEFORE_START,
    STALE_ODDS_ALERT_THRESHOLD,
    build_stale_odds_alert,
    count_stale_odds_races,
    crossed_alert_threshold,
)

DATE = datetime.date(2026, 11, 8)
UNTIL = datetime.datetime(2026, 11, 8, 10, 47, tzinfo=ZoneInfo("Asia/Tokyo"))


class TestCrossedAlertThreshold:
    @pytest.mark.parametrize(
        "stale_total, failed_now, expected",
        [
            (3, 1, True),    # 2 → 3 で到達
            (4, 2, True),    # 2 → 4 でまたぐ
            (3, 3, True),    # 0 → 3（1 tick で3レース失敗）
            (2, 1, False),   # まだ閾値未満
            (4, 1, False),   # 既に到達済み（3 → 4）。通知は一度だけ
            (5, 0, False),   # この tick は失敗なし
            (0, 0, False),
        ],
    )
    def test_crossing(self, stale_total, failed_now, expected):
        assert crossed_alert_threshold(stale_total, failed_now, threshold=3) is expected

    def test_notifies_exactly_once_per_day(self):
        """1レースずつ失敗が積み上がっても、通知する tick は1つだけ"""
        stale, notified = 0, 0
        for _ in range(20):
            stale += 1
            notified += crossed_alert_threshold(stale, 1)
        assert notified == 1

    def test_default_threshold(self):
        assert crossed_alert_threshold(STALE_ODDS_ALERT_THRESHOLD, 1) is True
        assert crossed_alert_threshold(STALE_ODDS_ALERT_THRESHOLD - 1, 1) is False


class TestCountStaleOddsRaces:
    @patch("src.automation.data.odds_freshness.bigquery.Client")
    def test_query_and_params(self, mock_client_cls):
        client = mock_client_cls.return_value
        client.query.return_value.result.return_value = [{"n": 25}]

        n = count_stale_odds_races("proj", DATE, UNTIL)

        assert n == 25
        sql = client.query.call_args.args[0]
        job_config = client.query.call_args.kwargs["job_config"]
        params = {p.name: p.value for p in job_config.query_parameters}
        assert str(params["race_date"]) == "2026-11-08"
        assert params["until"] == UNTIL
        # 発走時刻（JST の HHMM）と比べる。朝のオッズのままのレース・オッズなしのレースを数える
        assert "`proj.raw.race_info`" in sql
        assert "`proj.predictions.daily_odds`" in sql
        assert "'Asia/Tokyo'" in sql
        assert "last_scraped_at IS NULL" in sql
        assert f"INTERVAL {FRESH_MINUTES_BEFORE_START} MINUTE" in sql
        assert "start_ts <= @until" in sql

    @patch("src.automation.data.odds_freshness.bigquery.Client")
    def test_empty_result_is_zero(self, mock_client_cls):
        mock_client_cls.return_value.query.return_value.result.return_value = []
        assert count_stale_odds_races("proj", DATE, UNTIL) == 0


class TestBuildStaleOddsAlert:
    def test_message(self):
        msg = build_stale_odds_alert(
            DATE, 3,
            [{"race_id": "05265202", "venue_name": "東京", "race_number": 2}],
            sources="yahoo,jra",
        )
        assert "2026-11-08" in msg
        assert "3件" in msg
        assert "東京2R" in msg
        assert "ODDS_SOURCES=yahoo,jra" in msg


class TestAlertIfOddsStale:
    """app._alert_if_odds_stale: 閾値に達した tick だけ通知し、失敗しても例外を出さない"""

    def _call(self, stale_total, failed):
        from src.automation.api.app import _alert_if_odds_stale

        send = MagicMock()
        with patch(
            "src.automation.data.odds_freshness.count_stale_odds_races",
            return_value=stale_total,
        ):
            notified = _alert_if_odds_stale("proj", DATE, UNTIL, failed, send)
        return notified, send

    def test_notifies_when_threshold_reached(self):
        failed = [{"race_id": "05265202", "venue_name": "東京", "race_number": 2}]
        notified, send = self._call(STALE_ODDS_ALERT_THRESHOLD, failed)
        assert notified is True
        send.assert_called_once()
        assert "東京2R" in send.call_args.args[0]

    def test_no_notification_below_or_after_threshold(self):
        failed = [{"race_id": "x", "venue_name": "東京", "race_number": 2}]
        for total in (STALE_ODDS_ALERT_THRESHOLD - 1, STALE_ODDS_ALERT_THRESHOLD + 1):
            notified, send = self._call(total, failed)
            assert notified is False
            send.assert_not_called()

    def test_query_failure_does_not_raise(self):
        from src.automation.api.app import _alert_if_odds_stale

        send = MagicMock()
        with patch(
            "src.automation.data.odds_freshness.count_stale_odds_races",
            side_effect=RuntimeError("bq down"),
        ):
            assert _alert_if_odds_stale("proj", DATE, UNTIL, [{"race_id": "x"}], send) is False
        send.assert_not_called()


class TestPurchasePipelineCallsAlert:
    """購入の tick で取り直しに失敗したレースだけを通知の判定に渡す"""

    def _run(self, scrape_side_effect):
        import asyncio

        from src.automation.api import app as app_module

        races = [
            {"race_id": "05265202", "start_time": "1025", "venue_name": "東京", "race_number": 2},
            {"race_id": "08265202", "start_time": "1025", "venue_name": "京都", "race_number": 2},
        ]
        with patch("src.automation.data.ipat_purchaser.fetch_today_races_with_start_time", return_value=races), \
             patch("src.automation.data.ipat_purchaser.fetch_target_races", return_value=races), \
             patch("src.automation.data.ipat_purchaser.fetch_recommended_bets", return_value=[]), \
             patch("src.automation.data.odds_sources.scrape_odds_for_race", side_effect=scrape_side_effect), \
             patch.object(app_module, "_refresh_investment_decisions_for_race", return_value=False), \
             patch.object(app_module, "_alert_if_odds_stale") as mock_alert:
            asyncio.run(app_module._purchase_pipeline_async(
                project_id="proj", target_date=DATE, member_id="", pin="", pat_number="",
                channel_access_token="", line_user_id="", dry_run=True,
            ))
        return mock_alert

    def test_failed_and_exception_races_are_passed(self):
        def scrape(race_id, *_args, **_kwargs):
            if race_id == "05265202":
                return False
            raise RuntimeError("403")

        mock_alert = self._run(scrape)
        mock_alert.assert_called_once()
        failed = mock_alert.call_args.kwargs["failed_races"]
        assert [r["race_id"] for r in failed] == ["05265202", "08265202"]

    def test_no_alert_check_when_all_succeeded(self):
        mock_alert = self._run(lambda *a, **k: True)
        mock_alert.assert_not_called()
