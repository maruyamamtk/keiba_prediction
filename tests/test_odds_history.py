"""Issue #540: オッズを上書きせずに履歴にも残す"""

import datetime
from unittest.mock import MagicMock, patch

import pandas as pd

from src.automation.data import netkeiba_scraper as ns

TS = datetime.datetime(2026, 12, 12, 1, 0, tzinfo=datetime.timezone.utc)


def _odds_df():
    return pd.DataFrame({"race_id": ["06263501"] * 2, "race_date": [datetime.date(2026, 12, 12)] * 2,
                         "horse_number": [1, 2], "win_odds": [2.5, 8.0], "place_odds_min": [1.2, 2.0],
                         "place_odds_max": [1.5, 3.1], "scraped_at": [TS, TS]})


def _combo_df():
    return pd.DataFrame({"ticket_type": ["wide"], "horse_number_1": [1], "horse_number_2": [2],
                         "horse_number_3": [None], "odds": [4.2]})


def _queries(client):
    return [c.args[0] for c in client.query.call_args_list]


@patch("src.automation.data.netkeiba_scraper.bigquery.Client")
def test_save_odds_appends_history(mock_client_cls):
    client = mock_client_cls.return_value
    assert ns.save_odds_to_bq(_odds_df(), project_id="p") == 2
    qs = _queries(client)
    assert any("MERGE `p.predictions.daily_odds`" in q for q in qs)
    hist = [q for q in qs if "INSERT INTO `p.predictions.daily_odds_history`" in q]
    assert len(hist) == 1 and "scraped_at" in hist[0]
    client.delete_table.assert_called_once()  # 一時テーブルは履歴の追記のあとで消す


@patch("src.automation.data.netkeiba_scraper.bigquery.Client")
def test_save_combo_odds_appends_history(mock_client_cls):
    client = mock_client_cls.return_value
    assert ns.save_combo_odds_to_bq(_combo_df(), "06263501", datetime.date(2026, 12, 12), TS, "p") == 1
    assert any("INSERT INTO `p.predictions.daily_odds_combo_history`" in q for q in _queries(client))


@patch("src.automation.data.netkeiba_scraper.bigquery.Client")
def test_history_failure_does_not_stop_saving(mock_client_cls):
    client = mock_client_cls.return_value

    def query(sql, *a, **k):
        job = MagicMock()
        if "_history" in sql:
            job.result.side_effect = RuntimeError("history table not found")
        return job

    client.query.side_effect = query
    assert ns.save_odds_to_bq(_odds_df(), project_id="p") == 2
    assert ns.save_combo_odds_to_bq(_combo_df(), "06263501", datetime.date(2026, 12, 12), TS, "p") == 1
    assert client.delete_table.call_count == 2


def test_create_table_sql():
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
    import create_odds_history_tables as c

    sql = c.build_sql("p", "daily_odds_combo_history")
    assert "CREATE TABLE IF NOT EXISTS `p.predictions.daily_odds_combo_history`" in sql
    assert "PARTITION BY race_date" in sql and "CLUSTER BY race_id" in sql
