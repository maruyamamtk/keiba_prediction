"""オッズ取得元の切り替えのテスト（Issue #547）"""

import datetime
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
import requests

from src.automation.data import odds_sources as o

DATE = datetime.date(2026, 12, 12)


def _tanpuku(race_id: str) -> pd.DataFrame:
    return pd.DataFrame([{
        "race_id": race_id, "race_date": DATE, "horse_number": 1,
        "win_odds": 3.0, "place_odds_min": 1.2, "place_odds_max": 1.5, "scraped_at": None,
    }])


def _combo() -> pd.DataFrame:
    return pd.DataFrame([{
        "ticket_type": "wide", "horse_number_1": 1, "horse_number_2": 2,
        "horse_number_3": None, "odds": 5.0,
    }])


def _http_error(status: int) -> requests.HTTPError:
    resp = MagicMock()
    resp.status_code = status
    return requests.HTTPError(f"{status} Client Error", response=resp)


class FakeSource:
    """tanpuku / combo に「返す値」か「送出する例外」を渡す偽の取得元"""

    def __init__(self, name, tanpuku=None, combo=None):
        self.name = name
        self.blocked = False
        self._tanpuku = tanpuku
        self._combo = combo
        self.tanpuku_calls = 0
        self.combo_calls = 0

    def _result(self, value, race_id):
        if isinstance(value, Exception):
            raise value
        if callable(value):
            return value(race_id)
        return value if value is not None else pd.DataFrame()

    def fetch_tanpuku(self, race_id, race_date, scraped_at):
        self.tanpuku_calls += 1
        return self._result(self._tanpuku, race_id)

    def fetch_combo(self, race_id, race_date, ticket_types):
        self.combo_calls += 1
        return self._result(self._combo, race_id)


class TestBuildSources:
    def test_default_order(self, monkeypatch):
        monkeypatch.delenv("ODDS_SOURCES", raising=False)
        assert [s.name for s in o.build_sources()] == ["yahoo", "jra"]

    def test_env_order_and_unknown_ignored(self, monkeypatch):
        monkeypatch.setenv("ODDS_SOURCES", "jra, foo ,yahoo")
        assert [s.name for s in o.build_sources()] == ["jra", "yahoo"]

    def test_no_valid_source(self, monkeypatch):
        monkeypatch.setenv("ODDS_SOURCES", "foo")
        with pytest.raises(ValueError):
            o.build_sources()


class TestTrySources:
    def test_first_source_wins(self):
        a, b = FakeSource("a", tanpuku=_tanpuku), FakeSource("b", tanpuku=_tanpuku)
        df, src = o._fetch_tanpuku([a, b], "06265311", DATE, None)
        assert src is a and not df.empty
        assert b.tanpuku_calls == 0

    def test_falls_back_on_error(self):
        a = FakeSource("a", tanpuku=RuntimeError("timeout"))
        b = FakeSource("b", tanpuku=_tanpuku)
        df, src = o._fetch_tanpuku([a, b], "06265311", DATE, None)
        assert src is b
        assert not a.blocked  # 一時的なエラーでは次のレースでまた試す

    def test_falls_back_on_empty(self):
        a = FakeSource("a", tanpuku=pd.DataFrame())
        b = FakeSource("b", tanpuku=_tanpuku)
        _, src = o._fetch_tanpuku([a, b], "06265311", DATE, None)
        assert src is b

    @pytest.mark.parametrize("status", [403, 429])
    def test_blocked_source_is_skipped_afterwards(self, status):
        a = FakeSource("a", tanpuku=_http_error(status))
        b = FakeSource("b", tanpuku=_tanpuku)
        o._fetch_tanpuku([a, b], "06265311", DATE, None)
        o._fetch_tanpuku([a, b], "06265312", DATE, None)
        assert a.blocked and a.tanpuku_calls == 1

    def test_other_http_error_does_not_block(self):
        a = FakeSource("a", tanpuku=_http_error(500))
        b = FakeSource("b", tanpuku=_tanpuku)
        o._fetch_tanpuku([a, b], "06265311", DATE, None)
        assert not a.blocked

    def test_all_fail(self):
        a = FakeSource("a", tanpuku=RuntimeError("x"))
        assert o._fetch_tanpuku([a], "06265311", DATE, None) == (None, None)

    def test_combo_prefers_tanpuku_source(self):
        a, b = FakeSource("a", combo=_combo()), FakeSource("b", combo=_combo())
        o._fetch_combo([a, b], "06265311", DATE, ["b5"], preferred=b)
        assert b.combo_calls == 1 and a.combo_calls == 0

    def test_combo_all_fail_returns_empty(self):
        a = FakeSource("a", combo=RuntimeError("x"))
        assert o._fetch_combo([a], "06265311", DATE, ["b5"]).empty


class TestScrapeOddsForRace:
    @pytest.fixture(autouse=True)
    def _no_sleep(self, monkeypatch):
        monkeypatch.setattr(o.time, "sleep", lambda s: None)

    def test_tanpuku_from_second_combo_falls_back_to_first(self):
        # 2番手で単複が取れ、組み合わせはその取得元で空 → 1番手で取る
        a = FakeSource("a", tanpuku=RuntimeError("x"), combo=_combo())
        b = FakeSource("b", tanpuku=_tanpuku, combo=pd.DataFrame())
        with patch.object(o, "build_sources", return_value=[a, b]), \
             patch.object(o, "save_odds_to_bq", return_value=1) as save_odds, \
             patch.object(o, "save_combo_odds_to_bq", return_value=1) as save_combo:
            assert o.scrape_odds_for_race("06265311", DATE, "proj") is True
        save_odds.assert_called_once()
        save_combo.assert_called_once()
        assert b.combo_calls == 1 and a.combo_calls == 1

    def test_all_sources_fail(self):
        a = FakeSource("a", tanpuku=_http_error(403))
        with patch.object(o, "build_sources", return_value=[a]), \
             patch.object(o, "save_odds_to_bq") as save_odds:
            assert o.scrape_odds_for_race("06265311", DATE, "proj") is False
        save_odds.assert_not_called()

    def test_combo_failure_does_not_fail(self):
        a = FakeSource("a", tanpuku=_tanpuku, combo=RuntimeError("x"))
        with patch.object(o, "build_sources", return_value=[a]), \
             patch.object(o, "save_odds_to_bq", return_value=1), \
             patch.object(o, "save_combo_odds_to_bq") as save_combo:
            assert o.scrape_odds_for_race("06265311", DATE, "proj") is True
        save_combo.assert_not_called()


class TestScrapeToday:
    @pytest.fixture(autouse=True)
    def _no_sleep(self, monkeypatch):
        monkeypatch.setattr(o.time, "sleep", lambda s: None)

    def test_today_odds_mixes_sources(self):
        # 1番手が2レース目で拒否 → 以後は2番手だけで取る
        calls = {"n": 0}

        def a_tanpuku(race_id):
            calls["n"] += 1
            if calls["n"] >= 2:
                raise _http_error(403)
            return _tanpuku(race_id)

        a = FakeSource("a", tanpuku=a_tanpuku)
        b = FakeSource("b", tanpuku=_tanpuku)
        with patch.object(o, "fetch_race_ids", return_value=["r1", "r2", "r3"]), \
             patch.object(o, "build_sources", return_value=[a, b]):
            df = o.scrape_today_odds(DATE, "proj")
        assert sorted(df["race_id"].unique()) == ["r1", "r2", "r3"]
        assert a.tanpuku_calls == 2 and b.tanpuku_calls == 2

    def test_today_odds_no_races(self):
        with patch.object(o, "fetch_race_ids", return_value=[]):
            assert o.scrape_today_odds(DATE, "proj").empty

    def test_today_odds_race_list_error(self):
        with patch.object(o, "fetch_race_ids", side_effect=RuntimeError("bq")):
            assert o.scrape_today_odds(DATE, "proj").empty

    def test_today_combo_saves_each_race(self):
        a = FakeSource("a", combo=_combo())
        with patch.object(o, "fetch_race_ids", return_value=["r1", "r2"]), \
             patch.object(o, "build_sources", return_value=[a]), \
             patch.object(o, "save_combo_odds_to_bq", return_value=3) as save_combo:
            assert o.scrape_today_combo_odds(DATE, "proj") == 6
        assert save_combo.call_count == 2
