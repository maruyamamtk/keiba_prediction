"""JRA公式オッズスクレイパーのテスト（Issue #505）"""

import datetime
from unittest.mock import patch

import pytest

from src.automation.data import jra_odds_scraper as j

DATE = datetime.date(2026, 12, 5)

TOP_HTML = """
<a onclick="doAction('/JRADB/accessO.html', 'pw15orl00072026040120261205/62');">中京</a>
<a onclick="doAction('/JRADB/accessO.html', 'pw15orl00062026050120261205/49');">中山</a>
<a onclick="doAction('/JRADB/accessO.html', 'pw15orl00072026040220261206/50');">翌日中京</a>
<a onclick="doAction('/JRADB/accessO.html', 'pw151ouS307202604011120261205Z/3C');">中京11R</a>
<a onclick="doAction('/JRADB/accessO.html', 'pw151ouS307202604021120261206Z/6C');">翌日11R</a>
"""

CHUKYO_HTML = """
<a onclick="doAction('/JRADB/accessO.html', 'pw151ouS307202604010120261205Z/EA')">1R単複</a>
<a onclick="doAction('/JRADB/accessO.html', 'pw154ouS307202604010120261205Z/AA')">1R馬連</a>
<a onclick="doAction('/JRADB/accessO.html', 'pw155ouS307202604010120261205Z/BB')">1Rワイド</a>
<a onclick="doAction('/JRADB/accessO.html', 'pw155ouS307202604011120261205Z/4C')">11Rワイド</a>
"""

NAKAYAMA_HTML = """
<a onclick="doAction('/JRADB/accessO.html', 'pw151ouS306202605011220261205Z/01')">12R単複</a>
"""

TANPUKU_HTML = """
<table class="basic narrow-xy tanpuku">
<tr><th class="waku">枠</th><th class="num">馬番</th><th class="odds_tan">単勝</th><th class="odds_fuku">複勝</th></tr>
<tr><td class="waku"></td><td class="num">1</td><td class="horse">A</td><td class="odds_tan">6.2</td><td class="odds_fuku">2.3 - 3.0</td></tr>
<tr><td class="waku"></td><td class="num">2</td><td class="horse">B</td><td class="odds_tan">1,234.5</td><td class="odds_fuku">99.1 - 150.2</td></tr>
<tr><td class="waku"></td><td class="num">3</td><td class="horse">C</td><td class="odds_tan">取消</td><td class="odds_fuku">取消</td></tr>
</table>
"""

WIDE_HTML = """
<table class="basic narrow-xy wide"><caption>1</caption>
<tr><th>2</th><td class="odds">6.0 - 6.6</td></tr>
<tr><th>3</th><td class="odds">24.7 - 26.3</td></tr>
</table>
<table class="basic narrow-xy wide"><caption>2</caption>
<tr><th>3</th><td class="odds">取消</td></tr>
</table>
"""

UMAREN_HTML = """
<table class="basic narrow-xy umaren"><caption>1</caption>
<tr><th>2</th><td>17.7</td></tr>
<tr><th>3</th><td>102.8</td></tr>
</table>
"""


class TestCnameParsing:
    def test_to_jrdb_race_id_uses_lowercase_hex(self):
        assert j.to_jrdb_race_id("07", "2026", 4, 1, 9) == "07264109"
        assert j.to_jrdb_race_id("05", "2026", 5, 12, 11) == "05265c11"

    def test_parse_venue_cnames_filters_by_date(self):
        assert j.parse_venue_cnames(TOP_HTML, DATE) == [
            "pw15orl00062026050120261205/49",
            "pw15orl00072026040120261205/62",
        ]

    def test_parse_race_cnames_groups_pages_and_filters_date(self):
        result = j.parse_race_cnames(CHUKYO_HTML + TOP_HTML, DATE)
        assert set(result) == {"07264101", "07264111"}
        assert result["07264101"] == {
            "1": "pw151ouS307202604010120261205Z/EA",
            "4": "pw154ouS307202604010120261205Z/AA",
            "5": "pw155ouS307202604010120261205Z/BB",
        }
        assert set(result["07264111"]) == {"1", "5"}


class TestOddsParsing:
    def test_parse_tanpuku(self):
        df = j.parse_tanpuku_html(TANPUKU_HTML)
        assert df["horse_number"].tolist() == [1, 2]  # 取消はスキップ
        assert df.loc[0, "win_odds"] == 6.2
        assert (df.loc[0, "place_odds_min"], df.loc[0, "place_odds_max"]) == (2.3, 3.0)
        assert df.loc[1, "win_odds"] == 1234.5

    def test_parse_tanpuku_without_table_returns_empty(self):
        df = j.parse_tanpuku_html("<html></html>")
        assert df.empty
        assert list(df.columns) == ["horse_number", "win_odds", "place_odds_min", "place_odds_max"]

    def test_parse_wide_uses_lower_bound(self):
        df = j.parse_combo_html(WIDE_HTML, "wide")
        assert df[["horse_number_1", "horse_number_2", "odds"]].values.tolist() == [[1, 2, 6.0], [1, 3, 24.7]]
        assert (df["ticket_type"] == "wide").all()

    def test_parse_umaren(self):
        df = j.parse_combo_html(UMAREN_HTML, "umaren")
        assert df["odds"].tolist() == [17.7, 102.8]

    def test_parse_combo_ignores_other_ticket_tables(self):
        assert j.parse_combo_html(UMAREN_HTML, "wide").empty


def _fake_post(pages: dict[str, str]):
    def _post(session, cname):
        return pages[cname]
    return _post


FAKE_PAGES = {
    j.TOP_CNAME: TOP_HTML,
    "pw15orl00072026040120261205/62": CHUKYO_HTML,
    "pw15orl00062026050120261205/49": NAKAYAMA_HTML,
    "pw151ouS307202604010120261205Z/EA": TANPUKU_HTML,
    "pw151ouS307202604011120261205Z/3C": TANPUKU_HTML,
    "pw151ouS306202605011220261205Z/01": "<html>no table</html>",
    "pw154ouS307202604010120261205Z/AA": UMAREN_HTML,
    "pw155ouS307202604010120261205Z/BB": WIDE_HTML,
}


@pytest.fixture
def fake_site():
    with patch.object(j, "_post", side_effect=_fake_post(FAKE_PAGES)), patch.object(j.time, "sleep"):
        yield


class TestScrape:
    def test_get_race_index_walks_venues(self, fake_site):
        index = j.get_race_index(DATE)
        assert set(index) == {"07264101", "07264111", "06265112"}

    def test_scrape_today_odds_skips_empty_races(self, fake_site):
        df = j.scrape_today_odds(DATE, project_id="p")
        assert sorted(df["race_id"].unique()) == ["07264101", "07264111"]
        assert list(df.columns) == [
            "race_id", "race_date", "horse_number", "win_odds",
            "place_odds_min", "place_odds_max", "scraped_at",
        ]
        assert (df["race_date"] == DATE).all()

    def test_scrape_today_odds_returns_empty_on_http_error(self):
        with patch.object(j, "_post", side_effect=RuntimeError("403")):
            assert j.scrape_today_odds(DATE, project_id="p").empty

    def test_scrape_odds_for_race_saves_win_place_and_combo(self, fake_site):
        with patch.object(j, "save_odds_to_bq", return_value=2) as save_odds, \
             patch.object(j, "save_combo_odds_to_bq", return_value=3) as save_combo:
            assert j.scrape_odds_for_race("07264101", DATE, "p") is True
        assert save_odds.call_args.args[0]["race_id"].tolist() == ["07264101", "07264101"]
        combo_df = save_combo.call_args.kwargs["df"]
        assert sorted(combo_df["ticket_type"].unique()) == ["umaren", "wide"]
        assert save_combo.call_args.kwargs["race_id"] == "07264101"

    def test_scrape_odds_for_race_unknown_race_returns_false(self, fake_site):
        with patch.object(j, "save_odds_to_bq") as save_odds:
            assert j.scrape_odds_for_race("05265c11", DATE, "p") is False
        save_odds.assert_not_called()

    def test_scrape_odds_for_race_combo_failure_still_true(self, fake_site):
        with patch.object(j, "save_odds_to_bq", return_value=2), \
             patch.object(j, "save_combo_odds_to_bq", side_effect=RuntimeError("bq")):
            assert j.scrape_odds_for_race("07264101", DATE, "p") is True

    def test_scrape_today_combo_odds_totals_saved_rows(self, fake_site):
        with patch.object(j, "save_combo_odds_to_bq", return_value=4) as save_combo:
            assert j.scrape_today_combo_odds(DATE, project_id="p") == 4
        # 組み合わせページがあるのは 07264101 だけ（07264111 はワイドのみ・パース結果は空）
        assert save_combo.call_count == 1
