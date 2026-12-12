"""Yahoo!スポーツナビ オッズスクレイパーのテスト（Issue #547）"""

import datetime
from unittest.mock import MagicMock

import pytest

from src.automation.data import yahoo_odds_scraper as y

DATE = datetime.date(2026, 12, 12)

# 実ページ（2026-12-12 中山11R）の構造を縮めたもの
TANPUKU_HTML = """
<p>2026年12月12日（土）</p>
<table class="hr-tableValue"><tbody class="target_modules" id="raceodds_table">
<tr class="hr-tableValue__row">
 <td><span class="hr-icon__bracketNum">1</span></td><td>1</td><td><a>A</a></td>
 <td><span>9.2</span></td><td><span>2.6</span> - <span>4.0</span></td></tr>
<tr class="hr-tableValue__row">
 <td><span>1</span></td><td>2</td><td><a>B</a></td>
 <td><span>1,234.5</span></td><td><span>99.1</span> - <span>150.2</span></td></tr>
<tr class="hr-tableValue__row">
 <td><span>2</span></td><td>3</td><td><a>C</a></td><td>****</td><td>****</td></tr>
</tbody></table>
<!-- 枠連の表（単複の表として読まないこと） -->
<table class="hr-tableLeftTop hr-tableLeftTop--oddsW"><thead><tr><th><span>1</span></th></tr></thead>
<tbody><tr><th>1</th><td><p><span>516.8</span></p></td></tr></tbody></table>
"""

UMAREN_HTML = """
<p>2026年12月12日（土）</p>
<table class="hr-tableLeftTop hr-tableLeftTop--oddsW"><thead><tr><th colspan="2">1</th></tr></thead>
<tbody>
<tr><th scope="row">2</th><td><p><span>415.6</span></p></td></tr>
<tr><th scope="row">3</th><td><p><span>110.4</span></p></td></tr>
</tbody></table>
<table class="hr-tableLeftTop hr-tableLeftTop--oddsW"><thead><tr><th colspan="2">2</th></tr></thead>
<tbody><tr><th scope="row">3</th><td><p><span>****</span></p></td></tr></tbody></table>
"""

WIDE_HTML = """
<p>2026年12月12日（土）</p>
<table class="hr-tableLeftTop hr-tableLeftTop--oddsW"><thead><tr><th colspan="2">1</th></tr></thead>
<tbody>
<tr><th scope="row">2</th><td><span>98.1</span><span>-</span><span>100.0</span></td></tr>
<tr><th scope="row">3</th><td><span>29.9</span><span>-</span><span>31.7</span></td></tr>
</tbody></table>
"""


class TestRaceId:
    def test_to_yahoo_race_id(self):
        assert y.to_yahoo_race_id("06265311") == "2606050311"

    def test_hex_kai_day(self):
        # 回・日が10以上（16進 a〜）でも2桁の10進になる
        assert y.to_yahoo_race_id("09263a12") == "2609031012"

    def test_invalid_length(self):
        with pytest.raises(ValueError):
            y.to_yahoo_race_id("0626531")


class TestParse:
    def test_tanpuku(self):
        df = y.parse_tanpuku_html(TANPUKU_HTML)
        assert df["horse_number"].tolist() == [1, 2]  # 取消（****）は除外
        assert df.loc[0, "win_odds"] == 9.2
        assert (df.loc[0, "place_odds_min"], df.loc[0, "place_odds_max"]) == (2.6, 4.0)
        assert df.loc[1, "win_odds"] == 1234.5

    def test_tanpuku_without_table(self):
        assert y.parse_tanpuku_html("<html></html>").empty

    def test_umaren(self):
        df = y.parse_combo_html(UMAREN_HTML, "umaren")
        assert df[["horse_number_1", "horse_number_2", "odds"]].values.tolist() == [[1, 2, 415.6], [1, 3, 110.4]]
        assert set(df["ticket_type"]) == {"umaren"}

    def test_wide_uses_lower_bound(self):
        df = y.parse_combo_html(WIDE_HTML, "wide")
        assert df["odds"].tolist() == [98.1, 29.9]

    def test_is_page_for_date(self):
        assert y.is_page_for_date(TANPUKU_HTML, DATE)
        assert not y.is_page_for_date(TANPUKU_HTML, datetime.date(2026, 12, 13))


def _session_returning(pages: dict[str, str]) -> MagicMock:
    def get(url, timeout):
        resp = MagicMock()
        resp.text = next(html for key, html in pages.items() if f"/odds/{key}/" in url)
        return resp

    session = MagicMock()
    session.get.side_effect = get
    return session


class TestFetch:
    def test_fetch_tanpuku_adds_keys(self):
        session = _session_returning({"tfw": TANPUKU_HTML})
        now = datetime.datetime(2026, 12, 12, 5, 0, tzinfo=datetime.timezone.utc)
        df = y.fetch_tanpuku(session, "06265311", DATE, now)
        assert set(df["race_id"]) == {"06265311"}
        assert set(df["race_date"]) == {DATE}
        assert session.get.call_args[0][0].endswith("/odds/tfw/2606050311")

    def test_fetch_tanpuku_rejects_other_date(self):
        session = _session_returning({"tfw": TANPUKU_HTML})
        df = y.fetch_tanpuku(session, "06265311", datetime.date(2026, 12, 13), None)
        assert df.empty

    def test_fetch_combo(self, monkeypatch):
        monkeypatch.setattr(y.time, "sleep", lambda s: None)
        session = _session_returning({"ur": UMAREN_HTML, "wide": WIDE_HTML})
        df = y.fetch_combo(session, "06265311", DATE, ["b4", "b5", "b7"])
        assert sorted(set(df["ticket_type"])) == ["umaren", "wide"]
        assert session.get.call_count == 2  # 未対応の b7 は取りに行かない

    def test_http_error_propagates(self):
        session = MagicMock()
        session.get.return_value.raise_for_status.side_effect = y.requests.HTTPError("403")
        with pytest.raises(y.requests.HTTPError):
            y.fetch_tanpuku(session, "06265311", DATE, None)
