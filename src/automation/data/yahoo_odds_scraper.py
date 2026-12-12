"""
Yahoo!スポーツナビ（競馬）オッズスクレイパー（Issue #547）

JRA公式が 2026-12-12 からオッズ取得に 403 を返すようになったため、取得元の
1番手として使う。取得元の切り替えは odds_sources.py が行い、このモジュールは
1レース分のページを読んでパースすることだけを担う。

取得方法:
  https://sports.yahoo.co.jp/keiba/race/odds/{種別}/{yahoo_race_id} は静的HTML
  （UTF-8）でログイン不要。
    種別: tfw=単勝・複勝・枠連, ur=馬連, wide=ワイド

race_id の対応:
  JRDB  : {場PP}{YY}{回(16進)}{日(16進)}{RR}   例 06265311
  Yahoo : {YY}{場PP}{回2桁}{日2桁}{RR}          例 2606050311
"""

import datetime
import logging
import re
import time

import pandas as pd
import requests
from bs4 import BeautifulSoup

from src.automation.data.netkeiba_scraper import _EMPTY_COMBO_COLUMNS, _EMPTY_ODDS_COLUMNS

logger = logging.getLogger(__name__)

YAHOO_ODDS_URL = "https://sports.yahoo.co.jp/keiba/race/odds/{page}/{race_id}"
USER_AGENT = "keiba-odds-client/1.0"
REQUEST_TIMEOUT_SEC = 20

PAGE_TANPUKU = "tfw"
# netkeiba 互換の券種コード → (Yahoo のページ種別, BQ の ticket_type)
COMBO_PAGES: dict[str, tuple[str, str]] = {
    "b4": ("ur", "umaren"),
    "b5": ("wide", "wide"),
}

_ODDS_RANGE_RE = re.compile(r"^([\d.,]+)\s*-\s*([\d.,]+)$")


# ---------------------------------------------------------------------------
# 純粋関数
# ---------------------------------------------------------------------------

def to_yahoo_race_id(jrdb_race_id: str) -> str:
    """JRDB 形式の race_id（8文字）を Yahoo 形式（10桁）に変換する"""
    if len(jrdb_race_id) != 8:
        raise ValueError(f"JRDB race_id は8文字: {jrdb_race_id!r}")
    venue, yy = jrdb_race_id[0:2], jrdb_race_id[2:4]
    kai, day = int(jrdb_race_id[4], 16), int(jrdb_race_id[5], 16)
    race = jrdb_race_id[6:8]
    return f"{yy}{venue}{kai:02d}{day:02d}{race}"


def _to_float(text: str) -> float | None:
    try:
        return float(text.replace(",", ""))
    except ValueError:
        return None


def _parse_range(text: str) -> tuple[float | None, float | None]:
    """'12.5-16.8' → (12.5, 16.8)、'6.2' → (6.2, 6.2)、'****' → (None, None)"""
    text = text.strip()
    m = _ODDS_RANGE_RE.match(text)
    if m:
        return _to_float(m.group(1)), _to_float(m.group(2))
    v = _to_float(text)
    return v, v


def is_page_for_date(html: str, race_date: datetime.date) -> bool:
    """ページに開催日（例 '2026年12月12日'）が書かれているか。別の日のページを誤って読まないための確認"""
    return f"{race_date.year}年{race_date.month}月{race_date.day}日" in html


def parse_tanpuku_html(html: str) -> pd.DataFrame:
    """
    単勝・複勝ページ（tfw）をパースする

    <tbody id="raceodds_table"> の各行は td が [枠, 馬番, 馬名, 単勝, 複勝]。
    取消・除外（'****'）など数値でない馬はスキップする。

    Returns:
        DataFrame[horse_number, win_odds, place_odds_min, place_odds_max]
    """
    soup = BeautifulSoup(html, "lxml")
    tbody = soup.find("tbody", id="raceodds_table")
    if tbody is None:
        return pd.DataFrame(columns=_EMPTY_ODDS_COLUMNS)

    rows = []
    for tr in tbody.find_all("tr"):
        tds = tr.find_all("td")
        if len(tds) < 5:
            continue
        num_text = tds[1].get_text(strip=True)
        if not num_text.isdigit():
            continue
        win = _to_float(tds[3].get_text(strip=True))
        place_min, place_max = _parse_range(tds[4].get_text(strip=True))
        if win is None and place_min is None:
            continue
        rows.append({
            "horse_number": int(num_text),
            "win_odds": win,
            "place_odds_min": place_min,
            "place_odds_max": place_max,
        })

    if not rows:
        return pd.DataFrame(columns=_EMPTY_ODDS_COLUMNS)
    return pd.DataFrame(rows).sort_values("horse_number").reset_index(drop=True)


def parse_combo_html(html: str, ticket_type: str) -> pd.DataFrame:
    """
    馬連（ur）・ワイド（wide）ページをパースする

    「1頭目の馬番」ごとに <table class="hr-tableLeftTop--oddsW"> があり、
    thead の th が1頭目、tbody の各行の th が2頭目、td がオッズ。
    ワイドは幅（'98.1-100.0'）で表示されるので下限を odds にする（JRA実装と同じ）。

    Args:
        ticket_type: BQ の ticket_type（'umaren' / 'wide'）

    Returns:
        DataFrame[ticket_type, horse_number_1, horse_number_2, horse_number_3, odds]
    """
    soup = BeautifulSoup(html, "lxml")
    rows = []
    for table in soup.find_all("table", class_="hr-tableLeftTop--oddsW"):
        head = table.find("thead")
        h1_text = head.get_text(strip=True) if head else ""
        if not h1_text.isdigit():
            continue
        h1 = int(h1_text)
        body = table.find("tbody") or table
        for tr in body.find_all("tr"):
            th, td = tr.find("th"), tr.find("td")
            if th is None or td is None:
                continue
            h2_text = th.get_text(strip=True)
            if not h2_text.isdigit():
                continue
            odds, _ = _parse_range(td.get_text(strip=True))
            if odds is None or odds <= 1.0:
                continue
            rows.append({
                "ticket_type": ticket_type,
                "horse_number_1": h1,
                "horse_number_2": int(h2_text),
                "horse_number_3": None,
                "odds": odds,
            })

    if not rows:
        return pd.DataFrame(columns=_EMPTY_COMBO_COLUMNS)
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# 取得
# ---------------------------------------------------------------------------

def new_session() -> requests.Session:
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})
    return session


def _get(session: requests.Session, page: str, jrdb_race_id: str) -> str:
    """ページを GET してHTMLを返す。HTTPエラーは例外（requests.HTTPError）を送出する"""
    url = YAHOO_ODDS_URL.format(page=page, race_id=to_yahoo_race_id(jrdb_race_id))
    resp = session.get(url, timeout=REQUEST_TIMEOUT_SEC)
    resp.raise_for_status()
    resp.encoding = "utf-8"
    return resp.text


def fetch_tanpuku(
    session: requests.Session,
    jrdb_race_id: str,
    race_date: datetime.date,
    scraped_at: datetime.datetime,
) -> pd.DataFrame:
    """
    1レースの単複オッズを取得する

    Returns:
        DataFrame[race_id, race_date, horse_number, win_odds, place_odds_min, place_odds_max, scraped_at]
        ページの開催日が race_date と違う、または表が空のときは空の DataFrame
    """
    html = _get(session, PAGE_TANPUKU, jrdb_race_id)
    if not is_page_for_date(html, race_date):
        logger.warning(f"race_id={jrdb_race_id}: Yahooのページの開催日が {race_date} ではありません")
        return pd.DataFrame(columns=_EMPTY_ODDS_COLUMNS)
    df = parse_tanpuku_html(html)
    if df.empty:
        return df
    df.insert(0, "race_date", race_date)
    df.insert(0, "race_id", jrdb_race_id)
    df["scraped_at"] = scraped_at
    return df


def fetch_combo(
    session: requests.Session,
    jrdb_race_id: str,
    race_date: datetime.date,
    ticket_types: list[str],
    sleep_sec: float = 1.0,
) -> pd.DataFrame:
    """
    1レースの組み合わせオッズ（馬連・ワイド）を取得する

    Args:
        ticket_types: netkeiba 互換コード（b4=馬連, b5=ワイド）。未対応のコードは無視する

    Returns:
        DataFrame[ticket_type, horse_number_1, horse_number_2, horse_number_3, odds]
    """
    frames = []
    first = True
    for ttype in ticket_types:
        if ttype not in COMBO_PAGES:
            logger.debug(f"Yahoo未対応の券種をスキップ: {ttype}")
            continue
        page, bq_type = COMBO_PAGES[ttype]
        if not first:
            time.sleep(sleep_sec)
        first = False
        html = _get(session, page, jrdb_race_id)
        if not is_page_for_date(html, race_date):
            logger.warning(f"race_id={jrdb_race_id}: Yahooの{bq_type}ページの開催日が {race_date} ではありません")
            continue
        df = parse_combo_html(html, bq_type)
        if not df.empty:
            frames.append(df)
    if not frames:
        return pd.DataFrame(columns=_EMPTY_COMBO_COLUMNS)
    return pd.concat(frames, ignore_index=True)
