"""
JRA公式サイト オッズスクレイパー（Issue #505）

netkeiba が 2026-12-05 からヘッドレスChromiumに403を返すようになったため、
オッズの取得元を JRA公式サイトに切り替える。公開関数は netkeiba_scraper と
同じシグネチャにしてあり、呼び出し側は import 先を変えるだけで済む。

取得方法:
  https://www.jra.go.jp/JRADB/accessO.html に cname を POST すると静的HTML
  （Shift_JIS）が返る。ブラウザは不要。robots.txt は全ページ許可。

cname の構造（末尾 /XX はサーバ側のチェックサムなので自前で組み立てられない。
開催選択 → 開催場 → 各レースとリンクをたどって取得する）:
  開催選択: pw15oli00/6D
  開催場  : pw15orl00{PP}{YYYY}{KK}{DD}{YYYYMMDD}/XX
  レース  : pw15{T}ouS3{PP}{YYYY}{KK}{DD}{RR}{YYYYMMDD}Z/XX
    T: 1=単勝・複勝, 3=枠連, 4=馬連, 5=ワイド, 6=馬単, 8=三連単
    PP=競馬場コード（JRDBと同一）, KK=回, DD=日, RR=レース番号

JRDB race_id への変換: {PP}{YY}{回(16進小文字)}{日(16進小文字)}{RR}
"""

import datetime
import logging
import re
import time

import pandas as pd
import requests
from bs4 import BeautifulSoup

from src.automation.data.netkeiba_scraper import (
    _EMPTY_COMBO_COLUMNS,
    _EMPTY_ODDS_COLUMNS,
    save_combo_odds_to_bq,
    save_odds_to_bq,
)

logger = logging.getLogger(__name__)

JRA_ODDS_URL = "https://www.jra.go.jp/JRADB/accessO.html"
TOP_CNAME = "pw15oli00/6D"
USER_AGENT = "keiba-odds-client/1.0"
REQUEST_TIMEOUT_SEC = 20

PAGE_TANPUKU = "1"

# netkeiba 互換の ticket_type コード → (JRAページ種別, BQの ticket_type)
# 三連複(b7)は JRA の馬番順ページへのリンクがなく、本番戦略でも除外しているため未対応
COMBO_PAGES: dict[str, tuple[str, str]] = {
    "b4": ("4", "umaren"),
    "b5": ("5", "wide"),
    "b6": ("6", "umatan"),
}
DEFAULT_COMBO_TICKET_TYPES = ["b4", "b5"]

_VENUE_RE = re.compile(r"pw15orl00(\d{2})(\d{4})(\d{2})(\d{2})(\d{8})/[0-9A-F]{2}")
_RACE_RE = re.compile(r"pw15(\d)ouS3(\d{2})(\d{4})(\d{2})(\d{2})(\d{2})(\d{8})Z/[0-9A-F]{2}")
_ODDS_RANGE_RE = re.compile(r"^([\d.]+)\s*-\s*([\d.]+)$")


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------

def _new_session() -> requests.Session:
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})
    return session


def _post(session: requests.Session, cname: str) -> str:
    """cname を POST してHTML（Shift_JIS → str）を返す。HTTPエラーは例外を送出する"""
    resp = session.post(JRA_ODDS_URL, data={"cname": cname}, timeout=REQUEST_TIMEOUT_SEC)
    resp.raise_for_status()
    return resp.content.decode("cp932", errors="replace")


# ---------------------------------------------------------------------------
# cname のパース（純粋関数）
# ---------------------------------------------------------------------------

def to_jrdb_race_id(venue_code: str, year: str, kai: int, day: int, race_number: int) -> str:
    """開催情報を JRDB 形式の race_id（8文字）に変換する"""
    return f"{venue_code}{year[2:]}{kai:x}{day:x}{race_number:02d}"


def parse_venue_cnames(html: str, date: datetime.date) -> list[str]:
    """開催選択ページから、指定日の開催場ページの cname を返す"""
    date_str = date.strftime("%Y%m%d")
    found = {m.group(0) for m in _VENUE_RE.finditer(html) if m.group(5) == date_str}
    return sorted(found)


def parse_race_cnames(html: str, date: datetime.date) -> dict[str, dict[str, str]]:
    """
    HTML中のレースページの cname を {jrdb_race_id: {ページ種別: cname}} にまとめる

    指定日以外のレース（翌日分など）は除外する。
    """
    date_str = date.strftime("%Y%m%d")
    result: dict[str, dict[str, str]] = {}
    for m in _RACE_RE.finditer(html):
        page, venue, year, kai, day, race, cdate = m.groups()
        if cdate != date_str:
            continue
        race_id = to_jrdb_race_id(venue, year, int(kai), int(day), int(race))
        result.setdefault(race_id, {})[page] = m.group(0)
    return result


# ---------------------------------------------------------------------------
# オッズページのパース（純粋関数）
# ---------------------------------------------------------------------------

def _to_float(text: str) -> float | None:
    try:
        return float(text.replace(",", ""))
    except ValueError:
        return None


def _parse_range(text: str) -> tuple[float | None, float | None]:
    """'2.3 - 3.0' → (2.3, 3.0)、'2.3' → (2.3, 2.3)、数値でなければ (None, None)"""
    text = text.strip()
    m = _ODDS_RANGE_RE.match(text)
    if m:
        return _to_float(m.group(1)), _to_float(m.group(2))
    v = _to_float(text)
    return v, v


def parse_tanpuku_html(html: str) -> pd.DataFrame:
    """
    単勝・複勝オッズページ（pw151）をパースする

    <table class="tanpuku"> の各行の td.num / td.odds_tan / td.odds_fuku を読む。
    取消・除外など数値でない馬はスキップする。

    Returns:
        DataFrame[horse_number, win_odds, place_odds_min, place_odds_max]
    """
    soup = BeautifulSoup(html, "lxml")
    table = soup.find("table", class_="tanpuku")
    if table is None:
        return pd.DataFrame(columns=_EMPTY_ODDS_COLUMNS)

    rows = []
    for tr in table.find_all("tr"):
        num_td = tr.find("td", class_="num")
        tan_td = tr.find("td", class_="odds_tan")
        fuku_td = tr.find("td", class_="odds_fuku")
        if num_td is None or tan_td is None:
            continue
        num_text = num_td.get_text(strip=True)
        if not num_text.isdigit():
            continue
        win = _to_float(tan_td.get_text(strip=True))
        place_min, place_max = _parse_range(fuku_td.get_text(strip=True)) if fuku_td else (None, None)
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
    2頭の組み合わせオッズページ（馬連 pw154 / ワイド pw155 / 馬単 pw156）をパースする

    馬番順ページは「1頭目の馬番」ごとに表があり、caption が1頭目、各行の
    th が2頭目、td がオッズ。ワイドは幅（'6.0 - 6.6'）で表示されるので、
    下限を odds とする（保守的な値）。

    Args:
        ticket_type: BQ の ticket_type（'umaren' / 'wide' / 'umatan'）

    Returns:
        DataFrame[ticket_type, horse_number_1, horse_number_2, horse_number_3, odds]
    """
    soup = BeautifulSoup(html, "lxml")
    rows = []
    for table in soup.find_all("table", class_=ticket_type):
        caption = table.caption.get_text(strip=True) if table.caption else ""
        if not caption.isdigit():
            continue
        h1 = int(caption)
        for tr in table.find_all("tr"):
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

def get_race_index(
    date: datetime.date,
    session: requests.Session | None = None,
    sleep_sec: float = 1.0,
) -> dict[str, dict[str, str]]:
    """
    指定日の全レースについて {jrdb_race_id: {ページ種別: cname}} を返す

    開催選択ページ → 指定日の各開催場ページとたどる。開催がない日は空の dict。
    """
    session = session or _new_session()
    top_html = _post(session, TOP_CNAME)
    index = parse_race_cnames(top_html, date)
    for venue_cname in parse_venue_cnames(top_html, date):
        time.sleep(sleep_sec)
        for race_id, pages in parse_race_cnames(_post(session, venue_cname), date).items():
            index.setdefault(race_id, {}).update(pages)
    logger.info(f"JRAレース一覧取得: {date} {len(index)}レース")
    return index


def _fetch_tanpuku(session, cname: str, race_id: str, race_date, scraped_at) -> pd.DataFrame:
    df = parse_tanpuku_html(_post(session, cname))
    if df.empty:
        return df
    df.insert(0, "race_date", race_date)
    df.insert(0, "race_id", race_id)
    df["scraped_at"] = scraped_at
    return df


def _fetch_combo(session, pages: dict[str, str], ticket_types: list[str], sleep_sec: float) -> pd.DataFrame:
    frames = []
    for i, ttype in enumerate(ticket_types):
        if ttype not in COMBO_PAGES:
            logger.debug(f"JRA未対応の券種をスキップ: {ttype}")
            continue
        page, bq_type = COMBO_PAGES[ttype]
        cname = pages.get(page)
        if cname is None:
            continue
        if i > 0:
            time.sleep(sleep_sec)
        df = parse_combo_html(_post(session, cname), bq_type)
        if not df.empty:
            frames.append(df)
    if not frames:
        return pd.DataFrame(columns=_EMPTY_COMBO_COLUMNS)
    return pd.concat(frames, ignore_index=True)


def scrape_today_odds(
    date: datetime.date,
    project_id: str,
    sleep_sec: float = 1.0,
) -> pd.DataFrame:
    """
    当日の全レースの単勝・複勝オッズを取得する（netkeiba_scraper.scrape_today_odds 互換）

    Returns:
        DataFrame[race_id, race_date, horse_number, win_odds, place_odds_min, place_odds_max, scraped_at]
        取得できなかった場合は空の DataFrame
    """
    session = _new_session()
    scraped_at = datetime.datetime.now(datetime.timezone.utc)
    try:
        index = get_race_index(date, session=session, sleep_sec=sleep_sec)
    except Exception as e:
        logger.error(f"JRAレース一覧の取得に失敗: {date}, {e}")
        return pd.DataFrame()
    if not index:
        logger.warning(f"当日のレースが見つかりません: {date}")
        return pd.DataFrame()

    frames = []
    for race_id in sorted(index):
        cname = index[race_id].get(PAGE_TANPUKU)
        if cname is None:
            logger.warning(f"race_id={race_id}: 単複オッズのページが見つかりません")
            continue
        time.sleep(sleep_sec)
        try:
            df = _fetch_tanpuku(session, cname, race_id, date, scraped_at)
        except Exception as e:
            logger.warning(f"race_id={race_id}: 単複オッズの取得に失敗: {e}")
            continue
        if df.empty:
            logger.warning(f"race_id={race_id}: 単複オッズが空です")
            continue
        frames.append(df)

    if not frames:
        logger.warning("オッズを取得できたレースがありませんでした")
        return pd.DataFrame()
    result = pd.concat(frames, ignore_index=True)
    logger.info(f"JRA単複オッズ取得完了: {result['race_id'].nunique()}レース, {len(result)}頭")
    return result


def scrape_today_combo_odds(
    date: datetime.date,
    project_id: str,
    ticket_types: list[str] | None = None,
    sleep_sec: float = 1.0,
) -> int:
    """
    当日の全レースの組み合わせオッズを取得してBQに保存する（netkeiba_scraper 互換）

    Args:
        ticket_types: netkeiba 互換コード（b4=馬連, b5=ワイド, b6=馬単）。
                      None の場合は馬連・ワイド（本番戦略で使う券種）

    Returns:
        BQに保存した合計行数
    """
    ticket_types = ticket_types or DEFAULT_COMBO_TICKET_TYPES
    session = _new_session()
    scraped_at = datetime.datetime.now(datetime.timezone.utc)
    try:
        index = get_race_index(date, session=session, sleep_sec=sleep_sec)
    except Exception as e:
        logger.error(f"JRAレース一覧の取得に失敗: {date}, {e}")
        return 0

    total = 0
    for race_id in sorted(index):
        time.sleep(sleep_sec)
        try:
            combo_df = _fetch_combo(session, index[race_id], ticket_types, sleep_sec)
            if combo_df.empty:
                logger.warning(f"race_id={race_id}: 組み合わせオッズが取得できませんでした")
                continue
            total += save_combo_odds_to_bq(
                df=combo_df, race_id=race_id, race_date=date,
                scraped_at=scraped_at, project_id=project_id,
            )
        except Exception as e:
            logger.error(f"race_id={race_id}: 組み合わせオッズの取得・保存に失敗: {e}")
    logger.info(f"JRA組み合わせオッズ取得完了: 合計{total}件保存")
    return total


def scrape_odds_for_race(
    jrdb_race_id: str,
    race_date: datetime.date,
    project_id: str,
    ticket_types: list[str] | None = None,
    sleep_sec: float = 1.0,
) -> bool:
    """
    指定レースの単複・組み合わせオッズを取得してBQにUPSERTする（netkeiba_scraper 互換）

    Returns:
        単複オッズの取得・保存に成功した場合 True
        （組み合わせオッズの失敗は WARNING ログのみで成否に影響しない）
    """
    ticket_types = ticket_types or DEFAULT_COMBO_TICKET_TYPES
    session = _new_session()
    scraped_at = datetime.datetime.now(datetime.timezone.utc)

    try:
        pages = get_race_index(race_date, session=session, sleep_sec=sleep_sec).get(jrdb_race_id)
    except Exception as e:
        logger.warning(f"race_id={jrdb_race_id}: JRAレース一覧の取得に失敗: {e}")
        return False
    if not pages or PAGE_TANPUKU not in pages:
        logger.warning(f"race_id={jrdb_race_id}: JRAのオッズページが見つかりません")
        return False

    try:
        time.sleep(sleep_sec)
        odds_df = _fetch_tanpuku(session, pages[PAGE_TANPUKU], jrdb_race_id, race_date, scraped_at)
    except Exception as e:
        logger.warning(f"race_id={jrdb_race_id}: 単複オッズの取得に失敗: {e}")
        return False
    if odds_df.empty:
        logger.warning(f"race_id={jrdb_race_id}: 単複オッズが取得できませんでした")
        return False

    try:
        saved = save_odds_to_bq(odds_df, project_id=project_id)
        logger.info(f"race_id={jrdb_race_id}: 単複オッズ {saved}行をBQに保存")
    except Exception as e:
        logger.warning(f"race_id={jrdb_race_id}: 単複オッズのBQ保存失敗: {e}")
        return False

    try:
        time.sleep(sleep_sec)
        combo_df = _fetch_combo(session, pages, ticket_types, sleep_sec)
        if combo_df.empty:
            logger.warning(f"race_id={jrdb_race_id}: 組み合わせオッズが取得できませんでした（単複は保存済み）")
        else:
            save_combo_odds_to_bq(
                df=combo_df, race_id=jrdb_race_id, race_date=race_date,
                scraped_at=scraped_at, project_id=project_id,
            )
            logger.info(f"race_id={jrdb_race_id}: 組み合わせオッズ {len(combo_df)}行をBQに保存")
    except Exception as e:
        logger.warning(f"race_id={jrdb_race_id}: 組み合わせオッズ取得・保存失敗（単複は保存済み）: {e}")

    return True
