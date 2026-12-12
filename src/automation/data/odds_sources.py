"""
オッズ取得元の切り替え（Issue #547）

取得元を優先度順に試し、エラーまたは空の結果のときは次の取得元に切り替える。
公開関数は jra_odds_scraper / netkeiba_scraper と同じシグネチャなので、
呼び出し側は import 先を変えるだけで済む。

優先順位は環境変数 ODDS_SOURCES（カンマ区切り、既定 "yahoo,jra"）で変えられる。

拒否されたサイトに繰り返し送らないよう、HTTP 403/429 を返した取得元は
その呼び出しの残りでは使わない。ヘッダーの偽装などで拒否を回避することはしない。
"""

import datetime
import logging
import os
import time

import pandas as pd
import requests

from src.automation.data import jra_odds_scraper as jra
from src.automation.data import yahoo_odds_scraper as yahoo
from src.automation.data.netkeiba_scraper import (
    _EMPTY_COMBO_COLUMNS,
    _EMPTY_ODDS_COLUMNS,
    save_combo_odds_to_bq,
    save_odds_to_bq,
)

logger = logging.getLogger(__name__)

DEFAULT_SOURCES = "yahoo,jra"
DEFAULT_COMBO_TICKET_TYPES = ["b4", "b5"]
BLOCKED_STATUS_CODES = {403, 429}

__all__ = [
    "save_odds_to_bq",
    "scrape_odds_for_race",
    "scrape_today_combo_odds",
    "scrape_today_odds",
]


# ---------------------------------------------------------------------------
# 取得元
# ---------------------------------------------------------------------------

class YahooSource:
    """Yahoo!スポーツナビ。race_id から URL を組み立てられるので一覧の取得は不要"""

    name = "yahoo"

    def __init__(self, sleep_sec: float = 1.0):
        self.sleep_sec = sleep_sec
        self.session = yahoo.new_session()
        self.blocked = False

    def fetch_tanpuku(self, race_id, race_date, scraped_at) -> pd.DataFrame:
        return yahoo.fetch_tanpuku(self.session, race_id, race_date, scraped_at)

    def fetch_combo(self, race_id, race_date, ticket_types) -> pd.DataFrame:
        return yahoo.fetch_combo(self.session, race_id, race_date, ticket_types, self.sleep_sec)


class JraSource:
    """JRA公式。ページの cname にチェックサムが付くので、先に当日の一覧をたどる（1回だけ取得して使い回す）"""

    name = "jra"

    def __init__(self, sleep_sec: float = 1.0):
        self.sleep_sec = sleep_sec
        self.session = jra._new_session()
        self.blocked = False
        self._index: dict[datetime.date, dict[str, dict[str, str]]] = {}

    def _pages(self, race_id, race_date) -> dict[str, str]:
        if race_date not in self._index:
            self._index[race_date] = jra.get_race_index(
                race_date, session=self.session, sleep_sec=self.sleep_sec,
            )
        return self._index[race_date].get(race_id, {})

    def fetch_tanpuku(self, race_id, race_date, scraped_at) -> pd.DataFrame:
        cname = self._pages(race_id, race_date).get(jra.PAGE_TANPUKU)
        if cname is None:
            return pd.DataFrame(columns=_EMPTY_ODDS_COLUMNS)
        return jra._fetch_tanpuku(self.session, cname, race_id, race_date, scraped_at)

    def fetch_combo(self, race_id, race_date, ticket_types) -> pd.DataFrame:
        pages = self._pages(race_id, race_date)
        if not pages:
            return pd.DataFrame(columns=_EMPTY_COMBO_COLUMNS)
        return jra._fetch_combo(self.session, pages, ticket_types, self.sleep_sec)


SOURCE_CLASSES = {cls.name: cls for cls in (YahooSource, JraSource)}


def build_sources(sleep_sec: float = 1.0) -> list:
    """ODDS_SOURCES の順に取得元を作る。未知の名前は警告して無視する"""
    names = [n.strip() for n in os.environ.get("ODDS_SOURCES", DEFAULT_SOURCES).split(",") if n.strip()]
    sources = []
    for name in names:
        cls = SOURCE_CLASSES.get(name)
        if cls is None:
            logger.warning(f"未知のオッズ取得元を無視します: {name}")
            continue
        sources.append(cls(sleep_sec=sleep_sec))
    if not sources:
        raise ValueError(f"有効なオッズ取得元がありません: ODDS_SOURCES={names}")
    return sources


# ---------------------------------------------------------------------------
# 切り替え
# ---------------------------------------------------------------------------

def _is_blocked_error(e: Exception) -> bool:
    resp = getattr(e, "response", None)
    return isinstance(e, requests.HTTPError) and resp is not None and resp.status_code in BLOCKED_STATUS_CODES


def _try_sources(sources: list, race_id: str, what: str, call):
    """
    取得元を順に試し、最初に空でない DataFrame を返した (df, 取得元) を返す。全滅なら (None, None)

    403/429 を返した取得元は blocked にして以後スキップする。
    """
    for src in sources:
        if src.blocked:
            continue
        try:
            df = call(src)
        except Exception as e:
            if _is_blocked_error(e):
                src.blocked = True
                logger.warning(f"race_id={race_id}: {src.name} が{what}の取得を拒否しました（以後この取得元は使いません）: {e}")
            else:
                logger.warning(f"race_id={race_id}: {src.name} で{what}の取得に失敗: {e}")
            continue
        if df is not None and not df.empty:
            return df, src
        logger.warning(f"race_id={race_id}: {src.name} の{what}が空でした")
    return None, None


def _fetch_tanpuku(sources, race_id, race_date, scraped_at):
    return _try_sources(
        sources, race_id, "単複オッズ",
        lambda s: s.fetch_tanpuku(race_id, race_date, scraped_at),
    )


def _fetch_combo(sources, race_id, race_date, ticket_types, preferred=None) -> pd.DataFrame:
    """組み合わせオッズを取得する。単複が取れた取得元（preferred）を先に試す"""
    ordered = sources if preferred is None else [preferred] + [s for s in sources if s is not preferred]
    df, _ = _try_sources(
        ordered, race_id, "組み合わせオッズ",
        lambda s: s.fetch_combo(race_id, race_date, ticket_types),
    )
    return df if df is not None else pd.DataFrame(columns=_EMPTY_COMBO_COLUMNS)


# ---------------------------------------------------------------------------
# 公開関数
# ---------------------------------------------------------------------------

def fetch_race_ids(project_id: str, race_date: datetime.date) -> list[str]:
    """当日のレース一覧（JRDB race_id）を raw.race_info から取得する（取得元のサイトに依存しない）"""
    from google.cloud import bigquery

    client = bigquery.Client(project=project_id)
    query = f"""
        SELECT DISTINCT race_id
        FROM `{project_id}.raw.race_info`
        WHERE race_date = @race_date
        ORDER BY race_id
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("race_date", "DATE", race_date)]
    )
    return [row.race_id for row in client.query(query, job_config=job_config).result()]


def scrape_odds_for_race(
    jrdb_race_id: str,
    race_date: datetime.date,
    project_id: str,
    ticket_types: list[str] | None = None,
    sleep_sec: float = 1.0,
) -> bool:
    """
    指定レースの単複・組み合わせオッズを取得元を切り替えながら取得し、BQにUPSERTする

    Returns:
        単複オッズの取得・保存に成功した場合 True
        （組み合わせオッズの失敗は WARNING ログのみで成否に影響しない）
    """
    ticket_types = ticket_types or DEFAULT_COMBO_TICKET_TYPES
    sources = build_sources(sleep_sec)
    scraped_at = datetime.datetime.now(datetime.timezone.utc)

    odds_df, src = _fetch_tanpuku(sources, jrdb_race_id, race_date, scraped_at)
    if odds_df is None:
        logger.warning(f"race_id={jrdb_race_id}: すべての取得元で単複オッズが取れませんでした")
        return False

    try:
        saved = save_odds_to_bq(odds_df, project_id=project_id)
        logger.info(f"race_id={jrdb_race_id}: 単複オッズ {saved}行をBQに保存（取得元: {src.name}）")
    except Exception as e:
        logger.warning(f"race_id={jrdb_race_id}: 単複オッズのBQ保存失敗: {e}")
        return False

    try:
        time.sleep(sleep_sec)
        combo_df = _fetch_combo(sources, jrdb_race_id, race_date, ticket_types, preferred=src)
        if combo_df.empty:
            logger.warning(f"race_id={jrdb_race_id}: 組み合わせオッズが取得できませんでした（単複は保存済み）")
        else:
            save_combo_odds_to_bq(
                df=combo_df, race_id=jrdb_race_id, race_date=race_date,
                scraped_at=scraped_at, project_id=project_id,
            )
            logger.info(f"race_id={jrdb_race_id}: 組み合わせオッズ {len(combo_df)}行をBQに保存")
    except Exception as e:
        logger.warning(f"race_id={jrdb_race_id}: 組み合わせオッズの保存失敗（単複は保存済み）: {e}")

    return True


def scrape_today_odds(
    date: datetime.date,
    project_id: str,
    sleep_sec: float = 1.0,
) -> pd.DataFrame:
    """
    当日の全レースの単複オッズを取得元を切り替えながら取得する（BQ保存は呼び出し側）

    Returns:
        DataFrame[race_id, race_date, horse_number, win_odds, place_odds_min, place_odds_max, scraped_at]
        取得できなかった場合は空の DataFrame
    """
    try:
        race_ids = fetch_race_ids(project_id, date)
    except Exception as e:
        logger.error(f"レース一覧の取得に失敗: {date}, {e}")
        return pd.DataFrame()
    if not race_ids:
        logger.warning(f"当日のレースが raw.race_info にありません: {date}")
        return pd.DataFrame()

    sources = build_sources(sleep_sec)
    scraped_at = datetime.datetime.now(datetime.timezone.utc)
    frames, used = [], {}
    for i, race_id in enumerate(race_ids):
        if i > 0:
            time.sleep(sleep_sec)
        df, src = _fetch_tanpuku(sources, race_id, date, scraped_at)
        if df is None:
            continue
        frames.append(df)
        used[src.name] = used.get(src.name, 0) + 1

    if not frames:
        logger.warning(f"すべての取得元でオッズを取得できませんでした: {date}, {len(race_ids)}レース")
        return pd.DataFrame()
    result = pd.concat(frames, ignore_index=True)
    logger.info(
        f"単複オッズ取得完了: {result['race_id'].nunique()}/{len(race_ids)}レース, "
        f"{len(result)}頭, 取得元別={used}"
    )
    return result


def scrape_today_combo_odds(
    date: datetime.date,
    project_id: str,
    ticket_types: list[str] | None = None,
    sleep_sec: float = 1.0,
) -> int:
    """
    当日の全レースの組み合わせオッズを取得元を切り替えながら取得し、BQに保存する

    Returns:
        BQに保存した合計行数
    """
    ticket_types = ticket_types or DEFAULT_COMBO_TICKET_TYPES
    try:
        race_ids = fetch_race_ids(project_id, date)
    except Exception as e:
        logger.error(f"レース一覧の取得に失敗: {date}, {e}")
        return 0

    sources = build_sources(sleep_sec)
    scraped_at = datetime.datetime.now(datetime.timezone.utc)
    total = 0
    for i, race_id in enumerate(race_ids):
        if i > 0:
            time.sleep(sleep_sec)
        combo_df = _fetch_combo(sources, race_id, date, ticket_types)
        if combo_df.empty:
            continue
        try:
            total += save_combo_odds_to_bq(
                df=combo_df, race_id=race_id, race_date=date,
                scraped_at=scraped_at, project_id=project_id,
            )
        except Exception as e:
            logger.error(f"race_id={race_id}: 組み合わせオッズの保存に失敗: {e}")
    logger.info(f"組み合わせオッズ取得完了: 合計{total}件保存")
    return total
