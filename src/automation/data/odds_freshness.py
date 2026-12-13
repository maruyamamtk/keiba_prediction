"""
発走前のオッズが取れていないレースの検知（Issue #554）

購入の tick（発走2〜7分前）はレースごとにオッズを取り直す。取り直しに失敗すると、
購入の判断は朝（8:15）のオッズのまま進み、購入を逃しやすい。
2026-11-08（netkeiba）・12-05（netkeiba の 403）・12-12（JRA の 403）は、
取得元の拒否が何時間も続いたのに誰も気づかなかった。

当日のうち「発走前のオッズが取れないまま購入の判断に進んだレース」の数が
STALE_ODDS_ALERT_THRESHOLD に達した tick で、一度だけ LINE に通知する。
"""

import datetime
import logging

from google.cloud import bigquery

logger = logging.getLogger(__name__)

# 通知するレース数。9/28〜12/13 の土日は、取得が止まった日を除くと 0 件だった
STALE_ODDS_ALERT_THRESHOLD = 3

# 発走のこの分数より前に取ったオッズは「発走前のオッズではない」とみなす。
# 購入の tick は発走2〜7分前に取り直すので、成功していれば必ずこれより後になる
FRESH_MINUTES_BEFORE_START = 10


def count_stale_odds_races(
    project_id: str,
    target_date: datetime.date,
    until: datetime.datetime,
) -> int:
    """
    当日、発走時刻が until 以前のレースのうち、発走前のオッズが取れていないレースを数える

    「取れていない」= predictions.daily_odds の最後の取得時刻が発走の
    FRESH_MINUTES_BEFORE_START 分前より前、またはオッズが1件もない。

    Args:
        until: タイムゾーン付きの時刻。購入の窓の上端（今の tick で取り直したレースまで含める）
    """
    client = bigquery.Client(project=project_id)
    query = f"""
        WITH races AS (
          SELECT race_id,
                 TIMESTAMP(DATETIME(race_date, SAFE.PARSE_TIME('%H%M', ANY_VALUE(start_time))),
                           'Asia/Tokyo') AS start_ts
          FROM `{project_id}.raw.race_info`
          WHERE race_date = @race_date AND start_time IS NOT NULL
          GROUP BY race_id, race_date
        ),
        odds AS (
          SELECT race_id, MAX(scraped_at) AS last_scraped_at
          FROM `{project_id}.predictions.daily_odds`
          WHERE race_date = @race_date
          GROUP BY race_id
        )
        SELECT COUNT(*) AS n
        FROM races LEFT JOIN odds USING (race_id)
        WHERE races.start_ts IS NOT NULL
          AND races.start_ts <= @until
          AND (odds.last_scraped_at IS NULL
               OR odds.last_scraped_at
                  < TIMESTAMP_SUB(races.start_ts, INTERVAL {FRESH_MINUTES_BEFORE_START} MINUTE))
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("race_date", "DATE", target_date.isoformat()),
            bigquery.ScalarQueryParameter("until", "TIMESTAMP", until),
        ]
    )
    rows = list(client.query(query, job_config=job_config).result())
    return int(rows[0]["n"]) if rows else 0


def crossed_alert_threshold(
    stale_total: int,
    failed_now: int,
    threshold: int = STALE_ODDS_ALERT_THRESHOLD,
) -> bool:
    """
    この tick の失敗で、当日の件数が初めて threshold に達したか

    取れなかったレースは必ずどれかの tick の失敗なので、件数が threshold を
    またぐ tick はその日に一度だけになる（通知を状態なしで一度に絞れる）。
    """
    return failed_now > 0 and stale_total - failed_now < threshold <= stale_total


def build_stale_odds_alert(
    target_date: datetime.date,
    stale_total: int,
    failed_races: list[dict],
    sources: str,
) -> str:
    """LINE に送る通知文"""
    names = "、".join(
        f"{r.get('venue_name', '')}{r.get('race_number', '')}R" for r in failed_races
    )
    return (
        f"【警告】発走前のオッズが取れていません（{target_date}）\n"
        f"発走前のオッズが取れないまま購入の判断に進んだレースが {stale_total}件 になりました"
        f"（今回: {names}）。\n"
        f"朝のオッズで判断するため、購入を逃しやすくなっています。"
        f"取得元（ODDS_SOURCES={sources}）の拒否（403/429）や HTML の変化を"
        f" Cloud Run のログで確認してください。"
    )
