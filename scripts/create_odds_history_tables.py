"""オッズの履歴テーブルを作る（Issue #540）。

predictions.daily_odds / daily_odds_combo は race_id＋馬番（組み合わせ）で上書きされるため、
取った時刻ごとのオッズを残す追記のみの履歴テーブルを作る。何度実行しても同じ（IF NOT EXISTS）。

usage:
  .venv/bin/python scripts/create_odds_history_tables.py [--project-id <id>]
"""

import argparse
import os

from google.cloud import bigquery

DDL = {
    "daily_odds_history": """
        race_id STRING NOT NULL, race_date DATE NOT NULL, horse_number INT64 NOT NULL,
        win_odds FLOAT64, place_odds_min FLOAT64, place_odds_max FLOAT64, scraped_at TIMESTAMP NOT NULL""",
    "daily_odds_combo_history": """
        race_id STRING NOT NULL, race_date DATE NOT NULL, ticket_type STRING NOT NULL,
        horse_number_1 INT64 NOT NULL, horse_number_2 INT64 NOT NULL, horse_number_3 INT64,
        odds FLOAT64, scraped_at TIMESTAMP NOT NULL""",
}


def build_sql(project_id: str, table: str) -> str:
    return (f"CREATE TABLE IF NOT EXISTS `{project_id}.predictions.{table}` ({DDL[table]}) "
            f"PARTITION BY race_date CLUSTER BY race_id "
            f"OPTIONS (description = 'オッズを取った時刻ごとの履歴（追記のみ・Issue #540）')")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--project-id", default=os.environ.get("GCP_PROJECT_ID", "keiba-prediction-1768734113"))
    a = ap.parse_args()
    client = bigquery.Client(project=a.project_id)
    for table in DDL:
        client.query(build_sql(a.project_id, table)).result()
        print("ok", table, flush=True)


if __name__ == "__main__":
    main()
