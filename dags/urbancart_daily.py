"""
UrbanCart daily sales pipeline (Week 3).

Every day at 06:00 Tashkent time, load yesterday's POS files into the warehouse, check the data
quality, publish the mart and write the daily report.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import DAG

TZ = "Asia/Tashkent"

with DAG(
    dag_id="urbancart_daily",
    description="Load yesterday's POS files, check them, publish the mart and the report",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 12, 2, tz=TZ),
    end_date=pendulum.datetime(2026, 12, 15, 6, tz=TZ),
    catchup=True,
    max_active_runs=1,
    default_args={"owner": "data-team", "retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["urbancart"],
) as dag:
    pass
