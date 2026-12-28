"""
UrbanCart daily sales pipeline (Week 3).

Every day at 06:00 Tashkent time, load yesterday's POS files into the warehouse, check the data
quality, publish the mart and write the daily report.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, Variable, task
from airflow.sdk.exceptions import AirflowFailException

TZ = "Asia/Tashkent"
DEFAULTS = {
    "urbancart_landing_dir": "/opt/airflow/data/landing",
    "urbancart_reports_dir": "/opt/airflow/reports",
    "urbancart_min_store_share": "0.8",
    "urbancart_max_reject_rate": "0.05",
}


def setting(name: str) -> str:
    return Variable.get(name, default=DEFAULTS[name])


def business_date_for(logical_date):
    """The 06:00 run of day D loads business day D - 1, which ended at 04:00 that morning."""
    return pendulum.instance(logical_date).in_timezone(TZ).date().subtract(days=1)


def warehouse_connection():
    from contextlib import closing

    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return closing(PostgresHook(postgres_conn_id="urbancart_dw").get_conn())


def enough_stores_arrived(logical_date) -> bool:
    from urbancart import files

    return files.sales_ready(
        setting("urbancart_landing_dir"),
        business_date_for(logical_date),
        float(setting("urbancart_min_store_share")),
    )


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
    wait_for_sales = PythonSensor(
        task_id="wait_for_sales",
        python_callable=enough_stores_arrived,
        mode="reschedule",
        poke_interval=10 * 60,
        timeout=3 * 60 * 60,
    )

    @task
    def create_tables():
        from urbancart import warehouse

        with warehouse_connection() as conn:
            warehouse.create_tables(conn)

    @task
    def load_sales(logical_date=None) -> dict:
        from urbancart import files, transform, warehouse

        landing_dir = setting("urbancart_landing_dir")
        day = business_date_for(logical_date)
        expected = files.expected_stores(landing_dir, day)
        catalog = transform.load_catalog(landing_dir)

        batches = {
            store_id: transform.read_sales_file(path, day, catalog)
            for store_id, path in files.list_sales_files(landing_dir, day).items()
            if store_id in expected
        }

        with warehouse_connection() as conn:
            warehouse.load_sales(conn, day, batches)

        return {
            "business_date": day.isoformat(),
            "stores": len(batches),
            "rows_loaded": sum(len(batch.rows) for batch in batches.values()),
        }

    @task
    def check_quality(logical_date=None):
        from urbancart import warehouse

        day = business_date_for(logical_date)
        with warehouse_connection() as conn:
            problems = warehouse.check_quality(conn, day, float(setting("urbancart_max_reject_rate")))
       
        if problems:
            raise AirflowFailException(f"Quality gate failed for {day}: {', '.join(problems)}")

    @task
    def build_daily_summary(logical_date=None):
        from urbancart import warehouse

        with warehouse_connection() as conn:
            warehouse.build_daily_summary(conn, business_date_for(logical_date))

    @task
    def write_report(logical_date=None):
        import json
        from pathlib import Path

        from urbancart import files, report

        landing_dir = setting("urbancart_landing_dir")
        day = business_date_for(logical_date)
        with warehouse_connection() as conn:
            content = report.build_report(
                conn, day, files.expected_stores(landing_dir, day), files.list_sales_files(landing_dir, day)
            )
        reports_dir = Path(setting("urbancart_reports_dir"))
        reports_dir.mkdir(parents=True, exist_ok=True)
        (reports_dir / f"{day.isoformat()}.json").write_text(json.dumps(content, indent=2), encoding="utf-8")

    [wait_for_sales, create_tables()] >> load_sales() >> check_quality() >> build_daily_summary() >> write_report()
