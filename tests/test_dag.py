"""T8-T10: the DAG itself, run with dag.test() inside the Airflow container (tools/run_dag_tests.sh).
Uses a temporary landing zone and the test database, never the real ones."""
import datetime as dt
import json
import os
import shutil
from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk")
DSN = os.environ.get("URBANCART_TEST_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="set URBANCART_TEST_DSN to run the DAG tests")

import pendulum

ROOT = Path(__file__).resolve().parents[1]
TZ = "Asia/Tashkent"


@pytest.fixture(scope="module")
def dag():
    import sys
    sys.path.insert(0, str(ROOT / "dags"))
    import urbancart_daily
    return urbancart_daily.dag


@pytest.fixture
def env(tmp_path, monkeypatch, dag):
    import psycopg2
    for t in dag.tasks:
        monkeypatch.setattr(t, "retry_delay", dt.timedelta(seconds=1))
    landing = tmp_path / "landing"
    shutil.copytree(ROOT / "data" / "landing", landing)
    monkeypatch.setenv("AIRFLOW_VAR_URBANCART_LANDING_DIR", str(landing))
    monkeypatch.setenv("AIRFLOW_VAR_URBANCART_REPORTS_DIR", str(tmp_path / "reports"))
    monkeypatch.setenv("AIRFLOW_CONN_URBANCART_DW", DSN)
    conn = psycopg2.connect(DSN)
    conn.autocommit = True
    conn.cursor().execute("DROP SCHEMA IF EXISTS urbancart CASCADE")
    yield landing, tmp_path / "reports", conn
    conn.close()


def run(dag, business_day):
    logical_date = pendulum.datetime(2026, 12, business_day, 6, tz=TZ).add(days=1)
    dag_run = dag.test(logical_date=logical_date)
    tis = dag_run.get_task_instances()
    return str(dag_run.state), {ti.task_id: str(ti.state) for ti in tis}, {ti.task_id: ti.try_number for ti in tis}


def snapshot(conn):
    result = {}
    with conn.cursor() as cur:
        for table in ("sales_lines", "rejects", "daily_store_sales"):
            cur.execute(f"SELECT * FROM urbancart.{table} ORDER BY 1, 2, 3, 4")
            result[table] = cur.fetchall()
        cur.execute("""SELECT business_date, store_id, file_name, rows_read, rows_loaded, rows_rejected, duplicates
                       FROM urbancart.load_audit ORDER BY 1, 2""")
        result["load_audit"] = cur.fetchall()
    return result


def read_report(reports, day):
    return json.loads((reports / f"2026-12-{day:02}.json").read_text())


def test_settings(dag):
    assert dag.dag_id == "urbancart_daily"
    assert dag.catchup is True and dag.max_active_runs == 1 and "urbancart" in dag.tags
    assert dag.start_date == pendulum.datetime(2026, 12, 2, tz=TZ)
    assert dag.end_date == pendulum.datetime(2026, 12, 15, 6, tz=TZ)
    assert set(dag.task_ids) == {"wait_for_sales", "create_tables", "load_sales", "check_quality",
                                 "build_daily_summary", "write_report"}
    downstream = {t.task_id: t.downstream_task_ids for t in dag.tasks}
    assert downstream == {
        "wait_for_sales": {"load_sales"}, "create_tables": {"load_sales"}, "load_sales": {"check_quality"},
        "check_quality": {"build_daily_summary"}, "build_daily_summary": {"write_report"}, "write_report": set()}
    for t in dag.tasks:
        assert (t.owner, t.retries, t.retry_delay) == ("data-team", 2, dt.timedelta(minutes=5))
    sensor = dag.get_task("wait_for_sales")
    assert (sensor.mode, sensor.poke_interval, sensor.timeout) == ("reschedule", 600, 10800)


def test_days_in_a_row_and_failed_day(dag, env):
    _, reports, conn = env
    for day in (5, 6):
        assert run(dag, day)[0] == "success"
    state, tasks, tries = run(dag, 7)
    assert state == "failed"
    assert (tasks["load_sales"], tasks["check_quality"]) == ("success", "failed")
    assert tries["check_quality"] == 1
    assert tasks["build_daily_summary"] == tasks["write_report"] == "upstream_failed"
    assert run(dag, 9)[0] == "success"

    assert sorted(p.name for p in reports.iterdir()) == ["2026-12-05.json", "2026-12-06.json", "2026-12-09.json"]
    tables = snapshot(conn)
    assert {r[0].day for r in tables["daily_store_sales"]} == {5, 6, 9}
    assert {r[0].day for r in tables["sales_lines"]} == {5, 6, 7, 9}
    assert read_report(reports, 6)["missing_stores"] == ["S04"]
    assert read_report(reports, 9)["ignored_files"] == ["S13.csv"]
    names = {(r[0].day, r[1]): r[2] for r in tables["load_audit"]}
    assert (names[6, "S07"], names[9, "S03"]) == ("S07_v2.csv", "S03_v3.csv")


def test_late_file_and_rerun(dag, env):
    landing, reports, conn = env
    assert run(dag, 9)[0] == run(dag, 10)[0] == "success"
    before, report_before = snapshot(conn), read_report(reports, 10)
    assert report_before["missing_stores"] == ["S10"]

    assert run(dag, 9)[0] == run(dag, 10)[0] == "success"
    assert snapshot(conn) == before and read_report(reports, 10) == report_before

    late = Path("sales/2026-12-10/S10.csv")
    shutil.copy(ROOT / "data" / "landing_late" / late, landing / late)
    assert run(dag, 10)[0] == "success"
    after, report_after = snapshot(conn), read_report(reports, 10)
    assert report_after["missing_stores"] == [] and "S10" in report_after["loaded_stores"]
    for table, rows in before.items():
        added = [r for r in after[table] if r not in set(rows)]
        assert set(rows) <= set(after[table]) and len(after[table]) == len(rows) + len(added)
        assert {(r[0].day, r[1]) for r in added} <= {(10, "S10")}
    assert len(after["sales_lines"]) > len(before["sales_lines"])
