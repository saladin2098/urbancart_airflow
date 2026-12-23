"""T5-T7 on a real PostgreSQL, with both drivers: Airflow's PostgresHook returns a psycopg 3 connection
when it is installed (as in the 3.4 image) and a psycopg2 one otherwise. Wipes the `urbancart` schema of URBANCART_TEST_DSN."""
import datetime as dt
import os
from decimal import Decimal
from pathlib import Path

import pytest

from urbancart import parsing, report, warehouse
from urbancart.transform import Batch

DSN = os.environ.get("URBANCART_TEST_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="set URBANCART_TEST_DSN to run the database tests")

DAY, NEXT = dt.date(2026, 12, 5), dt.date(2026, 12, 6)


@pytest.fixture(params=["psycopg2", "psycopg"])
def conn(request):
    conn = pytest.importorskip(request.param).connect(DSN)
    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS urbancart CASCADE")
    warehouse.create_tables(conn)
    yield conn
    conn.close()


def row(receipt, no, qty, amount, day=DAY):
    return {"receipt_id": receipt, "line_no": no, "sold_at": dt.datetime(day.year, day.month, day.day, 12, tzinfo=parsing.TZ),
            "sku": "SKU-1", "qty": Decimal(qty), "unit_price": Decimal(10), "discount": Decimal(0),
            "amount": Decimal(amount), "payment": "CASH"}


def batch(name, rows=(), rejects=(), duplicates=0):
    return Batch(name, list(rows), list(rejects), len(rows) + len(rejects) + duplicates, duplicates)


def snapshot(conn):
    result = {}
    with conn.cursor() as cur:
        for table in ("sales_lines", "rejects", "daily_store_sales"):
            cur.execute(f"SELECT * FROM urbancart.{table} ORDER BY 1, 2, 3, 4")
            result[table] = cur.fetchall()
        cur.execute("""SELECT business_date, store_id, file_name, rows_read, rows_loaded, rows_rejected, duplicates
                       FROM urbancart.load_audit ORDER BY 1, 2""")
        result["load_audit"] = cur.fetchall()
    conn.commit()
    return result


def test_reload_replaces_the_day_only(conn):
    s1 = batch("S01.csv", [row("A", 1, 1, 10), row("A", 2, 1, 10)], [(4, "BAD_QTY")])
    s2 = batch("S02.csv", [row("B", 1, 1, 10)], duplicates=1)
    warehouse.load_sales(conn, NEXT, {"S01": batch("S01.csv", [row("N", 1, 1, 10, NEXT)])})
    warehouse.load_sales(conn, DAY, {"S01": s1})
    clean = snapshot(conn)
    warehouse.load_sales(conn, DAY, {"S01": s1, "S02": s2})
    assert len(snapshot(conn)["load_audit"]) == 3
    warehouse.load_sales(conn, DAY, {"S01": s1})
    assert snapshot(conn) == clean
    warehouse.load_sales(conn, DAY, {})
    assert {r[0] for r in snapshot(conn)["sales_lines"]} == {NEXT}


def test_failed_load_keeps_previous_state(conn):
    warehouse.load_sales(conn, DAY, {"S01": batch("S01.csv", [row("A", 1, 1, 10)])})
    before = snapshot(conn)
    broken = batch("S01_v2.csv", [row("A", 1, 5, 50), row("A", 1, 5, 50)])
    with pytest.raises(Exception, match="duplicate key"):
        warehouse.load_sales(conn, DAY, {"S01": broken})
    assert snapshot(conn) == before


def test_summary(conn):
    sales = [row("A", 1, 2, 20), row("A", 2, "0.5", 5), row("B", 1, 1, 10), row("AR", 1, -1, "-7.50")]
    batches = {"S01": batch("S01.csv", sales), "S02": batch("S02.csv"), "S03": batch("S03.csv", [row("CR", 1, -1, -3)])}
    warehouse.load_sales(conn, DAY, batches)
    warehouse.build_daily_summary(conn, DAY)
    warehouse.build_daily_summary(conn, DAY)
    assert [r[1:] for r in snapshot(conn)["daily_store_sales"]] == [
        ("S01", 2, Decimal("3.5"), 35, Decimal("7.5"), Decimal("27.5")), ("S02", 0, 0, 0, 0, 0), ("S03", 0, 0, 0, 3, -3)]
    warehouse.load_sales(conn, DAY, {"S02": batch("S02.csv")})
    warehouse.build_daily_summary(conn, DAY)
    assert [r[1] for r in snapshot(conn)["daily_store_sales"]] == ["S02"]


def test_quality(conn):
    assert warehouse.check_quality(conn, DAY, 0.05) == ["NO_DATA"]
    good = [row("A", i, 1, 10) for i in range(19)]
    warehouse.load_sales(conn, DAY, {
        "S03": batch("S03.csv", [], [(2, "BAD_QTY")]),
        "S01": batch("S01.csv", good, [(21, "BAD_QTY")]),
        "S02": batch("S02.csv", good[:18], [(20, "BAD_QTY")]),
        "S04": batch("S04.csv")})
    assert warehouse.check_quality(conn, DAY, 0.05) == ["HIGH_REJECTS:S02", "HIGH_REJECTS:S03"]
    assert warehouse.check_quality(conn, DAY, 1.0) == []


def test_report(conn):
    warehouse.load_sales(conn, DAY, {
        "S02": batch("S02.csv", [row("B", 1, 1, 10)], [(3, "WRONG_DATE"), (4, "BAD_QTY")]),
        "S01": batch("S01_v2.csv", [row("A", 1, 1, "2.5")], [(3, "BAD_QTY")], 2)})
    warehouse.build_daily_summary(conn, DAY)
    paths = {s: Path(f"/x/{s}.csv") for s in ("S01", "S02", "S13", "S12")}
    got = report.build_report(conn, DAY, ["S03", "S01", "S02"], paths)
    assert got == {
        "business_date": "2026-12-05", "expected_stores": ["S01", "S02", "S03"], "loaded_stores": ["S01", "S02"],
        "missing_stores": ["S03"], "ignored_files": ["S12.csv", "S13.csv"], "rows_loaded": 2, "rows_rejected": 3,
        "duplicates": 2, "rejects_by_reason": {"BAD_QTY": 2, "WRONG_DATE": 1}, "net_amount": "12.50"}
    assert list(got["rejects_by_reason"]) == ["BAD_QTY", "WRONG_DATE"]


def test_report_of_an_empty_day(conn):
    got = report.build_report(conn, DAY, ["S01"], {})
    assert (got["net_amount"], got["rows_loaded"], got["missing_stores"]) == ("0.00", 0, ["S01"])
