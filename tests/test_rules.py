"""T1-T4: every rule of DATASET.md §1-2 on small hand-made files."""
import datetime as dt
from decimal import Decimal

import pytest

from urbancart import files, parsing, transform

DAY = dt.date(2026, 12, 5)
CATALOG = {"SKU-1": "pcs", "SKU-2": "kg"}
HEADER = "receipt_id,line_no,sold_at,sku,qty,unit_price,discount,payment"


def make_landing(root, names, stores=()):
    folder = root / "sales" / DAY.isoformat()
    folder.mkdir(parents=True)
    for name in names:
        (folder / name).write_text(HEADER + "\n")
    lines = ["store_id,name,city,opened_on,closed_on", *stores]
    (root / "stores.csv").write_text("\n".join(lines) + "\n")
    return folder


def read(tmp_path, *lines, header=HEADER):
    path = tmp_path / "S01.csv"
    path.write_text("\n".join([header, *lines]) + "\n", encoding="utf-8")
    return transform.read_sales_file(path, DAY, CATALOG)


def line(receipt="R1", no="1", sold_at="2026-12-05 12:00:00", sku="SKU-1", qty="2", price="100", discount="", pay="cash"):
    return ",".join([receipt, no, sold_at, sku, qty, price, discount, pay])


# ---------------------------------------------------------------- T1-T2
def test_highest_version_is_numeric(tmp_path):
    make_landing(tmp_path, ["S01.csv", "S01_v2.csv", "S01_v9.csv", "S01_v10.csv"])
    assert files.list_sales_files(tmp_path, DAY)["S01"].name == "S01_v10.csv"


def test_only_real_sales_files_count(tmp_path):
    folder = make_landing(tmp_path, ["s05.csv", "S06_V2.CSV", "S07.csv.part", ".DS_Store", "README.txt",
                                     "S08_final.csv", "S09.csv.bak", "summary.csv"])
    (folder / "S10.csv").mkdir()
    (folder / "S11.csv").touch()
    found = files.list_sales_files(tmp_path, DAY)
    assert {s: p.name for s, p in found.items()} == {"S05": "s05.csv", "S06": "S06_V2.CSV"}


def test_empty_new_version_falls_back(tmp_path):
    folder = make_landing(tmp_path, ["S01.csv"])
    (folder / "S01_v2.csv").touch()
    assert files.list_sales_files(tmp_path, DAY)["S01"].name == "S01.csv"


def test_missing_folder(tmp_path):
    assert files.list_sales_files(tmp_path, DAY) == {}


def test_expected_store_boundaries(tmp_path):
    make_landing(tmp_path, [], ["S04,a,b,2025-01-01,2026-12-06", "S03,a,b,2025-01-01,2026-12-05",
                                "S02,a,b,2026-12-06,", "S01,a,b,2026-12-05,"])
    assert files.expected_stores(tmp_path, DAY) == ["S01", "S04"]


def test_ready_counts_expected_stores_only(tmp_path):
    stores = [f"S{i:02},a,b,2025-01-01," for i in range(1, 11)]
    make_landing(tmp_path, [f"S{i:02}.csv" for i in range(1, 8)] + ["S98.csv", "S99.csv"], stores)
    assert files.sales_ready(tmp_path, DAY, 0.7) is True
    assert files.sales_ready(tmp_path, DAY, 0.8) is False


def test_ready_when_no_store_is_expected(tmp_path):
    make_landing(tmp_path, [])
    assert files.sales_ready(tmp_path, DAY, 1.0) is True


# ---------------------------------------------------------------- T3
def test_other_offsets_become_tashkent():
    ts = parsing.parse_sold_at("2026-12-05T01:00:00-03:00")
    assert ts.isoformat() == "2026-12-05T09:00:00+05:00"


@pytest.mark.parametrize("text", ["", " ", "yesterday", "2026-12-05", "2026-12-5 14:40:47", "2026-13-05 14:40:47",
                                  "2026-12-05 25:00:00", "12/05/2026 14:40:47", "2026-12-05 14:40",
                                  " 2026-12-05 14:40:47", "0001-01-01T00:00:00+14:00"])
def test_bad_timestamps(text):
    with pytest.raises(ValueError):
        parsing.parse_sold_at(text)


def test_business_day_edges():
    day_of = lambda text: parsing.business_date_of(parsing.parse_sold_at(text))
    assert day_of("2026-12-06 03:59:59") == DAY
    assert day_of("2026-12-05T22:59:59Z") == DAY
    assert day_of("2026-12-05T23:00:00Z") == dt.date(2026, 12, 6)
    assert day_of("0001-01-01 00:00:00") == dt.date.min


@pytest.mark.parametrize("text", ["", "-", "abc", "+5", ".5", "5.", "1 000", "1,000.5", " 5", "5\n", "1e3", "NaN", "--2", "٣"])
def test_not_numbers(text):
    with pytest.raises(ValueError):
        parsing.parse_decimal(text)


def test_qty():
    assert parsing.parse_qty("-2", "pcs") == -2
    assert parsing.parse_qty("0,848", "kg") == Decimal("0.848")
    for text in ("0", "0,000", "-0"):
        with pytest.raises(ValueError):
            parsing.parse_qty(text, "kg")


def test_discount():
    assert parsing.parse_discount("0") == parsing.parse_discount("0%") == 0
    assert parsing.parse_discount("12,5%") == Decimal("0.125")
    for text in ("1", "1.5", "-0.1", "100%", "120%", "-5%", "%", "15 %", "15%%"):
        with pytest.raises(ValueError):
            parsing.parse_discount(text)


# ---------------------------------------------------------------- T4
@pytest.mark.parametrize("bad, reason", [
    (dict(sold_at="yesterday", sku="X", qty="0", price="-", discount="9"), "BAD_TIMESTAMP"),
    (dict(sold_at="2026-12-05 03:59:59", sku="X", qty="0", price="-", discount="9"), "WRONG_DATE"),
    (dict(sku="X", qty="0", price="-", discount="9"), "UNKNOWN_SKU"),
    (dict(qty="1.5", price="-", discount="9"), "BAD_QTY"),
    (dict(price="0", discount="9"), "BAD_PRICE"),
    (dict(discount="9"), "BAD_DISCOUNT"),
])
def test_first_reason_wins(tmp_path, bad, reason):
    assert read(tmp_path, line(), line(no="2", **bad)).rejects == [(3, reason)]


def test_duplicates_only_among_valid_rows(tmp_path):
    b = read(tmp_path, line(qty="0"), line(qty="3"), line(qty="4"), line(no="2"))
    assert b.rejects == [(2, "BAD_QTY")]
    assert [(r["line_no"], r["qty"]) for r in b.rows] == [(1, 3), (2, 2)]
    assert (b.rows_read, b.duplicates) == (4, 1)


def test_eu_file(tmp_path):
    b = read(tmp_path, "R1;1;05.12.2026 14:40:47; sku- 2 ;0,848;1000;0,15;uzcard", header=HEADER.replace(",", ";"))
    assert b.rows == [{
        "receipt_id": "R1", "line_no": 1, "sold_at": dt.datetime(2026, 12, 5, 14, 40, 47, tzinfo=parsing.TZ),
        "sku": "SKU-2", "qty": Decimal("0.848"), "unit_price": Decimal(1000), "discount": Decimal("0.15"),
        "amount": Decimal("720.80"), "payment": "UZCARD"}]


def test_columns_are_found_by_name(tmp_path):
    b = read(tmp_path, "2026-12-05T14:40:47+05:00,R1,1,C04,SKU-1,2,100,15%,cash",
             header="sold_at,receipt_id,line_no,cashier_id,sku,qty,unit_price,discount,payment")
    assert b.rows[0]["amount"] == Decimal("170.00")


def test_amount_rounds_half_up(tmp_path):
    b = read(tmp_path, line(sku="SKU-2", qty="0.005", price="1"), line(no="2", sku="SKU-2", qty="-0.005", price="1"))
    assert [r["amount"] for r in b.rows] == [Decimal("0.01"), Decimal("-0.01")]


def test_header_only_file(tmp_path):
    b = read(tmp_path)
    assert (b.rows, b.rejects, b.rows_read, b.duplicates) == ([], [], 0, 0)
