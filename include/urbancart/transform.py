"""T4: read one POS file into valid rows and rejects."""
from __future__ import annotations

import csv
import datetime as dt
from dataclasses import dataclass, field
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from . import parsing


@dataclass
class Batch:
    """The result of reading one POS file (given: don't change it)."""
    file_name: str
    rows: list[dict] = field(default_factory=list)       #de-duplicated lines
    rejects: list[tuple[int, str]] = field(default_factory=list)   #(line_number, reason)
    rows_read: int = 0
    duplicates: int = 0


def load_catalog(landing_dir) -> dict[str, str]:
    """sku -> unit ('pcs' or 'kg'). Given."""
    with open(Path(landing_dir) / "catalog" / "products.csv", newline="", encoding="utf-8") as f:
        return {r["sku"].strip().upper(): r["unit"].strip() for r in csv.DictReader(f)}


class Reject(Exception):
    """A row that breaks a rule; the message is the reason."""


def _parse_or_reject(reason: str, parse, *args):
    try:
        return parse(*args)
   
    except ValueError as e:
        raise Reject(reason) from e


def _parse_row(raw: dict, business_date: dt.date, catalog: dict[str, str]) -> dict:
    """One valid line, or Reject with the first reason that applies (the order matters)."""
    sold_at = _parse_or_reject("BAD_TIMESTAMP", parsing.parse_sold_at, raw["sold_at"])
    if parsing.business_date_of(sold_at) != business_date:
        raise Reject("WRONG_DATE")
   
    sku = "".join(raw["sku"].split()).upper()
    if sku not in catalog:
        raise Reject("UNKNOWN_SKU")
   
    qty = _parse_or_reject("BAD_QTY", parsing.parse_qty, raw["qty"], catalog[sku])
    unit_price = _parse_or_reject("BAD_PRICE", parsing.parse_price, raw["unit_price"])
    discount = _parse_or_reject("BAD_DISCOUNT", parsing.parse_discount, raw["discount"])
    amount = (qty * unit_price * (1 - discount)).quantize(Decimal("0.01"), ROUND_HALF_UP)
   
    return {
        "receipt_id": raw["receipt_id"],
        "line_no": int(raw["line_no"]),
        "sold_at": sold_at,
        "sku": sku,
        "qty": qty,
        "unit_price": unit_price,
        "discount": discount,
        "amount": amount,
        "payment": raw["payment"].upper(),
    }


def read_sales_file(path, business_date: dt.date, catalog: dict[str, str]) -> Batch:
    """T4. Read one POS file: valid de-duplicated rows, rejects with line numbers (DATASET.md §2)."""
    path = Path(path)
    batch = Batch(file_name=path.name)
    seen: set[tuple[str, int]] = set()
  
    with open(path, newline="", encoding="utf-8-sig") as f:
        delimiter = ";" if ";" in f.readline() else ","
        f.seek(0)
        reader = csv.DictReader(f, delimiter=delimiter, restval="")
       
        for raw in reader:
            batch.rows_read += 1
       
            try:
                row = _parse_row(raw, business_date, catalog)
            except Reject as reject:
                batch.rejects.append((reader.line_num, str(reject)))
                continue
       
            key = (row["receipt_id"], row["line_no"])
            if key in seen:
                batch.duplicates += 1
                continue
       
            seen.add(key)
            batch.rows.append(row)
    
    return batch
