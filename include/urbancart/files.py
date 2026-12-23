"""T1-T2: find the POS files of a business day and decide whether enough stores have arrived."""
from __future__ import annotations

import csv
import datetime as dt
import re
from pathlib import Path

SALES_FILE = re.compile(r"(S[0-9]+)(?:_v([0-9]+))?\.csv", re.IGNORECASE)


def list_sales_files(landing_dir, business_date: dt.date) -> dict[str, Path]:
    """T1. {store_id: path} of the files that count for this business day (DATASET.md §2)."""
    folder = Path(landing_dir) / "sales" / business_date.isoformat()
    if not folder.is_dir():
        return {}

    best: dict[str, tuple[int, Path]] = {}
    for path in sorted(folder.iterdir()):

        match = SALES_FILE.fullmatch(path.name)
        if not match or not path.is_file() or path.stat().st_size == 0:
            continue

        store_id, version = match[1].upper(), int(match[2] or 1)
        if store_id not in best or version > best[store_id][0]:
            best[store_id] = (version, path)

    return {store_id: best[store_id][1] for store_id in sorted(best)}


def expected_stores(landing_dir, business_date: dt.date) -> list[str]:
    """T2. Sorted ids of the stores that are open on this business day (landing/stores.csv)."""
    expected = []
    with open(Path(landing_dir) / "stores.csv", newline="", encoding="utf-8-sig") as f:
       
        for row in csv.DictReader(f):
            opened = dt.date.fromisoformat(row["opened_on"].strip())
            closed = (row["closed_on"] or "").strip()
          
            if opened <= business_date and (not closed or business_date < dt.date.fromisoformat(closed)):
                expected.append(row["store_id"].strip().upper())
   
    return sorted(expected)


def sales_ready(landing_dir, business_date: dt.date, min_share: float) -> bool:
    """T2. True when files from at least `min_share` of the expected stores have arrived."""
    expected = set(expected_stores(landing_dir, business_date))
    if not expected:
        return True

    arrived = expected & list_sales_files(landing_dir, business_date).keys()
 
    return len(arrived) / len(expected) >= min_share
