"""T1: find the POS files of a business day."""
from __future__ import annotations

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
