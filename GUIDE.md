# UrbanCart Week 3: Study Guide

Read this next to the code. It explains what the pipeline does, why each part is written the way it is,
how to run and test it, and what you may be asked at the defense.

## 1. The task in one minute

13 grocery stores each upload one CSV of sales per night. Every morning at 06:00 an Airflow DAG must load
**yesterday's** files, clean them, refuse to publish bad data, and write a daily summary and a report.
Running any day again must never double the numbers.

```
data/landing/sales/<day>/*.csv
        │
wait_for_sales ─┐      enough stores have uploaded?
                ├─> load_sales ──> check_quality ──> build_daily_summary ──> write_report
create_tables ──┘   sales_lines    too many bad      daily_store_sales       reports/<day>.json
                    rejects        rows? STOP        (the mart)
                    load_audit
```

| Path | What |
|---|---|
| `include/urbancart/files.py` | T1–T2: which files count, which stores are expected, are we ready |
| `include/urbancart/parsing.py` | T3: text → time, number, discount |
| `include/urbancart/transform.py` | T4: one CSV → valid rows + rejects |
| `include/urbancart/warehouse.py` | T5–T7: load, mart, quality gate |
| `include/urbancart/report.py` | T7: the report dict |
| `dags/urbancart_daily.py` | T8–T9: the DAG. It only connects the functions above |
| `tests/` | `test_examples.py` (given), `test_rules.py`, `test_warehouse.py`, `test_dag.py` |
| `tools/run_dag_tests.sh` | runs `test_dag.py` inside the Airflow container |
| `docker-compose.override.yml`, `.env` | only for your machine: port and user id |

The logic is plain Python and the DAG is thin. That is why most of it can be tested in seconds without Airflow.

## 2. Run it

```bash
cd ~/data_eng/UrbanCart_Week3
docker compose up -d          # Airflow UI: http://localhost:8080
docker compose stop           # when you're done; the data stays
```

**The warehouse is on port 5441 on your machine, not 5434**: your native PostgreSQL 17 already uses 5434.
In DBeaver: `localhost:5441`, database/user/password `urbancart`.

```bash
# one day, logs in the terminal
docker compose exec airflow airflow dags test urbancart_daily 2026-12-06T06:00:00+05:00

# re-run one day (here business day 10 December) with the real scheduler
docker compose exec airflow airflow tasks clear urbancart_daily \
  --start-date 2026-12-11 --end-date 2026-12-11T23:00:00 --yes
```

### Tests

```bash
source .venv/bin/activate

# 1. rules only, no database
PYTHONPATH=include pytest -q

# 2. plus the database tests. They WIPE the schema, so use the separate test database
docker compose exec postgres psql -U airflow -c "CREATE DATABASE urbancart_test OWNER urbancart"   # once
URBANCART_TEST_DSN="host=localhost port=5441 dbname=urbancart_test user=urbancart password=urbancart" \
  PYTHONPATH=include pytest -q

# 3. the DAG tests (the four T10 scenarios), about a minute
tools/run_dag_tests.sh
```

`dag.test()` saves its runs in Airflow's metadata database. The script gives every test its own temporary
databases, so your real run history and tables are not touched.

## 3. Part A, function by function

### T1 `list_sales_files`
A file counts when its **whole** name matches `S<digits>[_v<N>].csv` (any case), it is a file, and it isn't empty.

- `fullmatch` rejects `S04.csv.part`, `README.txt` and `S08_final.csv` without special cases.
- Versions are compared **as numbers**. As text, `"v9" > "v10"`.
- Empty files are skipped *before* comparing versions, so an empty `S01_v2.csv` falls back to `S01.csv`.

### T2 `expected_stores`, `sales_ready`
- Expected means `opened_on <= day` and `day < closed_on`. `closed_on` is the first **closed** day, hence `<`.
- `sales_ready` intersects arrived with expected, so a closed store's file can't make the day look ready.
- It compares `arrived / expected >= share`. The other form, `share * expected`, is wrong for some floats:
  in Python `0.28 * 25` is `7.000000000000001`, so 7 stores out of 25 would not be enough.

### T3 parsing
- **Time.** A regex checks the exact shape, then `strptime` checks that the date exists. `strptime` alone
  accepts `2026-12-5 9:01:02`. No offset means Tashkent; `Z` or `+05:00` is converted to Tashkent.
- **Business day.** Subtract 4 hours and take the date: 01:30 on 6 Dec → 21:30 on 5 Dec → 5 December.
- **Numbers.** `Decimal()` accepts `NaN`, `1e3`, `+5` and `" 5 "`, which the rules forbid. So the regex decides.
- `[0-9]` is used instead of `\d` because `\d` also matches digits of other alphabets.
- **Decimal, not float.** Money must be exact, and floats can't store 0.1 exactly.

### T4 `read_sales_file`
1. The delimiter comes from the header line. `DictReader` finds columns by **name**, so order and extra columns don't matter.
2. `_parse_row` checks in the documented order. The first failure raises `Reject(reason)`, and later checks never run.
3. Duplicates are checked **after** validation. If the first copy is invalid and the second is valid, the second is kept.
4. The amount is rounded `ROUND_HALF_UP`. Python's default is half-even, which turns 0.125 into 0.12.

Always true: `rows_read = rows + rejects + duplicates`.

### T5 `load_sales`: the heart of the week
In **one transaction**: delete the day from the three tables, insert the new rows, commit.

- Run it twice → the second run deletes what the first wrote. Same result. This is **idempotency**.
- Crash in the middle → rollback, and the previous data is still there.
- A store that disappeared from the batches also disappears from the tables. `ON CONFLICT DO UPDATE` would leave it behind.
- Every `DELETE` filters on `business_date`, so other days are safe.

`transaction(conn)` commits on success, and rolls back and re-raises on error. The read functions use it too,
so no transaction stays open.

**Driver surprise.** TASKS.md says the hook returns a psycopg2 connection. In the Airflow 3.4.1 image it returns
**psycopg 3**. The first version used `psycopg2.extras.execute_values` and failed inside Airflow while passing
locally. Now the code uses only standard `execute` / `executemany`, and the database tests run with both drivers.

### T6 `build_daily_summary`
Delete the day, then `INSERT ... SELECT` from `load_audit LEFT JOIN sales_lines`.

- Starting from `load_audit` keeps stores that sold nothing (S11 on 5 December).
- `FILTER (WHERE qty > 0)` separates sales from refunds in one query.
- `coalesce(..., 0)` because `sum` over no rows is NULL.

### T7 `check_quality`, `build_report`
- The gate returns a list and doesn't raise. The function describes; the DAG decides.
- The rate must be strictly **greater than** the maximum: exactly 5% passes. `rows_read = 0` is fine.
- `net_amount` is a string, because JSON numbers are usually read as floats.

## 4. Part B, the Airflow ideas

**Logical date.** The run of 6 December 06:00 loads 5 December. `business_date_for` converts the logical date to
Tashkent and subtracts one day. The conversion matters because Airflow works in UTC. `datetime.now()` is never
used: re-running an old day must load *that* day.

**`catchup=True`, `max_active_runs=1`.** On unpausing, Airflow creates the 14 missed runs (2–15 December) and does
them one at a time.

**Sensor, `mode="reschedule"`.** It checks every 10 minutes for up to 3 hours. Between checks the task leaves its
worker slot. In `poke` mode it would hold the slot the whole time.

**Retries.** A lost database connection may work in 5 minutes, so tasks retry twice. Bad data won't improve by
itself, so `check_quality` raises `AirflowFailException`, which skips the retries. Retrying `load_sales` is only
safe because it is idempotent.

**Stopping publication.** When `check_quality` fails, the next tasks become `upstream_failed`. Nobody had to write
an `if`: the default trigger rule needs every upstream task to succeed.

**Connections and variables.** The code knows only the name `urbancart_dw`. The grader can point it at another
database without changing a line. They are read inside tasks because the DAG file is parsed again and again.

**XCom.** `load_sales` returns three small values. The rows go to the warehouse, not to Airflow's metadata database.

## 5. Results on the visible data

| Business day | Stores | Missing / ignored | Loaded | Rejected | Dup. | Net amount |
|---|---|---|---|---|---|---|
| 1 Dec | 12/12 | | 8585 | 97 | 0 | 658377222.56 |
| 2 Dec | 12/12 | | 9532 | 75 | 0 | 735243627.48 |
| 3 Dec | 12/12 | | 8970 | 92 | 0 | 693216509.00 |
| 4 Dec | 13/13 | S12 opens | 9117 | 72 | 0 | 705608193.58 |
| 5 Dec | 13/13 | S11 sold nothing | 11040 | 109 | 4 | 882331002.41 |
| 6 Dec | 12/13 | S04 missing (`.part`) | 11142 | 95 | 0 | 868830033.48 |
| **7 Dec** | 13/13 | **failed: `HIGH_REJECTS:S08`** | in `sales_lines` only | | | not published |
| 8 Dec | 12/12 | S13 closed | 9560 | 74 | 0 | 752439959.49 |
| 9 Dec | 12/12 | S13 file ignored | 9535 | 95 | 2 | 749245665.22 |
| 10 Dec | 11/12 | S10 missing (late) | 8614 | 71 | 2 | 660600129.80 |
| 10 Dec + late file | 12/12 | | 9179 | 79 | 2 | 706803806.07 |
| 11 Dec | 12/12 | | 8909 | 72 | 2 | 687806469.38 |
| 12 Dec | 11/12 | S08 missing (0 bytes) | 10609 | 106 | 0 | 825444460.14 |
| 13 Dec | 12/12 | | 11637 | 102 | 2 | 895315073.89 |
| 14 Dec | 12/12 | | 9386 | 88 | 0 | 736829471.25 |

- **7 December:** S08 has 173 `BAD_PRICE` rows out of 505 (35% rejected in total). Its price export is broken.
  The fix is a corrected `S08_v2.csv` and a Clear, not a higher limit.
- The 6 December row matches the sample report in DATASET.md §5.
- All tables were compared with a separately written calculation, and they were equal.

### Try the late file yourself
The catch-up has already run and 10 December is still **without** S10, so the exercise is ready:

```bash
cp data/landing_late/sales/2026-12-10/S10.csv data/landing/sales/2026-12-10/
```

Clear the run of **11 December** in the UI, then compare `reports/2026-12-10.json` with the table above.

```sql
SELECT reason, count(*) FROM urbancart.rejects
WHERE business_date = '2026-12-07' AND store_id = 'S08' GROUP BY reason;

SELECT * FROM urbancart.load_audit WHERE business_date = '2026-12-10' ORDER BY store_id;
```

## 6. Choices where the rules leave room

| Case | What the code does |
|---|---|
| A published day is re-run and now **fails** the gate | The old mart and report stay. The rules say a failed day isn't written, not that older results are deleted |
| `2026-12-05T14:40:47` (a `T` but no offset) | `BAD_TIMESTAMP`: it isn't one of the listed formats |
| `2.0` for a `pcs` product | Accepted: it is a whole number |
| Store ids | `S` + digits, as in the data. Other names are ignored |

## 7. Defend it

1. **Why delete and insert instead of upsert?** An upsert can't remove rows that are no longer in the file.
2. **What if the task dies after the DELETE?** It was never committed, so PostgreSQL rolls it back.
3. **Why is 5 December loaded by the 6 December run?** The business day ends at 04:00 on the 6th.
4. **Airflow 2 or 3: what changed?** For a cron schedule, Airflow 2's logical date was the *start* of the interval,
   so this run would have had 5 December. In Airflow 3 it is the moment the run is scheduled.
5. **Why not retry the quality check?** The same data gives the same answer. Retrying only delays the alarm.
6. **Why does the sensor accept 80%?** One broken store shouldn't block the dashboard for the other 12. It is
   reported as missing and loaded later.
7. **What if fewer than 80% arrive in 3 hours?** The sensor times out, the run fails, and nothing is loaded.
8. **Where are duplicates prevented?** Inside a file by `(receipt_id, line_no)`; between runs by delete + insert;
   between days by `WRONG_DATE`. The primary key is the last guard.
9. **Why keep rejects in a table?** So someone can open the file at that exact line and tell the store what to fix.
10. **Why `%s` and not f-strings in SQL?** The driver escapes the values or sends them separately, so data can't become SQL.
11. **Why are imports inside the tasks?** The file is parsed every 30 seconds; heavy imports would slow every parse.

## 8. Before you submit (deadline: Sunday 27 December, 23:59)

- [ ] Read the code and answer section 7 aloud without looking.
- [ ] Push to a **public GitHub repository** with at least 5 meaningful commits. `.env`, `.venv`, `logs/` and
      reports are already in `.gitignore`.
- [ ] Put the repository link at the top of `README.md`.
- [ ] ZIP the folder and send it to the bot as a file. To keep it small:
      `zip -r UrbanCart_Week3.zip . -x '.venv/*' '.git/*' 'logs/*' 'data/*' '*__pycache__*' '.env'`
- [ ] You have 2 attempts; the better one counts.
