"""Query registered Delta tables with DuckDB, for docs/demo.md.

    python examples/demo/query.py s3://BUCKET/internal/LAKEFREIGHT_DEMO/CATALOG/HOTEL_DIM ...

Prints each table's row count, then runs a few queries the demo talks through.
Needs `pip install "lakefreight[delta]" duckdb`, and AWS credentials for S3.
"""

import sys

import duckdb
from deltalake import DeltaTable

con = duckdb.connect()
con.execute("SET TimeZone = 'UTC'").fetchall()
for uri in sys.argv[1:]:
    name = uri.rstrip("/").rsplit("/", 1)[-1].lower()
    if "/_changes/" in uri:
        name += "_changes"
    table = DeltaTable(uri)
    con.register(name, table.to_pyarrow_dataset())
    rows = con.execute(f"SELECT COUNT(*) FROM {name}").fetchall()[0][0]
    print(f"{name:<14} version {table.version()}  {rows:>7,} rows  {len(table.file_uris())} files")

tables = {
    u.rstrip("/").rsplit("/", 1)[-1].lower() + ("_changes" if "/_changes/" in u else "")
    for u in sys.argv[1:]
}
if "reservation" in tables:
    tokens, nulls, fixed = con.execute(
        "SELECT COUNT_IF(PASSPORT_NUMBER LIKE 'TOK_%'), COUNT_IF(PASSPORT_NUMBER IS NULL), "
        "COUNT_IF(PASSPORT_NUMBER = 'P99999999') FROM reservation"
    ).fetchall()[0]
    print(
        f"\nreservation: {tokens} passports still tokenized, {nulls} NULL tokens kept as NULL, "
        f"{fixed} rows with the token added to the cross-reference"
    )
if "click_events" in tables:
    print("\nClick events by month, as UTC instants:")
    for row in con.execute(
        "SELECT strftime(EVENT_TS, '%Y-%m') AS month, COUNT(*) FROM click_events "
        "GROUP BY 1 ORDER BY 1 DESC LIMIT 3"
    ).fetchall():
        print("  ", row)
if {"click_events", "click_events_changes"} <= tables:
    print("\nThe change log, and click_events with it applied (delete, then insert):")
    for row in con.execute(
        "SELECT LF_ACTION, LF_IS_UPDATE, COUNT(*) FROM click_events_changes GROUP BY 1, 2 ORDER BY 1, 2"
    ).fetchall():
        print("  ", row)
    con.execute("CREATE TABLE applied AS SELECT * FROM click_events").fetchall()
    con.execute(
        "DELETE FROM applied WHERE EVENT_ID IN "
        "(SELECT EVENT_ID FROM click_events_changes WHERE LF_ACTION = 'DELETE')"
    ).fetchall()
    con.execute(
        "INSERT INTO applied SELECT * EXCLUDE (LF_ACTION, LF_IS_UPDATE) "
        "FROM click_events_changes WHERE LF_ACTION = 'INSERT'"
    ).fetchall()
    print(
        f"   click_events after the delta pass: {con.execute('SELECT COUNT(*) FROM applied').fetchall()[0][0]:,} rows"
    )
