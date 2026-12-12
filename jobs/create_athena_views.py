"""Step 7: create the Athena views that answer the business questions, and save their results.

    docker exec -it spark-iceberg python /home/iceberg/jobs/create_athena_views.py

* Each view is one file in jobs/athena/<view_name>.sql (the saved query text).
* Every view is created in the Glue database `gold` with CREATE OR REPLACE VIEW, through Athena.
  If the emulator rejects views, the same SQL is stored as an Athena saved (named) query instead.
* Each view is then queried through Athena and its rows are saved to notebooks/results/<view_name>.csv
  for the report.

Rerun-safe: views are replaced, saved queries are not duplicated, CSVs are overwritten.
"""

import csv
import glob
import os
import sys
import time

import boto3

DATABASE = os.environ.get("GOLD_DB", "gold")
SQL_DIR = os.environ.get("ATHENA_SQL_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "athena"))
RESULTS_DIR = os.environ.get("ATHENA_RESULTS_DIR", "/home/iceberg/notebooks/results")

athena = boto3.client("athena")


def run(sql: str, max_rows: int | None = None) -> list[list[str]]:
    """Start a query, wait for it, return all rows (header first). Raises on failure."""
    qid = athena.start_query_execution(QueryString=sql,
                                       QueryExecutionContext={"Database": DATABASE})["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if status["State"] not in ("QUEUED", "RUNNING"):
            break
        time.sleep(0.5)
    if status["State"] != "SUCCEEDED":
        raise RuntimeError(f"{status['State']}: {status.get('StateChangeReason')}")
    rows, token = [], None
    while True:  # results come back in pages of up to 1,000 rows
        kw = {"QueryExecutionId": qid, "MaxResults": 1000}
        if token:
            kw["NextToken"] = token
        page = athena.get_query_results(**kw)
        rows += [[c.get("VarCharValue", "") for c in r["Data"]] for r in page["ResultSet"]["Rows"]]
        token = page.get("NextToken")
        if not token or (max_rows and len(rows) > max_rows):
            break
    return rows


def pick_median() -> str:
    """Floci's Athena runs on DuckDB; real Athena uses Trino. Use whichever median function works."""
    for expr in ("approx_percentile(price, 0.5)", "median(price)", "approx_quantile(price, 0.5)"):
        try:
            run(f"SELECT {expr} FROM listing_safety")
            print(f"[athena] median function: {expr}")
            return expr
        except Exception:
            continue
    raise SystemExit("[athena] no median function works")


def main():
    files = sorted(glob.glob(os.path.join(SQL_DIR, "*.sql")))
    if not files:
        raise SystemExit(f"[athena] no .sql files in {SQL_DIR}")
    median = pick_median()
    os.makedirs(RESULTS_DIR, exist_ok=True)

    existing = set()
    try:
        ids = athena.list_named_queries().get("NamedQueryIds", [])
        if ids:
            existing = {q["Name"] for q in athena.batch_get_named_query(NamedQueryIds=ids)["NamedQueries"]}
    except Exception:
        pass

    summary = []
    for path in files:
        name = os.path.basename(path)[:-4]
        sql = open(path).read().replace("{MEDIAN}", median).strip().rstrip(";")
        body = "\n".join(line for line in sql.splitlines() if not line.strip().startswith("--"))
        try:
            run(f"CREATE OR REPLACE VIEW {name} AS {body}")
            run(f"SELECT * FROM {name} LIMIT 1")   # Floci can report SUCCEEDED without keeping the view
            source, mode = f"SELECT * FROM {name}", "view"
        except Exception as e:
            reason = str(e).splitlines()[0][:120]
            print(f"[athena] {name}: view not kept by this Athena ({reason}); using a saved (named) query")
            if name not in existing:
                try:
                    athena.create_named_query(Name=name, Database=DATABASE, QueryString=body,
                                              Description=sql.splitlines()[0].lstrip("- "))
                except Exception as e2:
                    print(f"[athena] {name}: named query not supported either ({e2}); the .sql file is the saved query")
            source, mode = f"SELECT * FROM ({body}) q", "saved query"
        rows = run(source + " ORDER BY 1 DESC")
        with open(os.path.join(RESULTS_DIR, f"{name}.csv"), "w", newline="") as fh:
            csv.writer(fh).writerows(rows)
        summary.append((name, mode, len(rows) - 1))
        print(f"[athena] {name:<30} {mode:<12} {len(rows) - 1:>6} rows -> results/{name}.csv", flush=True)

    print(f"[athena] {len(summary)} views/saved queries in database '{DATABASE}'. done")


if __name__ == "__main__":
    sys.exit(main())
