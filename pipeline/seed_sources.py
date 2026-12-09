"""Step 2: set up and bootstrap the source systems from the files in DATA_DIR.

* RDS for PostgreSQL (`boston-db`, database `boston`) <- the two CSVs
    listings.csv                -> table listings
    crime_incident_reports.csv  -> table crime_incidents
  Every column is TEXT: the source system holds the data exactly as published
  (no parsing of "$1,234.00", "95%", "t"/"f", timestamps with "+00", ...).
  Typing is a Step 4 (silver) job, so a bad value can never block the load.
  A read-only `etluser` login is created for the extract job (least privilege).

* MongoDB (`boston_geo`) <- the two GeoJSON FeatureCollections
    neighbourhoods.geojson              -> collection airbnb_neighbourhoods
    boston_neighborhood_boundaries.json -> collection neighborhood_boundaries
  One document per GeoJSON Feature, stored as-is (nested geometry arrays).

Idempotent: a table/collection whose count already matches the baseline is
left alone; otherwise it is dropped and reloaded. Run it as often as you like.
"""

import csv
import json
import os
import sys
from pathlib import Path

from psycopg import sql

from common import (DATASETS, PG_DB, PG_ETL_PASSWORD, PG_ETL_USER, PG_MASTER_PASSWORD,
                    PG_MASTER_USER, ensure_rds_instance, log, mongo_db, pg_connect)

TAG = "seed"
DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))


def csv_header(path):
    with open(path, newline="", encoding="utf-8") as fh:
        return next(csv.reader(fh))


def seed_postgres_table(conn, name, cfg):
    path = DATA_DIR / cfg["file"]
    table = cfg["table"]
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (f"public.{table}",))
        if cur.fetchone()[0]:
            cur.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table)))
            n = cur.fetchone()[0]
            if n == cfg["baseline"]:
                log(TAG, f"postgres {table}: already loaded ({n} rows), skipping")
                return n
            log(TAG, f"postgres {table}: has {n} rows, expected {cfg['baseline']} -> reloading")

        header = csv_header(path)
        cols = sql.SQL(", ").join(sql.SQL("{} TEXT").format(sql.Identifier(c)) for c in header)
        with conn.transaction():
            cur.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(table)))
            cur.execute(sql.SQL("CREATE TABLE {} ({})").format(sql.Identifier(table), cols))
            copy_stmt = sql.SQL("COPY {} FROM STDIN WITH (FORMAT csv, HEADER true, ENCODING 'UTF8')").format(
                sql.Identifier(table))
            with cur.copy(copy_stmt) as copy, open(path, "rb") as fh:
                while chunk := fh.read(1 << 20):
                    copy.write(chunk)
            cur.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table)))
            n = cur.fetchone()[0]
        log(TAG, f"postgres {table}: loaded {n} rows from {path.name}")
        return n


def grant_readonly(conn):
    with conn.cursor() as cur:
        cur.execute(sql.SQL("""
            DO $$
            BEGIN
                IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'readonly') THEN
                    CREATE ROLE readonly;
                END IF;
                IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = {user}) THEN
                    CREATE USER {ident} WITH PASSWORD {pw};
                END IF;
            END
            $$;
        """).format(user=sql.Literal(PG_ETL_USER), ident=sql.Identifier(PG_ETL_USER),
                    pw=sql.Literal(PG_ETL_PASSWORD)))
        cur.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO readonly").format(sql.Identifier(PG_DB)))
        cur.execute("GRANT USAGE ON SCHEMA public TO readonly")
        cur.execute("GRANT SELECT ON ALL TABLES IN SCHEMA public TO readonly")
        cur.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO readonly")
        cur.execute(sql.SQL("GRANT readonly TO {}").format(sql.Identifier(PG_ETL_USER)))


def seed_mongo_collection(db, name, cfg):
    path = DATA_DIR / cfg["file"]
    coll = db[cfg["collection"]]
    n = coll.count_documents({})
    if n == cfg["baseline"]:
        log(TAG, f"mongo {coll.name}: already loaded ({n} docs), skipping")
        return n
    if n:
        log(TAG, f"mongo {coll.name}: has {n} docs, expected {cfg['baseline']} -> reloading")

    features = json.loads(path.read_text(encoding="utf-8"))["features"]
    # Deterministic _id = position in the source file, so a reload never
    # creates a second copy of a feature.
    docs = [{"_id": i, **feat} for i, feat in enumerate(features)]
    coll.drop()
    coll.insert_many(docs, ordered=True)
    n = coll.count_documents({})
    log(TAG, f"mongo {coll.name}: loaded {n} docs from {path.name}")
    return n


def main():
    counts = {}
    endpoint = ensure_rds_instance(TAG)
    with pg_connect(endpoint, PG_MASTER_USER, PG_MASTER_PASSWORD) as conn:
        for name, cfg in DATASETS.items():
            if cfg["system"] == "postgres":
                counts[name] = seed_postgres_table(conn, name, cfg)
        grant_readonly(conn)

    db = mongo_db()
    for name, cfg in DATASETS.items():
        if cfg["system"] == "mongo":
            counts[name] = seed_mongo_collection(db, name, cfg)

    log(TAG, "baseline counts (Step 2):")
    bad = []
    for name, n in counts.items():
        ok = n == DATASETS[name]["baseline"]
        bad += [] if ok else [name]
        log(TAG, f"  {name:<26} {n:>8}  expected {DATASETS[name]['baseline']:>8}  {'OK' if ok else 'MISMATCH'}")
    if bad:
        log(TAG, f"count mismatch for {bad}")
        sys.exit(1)
    log(TAG, "done")


if __name__ == "__main__":
    main()
