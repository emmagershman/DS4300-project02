"""Step 3: extract each dataset from its source system, untransformed, into S3.

Layout (bucket `lake`):
    raw/<dataset>/<YYYY-MM-DD>/<dataset>.csv     Postgres tables (COPY ... TO STDOUT CSV HEADER)
    raw/<dataset>/<YYYY-MM-DD>/<dataset>.jsonl   Mongo collections (one document per line)
    raw/<dataset>/<YYYY-MM-DD>/_manifest.json    dataset manifest (written last)

Why these formats: CSV is exactly what the source table holds (all TEXT, NULL
vs "" preserved by COPY); JSON Lines keeps each GeoJSON feature intact and is
splittable, so Spark can read it with spark.read.json / spark.read.text.

Rerun-safe: everything under today's prefix is deleted and rewritten with
fixed object names, so running twice on the same day leaves exactly one copy.
A previous day's prefix is never touched.

Validation: source count == baseline (Step 2) == rows actually written to S3
(re-read from S3 and counted). Any mismatch -> exit code 1.
"""

import csv
import hashlib
import io
import json
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from psycopg import sql

from common import (DATASETS, LAKE_BUCKET, PG_DB, PG_ETL_PASSWORD, PG_ETL_USER, RDS_INSTANCE,
                    log, mongo_db, pg_connect, wait_rds_endpoint)

TAG = "extract"
MANIFEST_DIR = Path(os.environ.get("MANIFEST_DIR", "/manifests"))
csv.field_size_limit(sys.maxsize)

# Path-style URLs (http://floci:4566/lake/key): the emulator has no per-bucket DNS names.
s3 = boto3.client("s3", config=Config(s3={"addressing_style": "path"}))


def now_utc():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def ensure_bucket(bucket):
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        log(TAG, f"creating s3://{bucket}")
        s3.create_bucket(Bucket=bucket)


def clear_prefix(bucket, prefix):
    """Delete every object under prefix (makes the same-day rerun idempotent)."""
    deleted = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": keys})
            deleted += len(keys)
    if deleted:
        log(TAG, f"  removed {deleted} existing object(s) under s3://{bucket}/{prefix} (same-day rerun)")


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while chunk := fh.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def count_csv_rows_in_s3(bucket, key):
    body = s3.get_object(Bucket=bucket, Key=key)["Body"]
    text = io.TextIOWrapper(body, encoding="utf-8", newline="")
    reader = csv.reader(text)
    next(reader)  # header
    return sum(1 for _ in reader)


def count_jsonl_rows_in_s3(bucket, key):
    body = s3.get_object(Bucket=bucket, Key=key)["Body"]
    return sum(1 for line in body.iter_lines() if line.strip())


def extract_postgres(conn, cfg, out_path):
    table = sql.Identifier(cfg["table"])
    with conn.cursor() as cur:
        cur.execute(sql.SQL("SELECT count(*) FROM {}").format(table))
        source_count = cur.fetchone()[0]
        stmt = sql.SQL("COPY (SELECT * FROM {}) TO STDOUT WITH (FORMAT csv, HEADER true, ENCODING 'UTF8')").format(table)
        with cur.copy(stmt) as copy, open(out_path, "wb") as fh:
            for chunk in copy:
                fh.write(chunk)
    return source_count


def extract_mongo(db, cfg, out_path):
    coll = db[cfg["collection"]]
    source_count = coll.count_documents({})
    with open(out_path, "w", encoding="utf-8") as fh:
        for doc in coll.find({}).sort("_id", 1):
            fh.write(json.dumps(doc, ensure_ascii=False) + "\n")
    return source_count


def main():
    load_date = datetime.now(timezone.utc).date().isoformat()
    ensure_bucket(LAKE_BUCKET)
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)

    endpoint = wait_rds_endpoint(TAG)
    pg = pg_connect(endpoint, PG_ETL_USER, PG_ETL_PASSWORD)  # read-only login
    mdb = mongo_db()

    summary, failures = [], []
    with tempfile.TemporaryDirectory() as tmp:
        for name, cfg in DATASETS.items():
            prefix = f"raw/{name}/{load_date}/"
            log(TAG, f"{name}: {cfg['system']} -> s3://{LAKE_BUCKET}/{prefix}")
            started = now_utc()

            if cfg["system"] == "postgres":
                fname = f"{name}.csv"
                local = Path(tmp) / fname
                source_count = extract_postgres(pg, cfg, local)
                source_desc = f"RDS PostgreSQL {RDS_INSTANCE}/{PG_DB}.public.{cfg['table']}"
                content_type, counter = "text/csv", count_csv_rows_in_s3
            else:
                fname = f"{name}.jsonl"
                local = Path(tmp) / fname
                source_count = extract_mongo(mdb, cfg, local)
                source_desc = f"MongoDB {mdb.name}.{cfg['collection']}"
                content_type, counter = "application/x-ndjson", count_jsonl_rows_in_s3

            clear_prefix(LAKE_BUCKET, prefix)
            key = prefix + fname
            s3.upload_file(str(local), LAKE_BUCKET, key, ExtraArgs={"ContentType": content_type})
            loaded_count = counter(LAKE_BUCKET, key)
            finished = now_utc()

            ok = source_count == loaded_count == cfg["baseline"]
            manifest = {
                "dataset": name,
                "description": cfg["desc"],
                "source_system": source_desc,
                "original_file": cfg["file"],
                "load_date": load_date,
                "extract_started_utc": started,
                "extract_finished_utc": finished,
                "files": [{
                    "s3_uri": f"s3://{LAKE_BUCKET}/{key}",
                    "format": "csv (header, RFC 4180 quoting, multi-line fields)" if fname.endswith(".csv")
                              else "jsonl (one source document per line)",
                    "bytes": local.stat().st_size,
                    "sha256": sha256(local),
                    "row_count": loaded_count,
                }],
                "row_counts": {
                    "baseline_step2": cfg["baseline"],
                    "source_at_extract": source_count,
                    "loaded_to_s3": loaded_count,
                    "match": ok,
                },
            }
            body = json.dumps(manifest, indent=2)
            s3.put_object(Bucket=LAKE_BUCKET, Key=prefix + "_manifest.json", Body=body.encode(),
                          ContentType="application/json")
            (MANIFEST_DIR / f"{name}_{load_date}.json").write_text(body)

            summary.append((name, cfg["baseline"], source_count, loaded_count, ok))
            if not ok:
                failures.append(name)

    pg.close()
    log(TAG, f"{'dataset':<26} {'baseline':>9} {'source':>9} {'in S3':>9}")
    for name, b, s, l, ok in summary:
        log(TAG, f"{name:<26} {b:>9} {s:>9} {l:>9}  {'OK' if ok else 'MISMATCH'}")
    if failures:
        log(TAG, f"FAILED: counts do not match for {failures}")
        sys.exit(1)
    log(TAG, "done")


if __name__ == "__main__":
    main()
