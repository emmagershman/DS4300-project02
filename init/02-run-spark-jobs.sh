#!/bin/sh
# Runs in spark-iceberg after 01-bootstrap-lake.sh and before Jupyter starts, so
# `docker compose up` runs the whole pipeline (Step 6). Each job is a standalone
# Spark app; they run in order and the first failure stops the container
# (non-zero exit), so a broken run is never served.
#
# Every job replaces its tables, so running this on each container start is safe.
# To start Jupyter without rerunning the jobs:  RUN_PIPELINE=0 docker compose up
set -eu

if [ "${RUN_PIPELINE:-1}" = "0" ]; then
  echo "[pipeline] RUN_PIPELINE=0, skipping the Spark jobs"
  exit 0
fi

JOBS_DIR=/home/iceberg/jobs

# Order matters: each step reads the tables the one before it wrote.
for job in \
  bronze_to_silver.py \
  silver_to_gold.py \
  validate.py
do
  echo "[pipeline] ===== $job ====="
  start=$(date +%s)
  spark-submit "$JOBS_DIR/$job"
  echo "[pipeline] ===== $job finished in $(( $(date +%s) - start ))s ====="
done

# Step 7: Athena saved queries (plain Python + boto3, not a Spark app). Creates the
# queries in the `gold` database and writes their results to notebooks/results/.
echo "[pipeline] ===== create_athena_views.py ====="
start=$(date +%s)
python "$JOBS_DIR/create_athena_views.py"
echo "[pipeline] ===== create_athena_views.py finished in $(( $(date +%s) - start ))s ====="

echo "[pipeline] done"
