#!/bin/sh
# Runs in spark-iceberg before Jupyter starts. Creates the buckets and the Glue
# databases (one per medallion layer). Idempotent: safe on every start.
set -eu

ENDPOINT="${AWS_ENDPOINT_URL:-http://localhost:4566}"

ensure_bucket() {
  if aws --endpoint-url "$ENDPOINT" s3api head-bucket --bucket "$1" >/dev/null 2>&1; then
    echo "[bootstrap] s3://$1 exists"
  else
    echo "[bootstrap] creating s3://$1"
    aws --endpoint-url "$ENDPOINT" s3 mb "s3://$1"
  fi
}

ensure_db() {
  if aws --endpoint-url "$ENDPOINT" glue get-database --name "$1" >/dev/null 2>&1; then
    echo "[bootstrap] Glue database '$1' exists"
  else
    echo "[bootstrap] creating Glue database '$1'"
    aws --endpoint-url "$ENDPOINT" glue create-database \
      --database-input "{\"Name\":\"$1\",\"Description\":\"$2\",\"LocationUri\":\"s3://warehouse/$1\"}"
  fi
}

ensure_bucket lake            # raw/bronze files land here (Step 3)
ensure_bucket warehouse       # Iceberg tables (Steps 4-5)
ensure_bucket athena-results  # Athena output (Step 7)

ensure_db silver "Cleaned, typed Iceberg tables (Step 4)"
ensure_db gold   "Curated tables answering the business questions (Step 5)"

echo "[bootstrap] done"
