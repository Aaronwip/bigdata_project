#!/usr/bin/env bash
# Build Silver -> Gold analytical marts with dbt + DuckDB on Onyxia and export Gold Parquet to S3.
# Tuned for 2000Mi pod limits (DuckDB memory_limit=512MB, threads=2).
set -euo pipefail

export LAB_BUCKET_NAME="${KUBERNETES_NAMESPACE}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
ENDPOINT_HOST="${AWS_S3_ENDPOINT#https://}"
ENDPOINT_HOST="${ENDPOINT_HOST#http://}"
export S3_ENDPOINT_URL="https://${ENDPOINT_HOST}"
export AWS_ENDPOINT_URL="${S3_ENDPOINT_URL}"

echo "=== dbt + DuckDB Gold Build | NS=${KUBERNETES_NAMESPACE} | UTC=$(date -u '+%Y-%m-%d %H:%M:%S') ==="

if [[ -n "${AWS_ACCESS_KEY_ID:-}" && -n "${AWS_SECRET_ACCESS_KEY:-}" ]]; then
  duckdb -c "
    DROP PERSISTENT SECRET IF EXISTS s3_onyxia_connection;
    CREATE PERSISTENT SECRET s3_onyxia_connection (
      TYPE s3,
      KEY_ID '${AWS_ACCESS_KEY_ID}',
      SECRET '${AWS_SECRET_ACCESS_KEY}',
      SESSION_TOKEN '${AWS_SESSION_TOKEN:-}',
      ENDPOINT '${ENDPOINT_HOST}',
      REGION '${AWS_DEFAULT_REGION}',
      URL_STYLE 'path'
    );
  "
else
  duckdb -c "
    DROP PERSISTENT SECRET IF EXISTS s3_onyxia_connection;
    CREATE PERSISTENT SECRET s3_onyxia_connection (
      TYPE s3,
      PROVIDER credential_chain,
      ENDPOINT '${ENDPOINT_HOST}',
      REGION '${AWS_DEFAULT_REGION}',
      URL_STYLE 'path'
    );
  "
fi

cd src/dbt
uv run dbt build --full-refresh

for tbl in gold_race_entries gold_era_grid_outcomes gold_circuit_overtaking gold_pit_strategy_impact; do
  duckdb f1_medallion.duckdb -c "
    SET memory_limit='512MB';
    COPY (SELECT * FROM main_gold.${tbl})
    TO 's3://${LAB_BUCKET_NAME}/f1/gold/${tbl}.parquet'
    (FORMAT parquet);
  "
  echo "[EXPORT] main_gold.${tbl} -> s3://${LAB_BUCKET_NAME}/f1/gold/${tbl}.parquet"
done

cd ../..
aws s3 --endpoint-url "${S3_ENDPOINT_URL}" ls "s3://${LAB_BUCKET_NAME}/f1/gold/" --recursive --human-readable --summarize
echo "DONE | NS=${KUBERNETES_NAMESPACE} | UTC=$(date -u '+%Y-%m-%d %H:%M:%S')"
