#!/usr/bin/env bash
# Build Silver -> Gold analytical marts with dbt + DuckDB on Onyxia and export Gold Parquet to S3.
set -euo pipefail

export LAB_BUCKET_NAME="${KUBERNETES_NAMESPACE}"
echo "=== dbt + DuckDB Gold Build | NS=${KUBERNETES_NAMESPACE} | UTC=$(date -u '+%Y-%m-%d %H:%M:%S') ==="

# Ensure DuckDB persistent S3 secret uses current Onyxia credentials
duckdb -c "
  DROP PERSISTENT SECRET IF EXISTS s3_onyxia_connection;
  CREATE PERSISTENT SECRET s3_onyxia_connection (
    TYPE s3,
    PROVIDER credential_chain,
    ENDPOINT '${AWS_S3_ENDPOINT}',
    REGION 'us-east-1',
    URL_STYLE 'path'
  );
"

cd src/dbt
uv run dbt build --full-refresh

# Export materialized Gold tables as Parquet files to Onyxia S3 (Module 5 pattern)
for tbl in gold_race_entries gold_era_grid_outcomes gold_circuit_overtaking gold_pit_strategy_impact; do
  duckdb f1_medallion.duckdb -c "
    COPY (SELECT * FROM main_gold.${tbl})
    TO 's3://${LAB_BUCKET_NAME}/f1/gold/${tbl}.parquet'
    (FORMAT parquet);
  "
  echo "[EXPORT] main_gold.${tbl} -> s3://${LAB_BUCKET_NAME}/f1/gold/${tbl}.parquet"
done

cd ../..
aws s3 --profile default ls "s3://${LAB_BUCKET_NAME}/f1/gold/" --recursive --human-readable --summarize
echo "DONE | NS=${KUBERNETES_NAMESPACE} | UTC=$(date -u '+%Y-%m-%d %H:%M:%S')"
