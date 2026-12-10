#!/usr/bin/env bash
# Build Silver -> Gold analytical marts with dbt + DuckDB on Onyxia and export Gold Parquet to S3.
# Tuned for 2000Mi pod limits (DuckDB memory_limit=512MB, threads=2).
# Uses the uv Python DuckDB binary for both dbt build and S3 Parquet COPY export (zero CLI version mismatch).
set -euo pipefail

export LAB_BUCKET_NAME="${KUBERNETES_NAMESPACE}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
ENDPOINT_HOST="${AWS_S3_ENDPOINT#https://}"
ENDPOINT_HOST="${ENDPOINT_HOST#http://}"
export DUCKDB_S3_ENDPOINT="${ENDPOINT_HOST}"
export S3_ENDPOINT_URL="https://${ENDPOINT_HOST}"
export AWS_ENDPOINT_URL="${S3_ENDPOINT_URL}"

echo "=== dbt + DuckDB Gold Build | NS=${KUBERNETES_NAMESPACE} | UTC=$(date -u '+%Y-%m-%d %H:%M:%S') ==="

cd src/dbt
uv run dbt build --full-refresh

uv run python - <<'PY'
import os, duckdb

bucket = os.environ["LAB_BUCKET_NAME"]
endpoint = os.environ["DUCKDB_S3_ENDPOINT"]
region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
ak = os.environ["AWS_ACCESS_KEY_ID"]
sk = os.environ["AWS_SECRET_ACCESS_KEY"]
st = os.environ.get("AWS_SESSION_TOKEN", "")

con = duckdb.connect("f1_medallion.duckdb")
con.execute("SET memory_limit='512MB'; SET threads=2;")
con.execute(
    f"""
    CREATE SECRET s3_export (
        TYPE s3,
        KEY_ID '{ak}',
        SECRET '{sk}',
        SESSION_TOKEN '{st}',
        ENDPOINT '{endpoint}',
        REGION '{region}',
        URL_STYLE 'path'
    );
    """
)
for tbl in (
    "gold_race_entries",
    "gold_era_grid_outcomes",
    "gold_circuit_overtaking",
    "gold_pit_strategy_impact",
):
    uri = f"s3://{bucket}/f1/gold/{tbl}.parquet"
    con.execute(f"COPY (SELECT * FROM main_gold.{tbl}) TO '{uri}' (FORMAT parquet);")
    print(f"[EXPORT] main_gold.{tbl} -> {uri}")
con.close()
PY

cd ../..
aws s3 --endpoint-url "${S3_ENDPOINT_URL}" ls "s3://${LAB_BUCKET_NAME}/f1/gold/" --recursive --human-readable --summarize
echo "DONE | NS=${KUBERNETES_NAMESPACE} | UTC=$(date -u '+%Y-%m-%d %H:%M:%S')"
