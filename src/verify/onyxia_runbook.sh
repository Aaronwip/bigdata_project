#!/usr/bin/env bash
# Step-by-step Onyxia execution & evidence screenshot runbook (tuned for 2000Mi limits).
#
# Run inside Onyxia vscode-pyspark (inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1,
# cpu: 2000m, memory: 2000Mi). Every step prints namespace + UTC timestamp for evidence.
#
# Usage:
#   bash src/verify/onyxia_runbook.sh 1   # Run step 1 (Ingest K8s Job or low-RAM fallback)
#   bash src/verify/onyxia_runbook.sh all # Run all steps sequentially, pausing for screenshots
set -euo pipefail

STEP="${1:-all}"
export LAB_BUCKET_NAME="${KUBERNETES_NAMESPACE}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
export SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-768m}"

if [[ -n "${S3_ENDPOINT_URL:-}" ]]; then
  ENDPOINT="$S3_ENDPOINT_URL"
elif [[ -n "${AWS_ENDPOINT_URL:-}" ]]; then
  ENDPOINT="$AWS_ENDPOINT_URL"
elif [[ -n "${AWS_S3_ENDPOINT:-}" ]]; then
  ENDPOINT="https://${AWS_S3_ENDPOINT#https://}"
else
  ENDPOINT="$(aws configure get endpoint_url 2>/dev/null || echo "https://s3.seaweedfs.adm.adaltas.cloud")"
fi
export S3_ENDPOINT_URL="$ENDPOINT"
export AWS_ENDPOINT_URL="$ENDPOINT"

banner() {
  echo ""
  echo "============================================================================"
  echo " STEP $1 | NS=${KUBERNETES_NAMESPACE} | UTC=$(date -u '+%Y-%m-%d %H:%M:%S')"
  echo " Save screenshot as: evidence/$2"
  echo "============================================================================"
}

pause_if_all() {
  if [[ "$STEP" == "all" ]]; then
    read -rp ">>> Take screenshot evidence/$1 now, then press [Enter] to continue..."
  fi
}

run_step() {
  case "$1" in
    1)
      banner "1 - Bronze Ingestion (128Mi K8s Job with low-RAM fallback)" "02_k8s_ingest.png"
      bash k8s/run_ingest_job.sh
      pause_if_all "02_k8s_ingest.png"
      ;;
    2)
      banner "2 - Verify Bronze Objects on S3" "01_s3_bronze.png"
      aws s3 --endpoint-url "${S3_ENDPOINT_URL}" ls "s3://${LAB_BUCKET_NAME}/f1/bronze/" --recursive --human-readable --summarize
      pause_if_all "01_s3_bronze.png"
      ;;
    3)
      banner "3 - Bronze Data Quality Audit" "03_bronze_audit.png"
      uv run python src/audit/profile_bronze.py --mode s3
      pause_if_all "03_bronze_audit.png"
      ;;
    4)
      banner "4 - Bronze -> Silver PySpark + Apache Iceberg (768m low-RAM)" "04_spark_silver.png"
      uv run python src/spark/bronze_to_silver.py --mode s3
      pause_if_all "04_spark_silver.png"
      ;;
    5)
      banner "5 - Iceberg Metadata, Time Travel & Storage Benchmark" "05_iceberg_meta.png"
      uv run python src/spark/iceberg_demo_and_bench.py --mode s3
      pause_if_all "05_iceberg_meta.png"
      ;;
    6)
      banner "6 - Silver -> Gold dbt + DuckDB Build & Tests (512MB limit)" "06_dbt_gold.png"
      bash src/dbt/run_dbt_gold.sh
      pause_if_all "06_dbt_gold.png"
      ;;
    7)
      banner "7 - Independent Cross-Engine Verification & Benchmark" "07_verify_bench.png"
      uv run python src/verify/verify_gold.py --mode s3
      pause_if_all "07_verify_bench.png"
      ;;
    8)
      banner "8 - Complete Recursive S3 Bucket Tree (Bronze/Silver/Quarantine/Warehouse/Gold)" "08_s3_full_tree.png"
      aws s3 --endpoint-url "${S3_ENDPOINT_URL}" ls "s3://${LAB_BUCKET_NAME}/f1/" --recursive --human-readable --summarize
      pause_if_all "08_s3_full_tree.png"
      ;;
    *)
      echo "Unknown step: $1 (use 1..8 or 'all')" >&2
      exit 1
      ;;
  esac
}

if [[ "$STEP" == "all" ]]; then
  for s in 1 2 3 4 5 6 7 8; do
    run_step "$s"
  done
else
  run_step "$STEP"
fi
