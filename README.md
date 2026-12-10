# Formula 1 Medallion Lakehouse — Big Data Final Project (Gr15)

## Authors

- LOUIS Lucas
- WIPLIEZ Aaron

## Prerequisites

- Onyxia `vscode-pyspark` service with image `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1` (`cpu: 2000m`, `memory: 2500Mi`)
- Onyxia S3 credentials configured (`~/.aws/credentials` `default` profile and `AWS_*` env vars)
- `uv`, `aws` CLI, `duckdb` CLI, `kubectl` (pre-installed on Onyxia), plus Maven Central access for `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0`

## Dataset

- **Name:** Formula 1 World Championship Dataset (TracingInsights / Ergast 8-table subset, 1950–2026)
- **URL:** https://github.com/TracingInsights/RaceData/releases/latest/download/data.zip
- **License:** CC0 1.0 Universal (Public Domain)
- **Download date:** 2026-12-09
- **Size:** 3.245 MB (3,244,584 bytes / 3.094 MiB across 8 CSVs; excludes `lap_times.csv` to stay within 1–5 MB)

## Problem Statement

This project investigates how strongly starting grid position predicts race finish and podium probability across Formula 1 circuits and modern regulation eras (V8 2011–2013, Turbo-Hybrid 2014–2021, Ground-Effect 2022–2025, 2026 Regulations). Using a Medallion Lakehouse pipeline on Onyxia, we quantify pole-to-win conversion, circuit overtaking difficulty, and how pit-stop count and duration correlate with net positions gained. Every analytical metric is built via automated Bronze-to-Gold stages and independently verified across PySpark and DuckDB.

## S3 Paths

Bucket `s3://$KUBERNETES_NAMESPACE` (`s3://user-l-louis-ece`):

- **Raw (Bronze CSVs):** `s3://user-l-louis-ece/f1/bronze/`
- **Cleaned (Silver Parquet):** `s3://user-l-louis-ece/f1/silver/`
- **Cleaned (Silver Iceberg Warehouse):** `s3://user-l-louis-ece/f1/warehouse/`
- **Quarantine (Invalid pit stops):** `s3://user-l-louis-ece/f1/quarantine/`
- **Analytical (Gold Parquet):** `s3://user-l-louis-ece/f1/gold/`

## Procedure for Reproduction

```bash
# 1. Clone repo, install dependencies, and export Onyxia S3 variables
git clone https://github.com/Aaronwip/bigdata_project.git && cd bigdata_project
uv sync
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
export S3_ENDPOINT_URL="https://$AWS_S3_ENDPOINT"

# 2. Ingest Bronze CSVs to S3 via Kubernetes Job (or fallback: download_and_verify.py + upload_s3.py --mode s3)
bash k8s/run_ingest_job.sh

# 3. Audit Bronze data quality anomalies (exact row counts & raw examples)
uv run python src/audit/profile_bronze.py --mode s3

# 4. Run Bronze -> Silver (+ Quarantine) PySpark + Apache Iceberg pipeline & Iceberg benchmark
uv run python src/spark/bronze_to_silver.py --mode s3
uv run python src/spark/iceberg_demo_and_bench.py --mode s3

# 5. Build Silver -> Gold dbt + DuckDB marts, run tests, and export Gold Parquet to S3
bash src/dbt/run_dbt_gold.sh

# 6. Run independent cross-engine verification (DuckDB Gold vs. PySpark Iceberg) & latency benchmark
uv run python src/verify/verify_gold.py --mode s3
```

**One-command Onyxia runbook (with evidence checkpoints):** `bash src/verify/onyxia_runbook.sh all` (or step `1`..`8`).
**Restart / Idempotency:** Every stage is fully idempotent (`overwrite`, Iceberg `createOrReplace`, `dbt build --full-refresh`) and can be re-run in full or per step. If Onyxia temporary STS tokens expire (`ExpiredToken`/`403`), restart `vscode-pyspark` (or re-run the Onyxia S3 Profile script) — `run_dbt_gold.sh` automatically refreshes DuckDB's `s3_onyxia_connection` secret. For offline testing without Onyxia, pass `--mode local` to Python scripts and use `validate_silver_logic.py` / `compute_gold_local.py`.
