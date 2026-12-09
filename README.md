# Formula 1 Medallion Lakehouse — Big Data Final Project

## Authors

- LOUIS Lucas
- WIPLIEZ Aaron

## Prerequisites

- Onyxia `vscode-pyspark` service with image `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1` (`cpu: 2000m`, `memory: 2500Mi`)
- Onyxia S3 credentials configured (`~/.aws/credentials` `default` profile and `AWS_*` env vars)
- `uv`, `aws` CLI, `duckdb` CLI, `kubectl` (all pre-installed on Onyxia `vscode-pyspark`)
- Network access to Maven Central (for `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0`)

## Dataset

- **Name:** Formula 1 World Championship Dataset (TracingInsights / Ergast relational subset, 1950–2026)
- **URL:** https://github.com/TracingInsights/RaceData/releases/latest/download/data.zip
- **License:** CC0 1.0 Universal (Public Domain)
- **Download date:** 2026-12-09
- **Raw size:** 3.245 MB (3,244,584 bytes / 3.094 MiB across 8 CSV tables; strictly within 1–5 MB)

## Problem Statement

This project investigates how strongly starting grid position predicts final race finish and podium probability across Formula 1 circuits and modern regulation eras (V8 2011–2013, Turbo-Hybrid 2014–2021, Ground-Effect 2022–2025, 2026 Regulations). Using an end-to-end Medallion Lakehouse pipeline on Onyxia, we quantify circuit-level overtaking difficulty, pole-to-win conversion, and the correlation between pit-stop strategy (stop count and duration) and net positions gained. Every analytical metric is produced through automated Bronze-to-Gold transformations and independently verified across two query engines (PySpark and DuckDB).

## S3 Paths

All paths live under the Onyxia personal bucket `s3://$KUBERNETES_NAMESPACE` (`s3://user-l-louis-ece`):

- **Raw (Bronze):** `s3://user-l-louis-ece/f1/bronze/`
- **Cleaned (Silver Parquet):** `s3://user-l-louis-ece/f1/silver/`
- **Cleaned (Silver Iceberg Warehouse):** `s3://user-l-louis-ece/f1/warehouse/`
- **Quarantine (Invalid rows):** `s3://user-l-louis-ece/f1/quarantine/`
- **Analytical (Gold):** `s3://user-l-louis-ece/f1/gold/`

## Procedure for Reproduction

```bash
# 1. Clone repository and sync Python dependencies
git clone https://github.com/Aaronwip/bigdata_project.git
cd bigdata_project
uv sync

# 2. Export Onyxia S3 environment variables (refresh S3 profile if ExpiredToken occurs)
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
export S3_ENDPOINT_URL="https://$AWS_S3_ENDPOINT"

# 3. Download/verify raw dataset (enforces 1-5 MB constraint) and upload to Bronze S3
uv run python src/ingest/download_and_verify.py
uv run python src/ingest/upload_s3.py

# 4. Run Bronze data quality audit
uv run python src/audit/profile_bronze.py

# 5. Run Bronze -> Silver PySpark + Apache Iceberg pipeline
uv run python src/spark/bronze_to_silver.py

# 6. Run Silver -> Gold dbt + DuckDB transformations and data quality tests
cd src/dbt && uv run dbt build && cd ../..

# 7. Run independent cross-engine verification and benchmarks
uv run python src/verify/verify_gold.py
```

**Restart / Idempotency:** All pipeline stages overwrite their target prefixes/tables cleanly (`overwrite` / Iceberg `createOrReplace` / `dbt build --full-refresh`) and can be safely re-executed. If Onyxia STS tokens expire (`ExpiredToken` / `403`), restart the `vscode-pyspark` service or refresh `~/.aws/credentials` and regenerate DuckDB's `s3_onyxia_connection` secret.
