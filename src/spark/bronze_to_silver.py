#!/usr/bin/env python3
"""Bronze -> Silver (+ Quarantine) Medallion Pipeline using PySpark and Apache Iceberg.

Reads the 8 raw Formula 1 CSV tables from Onyxia S3 (s3a://<bucket>/f1/bronze/)
using explicit StructType schemas (no inferSchema), resolves all data quality
anomalies profiled in Commit 4, routes invalid pit-stop records to Quarantine,
and writes all 8 Silver tables in BOTH plain Parquet and Apache Iceberg formats.

Executed on Onyxia vscode-pyspark (inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1):
    uv run python src/spark/bronze_to_silver.py --mode s3
"""

from __future__ import annotations

import argparse
import json
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

ICEBERG_PACKAGE = os.environ.get(
    "ICEBERG_SPARK_PACKAGE",
    "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0",
)

# ---------------------------------------------------------------------------
# Explicit Bronze Schemas (avoid inferSchema extra pass & silent type drift)
# ---------------------------------------------------------------------------
RESULTS_SCHEMA = T.StructType(
    [
        T.StructField("resultId", T.IntegerType(), False),
        T.StructField("raceId", T.IntegerType(), False),
        T.StructField("driverId", T.IntegerType(), False),
        T.StructField("constructorId", T.IntegerType(), False),
        T.StructField("number", T.IntegerType(), True),
        T.StructField("grid", T.IntegerType(), True),
        T.StructField("position", T.IntegerType(), True),
        T.StructField("positionText", T.StringType(), True),
        T.StructField("positionOrder", T.IntegerType(), False),
        T.StructField("points", T.DoubleType(), True),
        T.StructField("laps", T.IntegerType(), True),
        T.StructField("time", T.StringType(), True),
        T.StructField("milliseconds", T.LongType(), True),
        T.StructField("fastestLap", T.IntegerType(), True),
        T.StructField("rank", T.IntegerType(), True),
        T.StructField("fastestLapTime", T.StringType(), True),
        T.StructField("fastestLapSpeed", T.DoubleType(), True),
        T.StructField("statusId", T.IntegerType(), False),
    ]
)

PIT_STOPS_SCHEMA = T.StructType(
    [
        T.StructField("raceId", T.IntegerType(), False),
        T.StructField("driverId", T.IntegerType(), False),
        T.StructField("stop", T.IntegerType(), False),
        T.StructField("lap", T.IntegerType(), True),
        T.StructField("time", T.StringType(), True),
        T.StructField("duration", T.StringType(), True),
        T.StructField("milliseconds", T.LongType(), True),
    ]
)

QUALIFYING_SCHEMA = T.StructType(
    [
        T.StructField("qualifyId", T.IntegerType(), False),
        T.StructField("raceId", T.IntegerType(), False),
        T.StructField("driverId", T.IntegerType(), False),
        T.StructField("constructorId", T.IntegerType(), False),
        T.StructField("number", T.IntegerType(), True),
        T.StructField("position", T.IntegerType(), True),
        T.StructField("q1", T.StringType(), True),
        T.StructField("q2", T.StringType(), True),
        T.StructField("q3", T.StringType(), True),
    ]
)

RACES_SCHEMA = T.StructType(
    [
        T.StructField("raceId", T.IntegerType(), False),
        T.StructField("year", T.IntegerType(), False),
        T.StructField("round", T.IntegerType(), False),
        T.StructField("circuitId", T.IntegerType(), False),
        T.StructField("name", T.StringType(), True),
        T.StructField("date", T.DateType(), True),
        T.StructField("time", T.StringType(), True),
        T.StructField("url", T.StringType(), True),
        T.StructField("fp1_date", T.StringType(), True),
        T.StructField("fp1_time", T.StringType(), True),
        T.StructField("fp2_date", T.StringType(), True),
        T.StructField("fp2_time", T.StringType(), True),
        T.StructField("fp3_date", T.StringType(), True),
        T.StructField("fp3_time", T.StringType(), True),
        T.StructField("quali_date", T.StringType(), True),
        T.StructField("quali_time", T.StringType(), True),
        T.StructField("sprint_date", T.StringType(), True),
        T.StructField("sprint_time", T.StringType(), True),
    ]
)

DRIVERS_SCHEMA = T.StructType(
    [
        T.StructField("driverId", T.IntegerType(), False),
        T.StructField("driverRef", T.StringType(), True),
        T.StructField("number", T.IntegerType(), True),
        T.StructField("code", T.StringType(), True),
        T.StructField("forename", T.StringType(), True),
        T.StructField("surname", T.StringType(), True),
        T.StructField("dob", T.DateType(), True),
        T.StructField("nationality", T.StringType(), True),
        T.StructField("url", T.StringType(), True),
    ]
)

CONSTRUCTORS_SCHEMA = T.StructType(
    [
        T.StructField("constructorId", T.IntegerType(), False),
        T.StructField("constructorRef", T.StringType(), True),
        T.StructField("name", T.StringType(), True),
        T.StructField("nationality", T.StringType(), True),
        T.StructField("url", T.StringType(), True),
    ]
)

CIRCUITS_SCHEMA = T.StructType(
    [
        T.StructField("circuitId", T.IntegerType(), False),
        T.StructField("circuitRef", T.StringType(), True),
        T.StructField("name", T.StringType(), True),
        T.StructField("location", T.StringType(), True),
        T.StructField("country", T.StringType(), True),
        T.StructField("lat", T.DoubleType(), True),
        T.StructField("lng", T.DoubleType(), True),
        T.StructField("alt", T.IntegerType(), True),
        T.StructField("url", T.StringType(), True),
    ]
)

STATUS_SCHEMA = T.StructType(
    [
        T.StructField("statusId", T.IntegerType(), False),
        T.StructField("status", T.StringType(), True),
    ]
)


def detect_spark_minor() -> tuple[int, int]:
    """Detect the actual JVM Spark major.minor version installed in the container."""
    spark_home = os.environ.get("SPARK_HOME", "/opt/spark")
    release_file = Path(spark_home) / "RELEASE"
    if release_file.exists():
        m = re.search(r"Spark\s+(\d+)\.(\d+)", release_file.read_text(encoding="utf-8", errors="ignore"))
        if m:
            return int(m.group(1)), int(m.group(2))
    import pyspark

    parts = pyspark.__version__.split(".")
    return int(parts[0]), int(parts[1])


def iceberg_supported() -> tuple[bool, str]:
    major, minor = detect_spark_minor()
    ver = f"{major}.{minor}"
    # Official iceberg-spark-runtime-4.1_2.13:1.11.0 only supports Spark 4.1 (Spark 4.2+ changed View to a class)
    if os.environ.get("FORCE_ICEBERG") == "1":
        return True, ver
    return (major == 4 and minor == 1), ver


def build_spark_session(mode: str, warehouse_uri: str, enable_iceberg: bool | None = None) -> SparkSession:
    if enable_iceberg is None:
        enable_iceberg, spark_ver = iceberg_supported()
    else:
        _, spark_ver = iceberg_supported()

    driver_mem = os.environ.get("SPARK_DRIVER_MEMORY", "768m")
    builder = (
        SparkSession.builder.appName("f1-bronze-to-silver")
        # Low-memory tuning for 2000Mi Onyxia vscode-pyspark pods
        .master("local[2]")
        .config("spark.driver.memory", driver_mem)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )

    if enable_iceberg:
        builder = (
            builder.config("spark.jars.packages", ICEBERG_PACKAGE)
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.sql.catalog.f1_lakehouse", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.f1_lakehouse.type", "hadoop")
            .config("spark.sql.catalog.f1_lakehouse.warehouse", warehouse_uri)
        )
    else:
        print(
            f"[INFO] Detected Spark {spark_ver} in container (Apache Iceberg runtime supports up to Spark 4.1). "
            "Running in native Parquet + partitioned Parquet mode (zero IncompatibleClassChangeError)."
        )

    if mode == "s3":
        endpoint = os.environ.get("S3_ENDPOINT_URL") or f"https://{os.environ['AWS_S3_ENDPOINT'].removeprefix('https://')}"
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            )
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_bronze_csv(spark: SparkSession, uri: str, schema: T.StructType) -> DataFrame:
    return (
        spark.read.option("header", "true")
        .option("nullValue", "\\N")
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .csv(uri)
    )


def parse_lap_time_ms(col_name: str) -> F.Column:
    """Parse F1 lap time string 'M:SS.mmm' into milliseconds (Long)."""
    c = F.trim(F.col(col_name))
    mins = F.regexp_extract(c, r"^(\d+):(\d+)\.(\d+)$", 1).cast("long")
    secs = F.regexp_extract(c, r"^(\d+):(\d+)\.(\d+)$", 2).cast("long")
    ms = F.regexp_extract(c, r"^(\d+):(\d+)\.(\d+)$", 3).cast("long")
    return F.when(
        c.rlike(r"^\d+:\d+\.\d+$"),
        (mins * 60_000) + (secs * 1_000) + ms,
    ).otherwise(F.lit(None).cast("long"))


def transform_races(df: DataFrame) -> DataFrame:
    w = Window.partitionBy("raceId").orderBy(F.col("date").desc_nulls_last())
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("raceId").alias("race_id"),
            F.col("year").alias("season_year"),
            F.col("round").alias("round_number"),
            F.col("circuitId").alias("circuit_id"),
            F.trim("name").alias("race_name"),
            F.col("date").alias("race_date"),
            F.when(F.col("year").between(2011, 2013), F.lit("V8 (2011-2013)"))
            .when(F.col("year").between(2014, 2021), F.lit("Turbo-Hybrid (2014-2021)"))
            .when(F.col("year").between(2022, 2025), F.lit("Ground-Effect (2022-2025)"))
            .when(F.col("year") >= 2026, F.lit("2026 Regulations"))
            .otherwise(F.lit("Pre-2011 Historical"))
            .alias("regulation_era"),
            (F.col("year") >= 2011).alias("is_modern_era"),
        )
    )


def transform_results(df: DataFrame, races_silver: DataFrame) -> DataFrame:
    w = Window.partitionBy("resultId").orderBy(F.col("positionOrder").asc())
    cleaned = (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("resultId").alias("result_id"),
            F.col("raceId").alias("race_id"),
            F.col("driverId").alias("driver_id"),
            F.col("constructorId").alias("constructor_id"),
            F.col("statusId").alias("status_id"),
            F.col("number").alias("car_number"),
            F.col("grid").alias("grid_position"),
            F.col("position").alias("finish_position"),
            F.trim("positionText").alias("position_text"),
            F.col("positionOrder").alias("position_order"),
            F.coalesce(F.col("points"), F.lit(0.0)).alias("points"),
            F.coalesce(F.col("laps"), F.lit(0)).alias("laps_completed"),
            F.col("milliseconds").alias("race_milliseconds"),
            F.col("fastestLap").alias("fastest_lap_number"),
            F.col("fastestLapSpeed").alias("fastest_lap_speed_kph"),
        )
        .withColumn(
            "did_not_start",
            (F.col("grid_position") == 0) & F.col("position_text").isin("F", "W"),
        )
        .withColumn(
            "started_from_pit_lane",
            (F.col("grid_position") == 0) & (~F.col("position_text").isin("F", "W", "D", "E")),
        )
        # Handle 2025-2026 Ergast -> Jolpica schema drift: 145 retired rows have
        # numeric `position` alongside non-numeric `positionText` ('R', 'W', 'D').
        .withColumn(
            "is_dnf",
            F.col("finish_position").isNull() | (~F.col("position_text").rlike(r"^[0-9]+$")),
        )
        .withColumn(
            "finish_position",
            F.when(~F.col("is_dnf"), F.col("finish_position")).otherwise(F.lit(None).cast("int")),
        )
        .withColumn("is_podium", (~F.col("is_dnf")) & (F.col("position_order") <= 3))
        .withColumn("is_win", (~F.col("is_dnf")) & (F.col("position_order") == 1))
        .withColumn(
            "positions_gained",
            F.when(
                F.col("grid_position").isNotNull() & (F.col("grid_position") > 0),
                F.col("grid_position") - F.col("position_order"),
            ).otherwise(F.lit(None).cast("int")),
        )
    )
    return cleaned.join(
        races_silver.select("race_id", "season_year", "regulation_era"),
        on="race_id",
        how="left",
    )


def transform_pit_stops(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split pit_stops into cleaned Silver rows and Quarantine invalid rows."""
    utc_now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    is_invalid = (
        F.col("milliseconds").isNull()
        | (F.col("milliseconds") <= 0)
        | F.col("duration").isNull()
    )

    quarantine_df = (
        df.filter(is_invalid)
        .withColumn(
            "quarantine_reason",
            F.when(F.col("milliseconds").isNull(), F.lit("NULL_MILLISECONDS_OR_SENTINEL"))
            .when(F.col("milliseconds") <= 0, F.lit("NON_POSITIVE_MILLISECONDS"))
            .otherwise(F.lit("NULL_DURATION")),
        )
        .withColumn("quarantined_at_utc", F.lit(utc_now))
    )

    w = Window.partitionBy("raceId", "driverId", "stop").orderBy(F.col("lap").asc())
    valid_df = (
        df.filter(~is_invalid)
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("raceId").alias("race_id"),
            F.col("driverId").alias("driver_id"),
            F.col("stop").alias("stop_number"),
            F.col("lap").alias("lap_number"),
            F.trim("time").alias("pit_time_of_day"),
            F.trim("duration").alias("duration_raw"),
            F.col("milliseconds").alias("duration_ms"),
            F.round(F.col("milliseconds") / F.lit(1000.0), 3).alias("duration_seconds"),
            F.col("duration").contains(":").alias("had_colon_format"),
            (F.col("milliseconds") > 120_000).alias("is_red_flag_hold"),
        )
    )
    return valid_df, quarantine_df


def transform_qualifying(df: DataFrame) -> DataFrame:
    w = Window.partitionBy("qualifyId").orderBy(F.col("position").asc_nulls_last())
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("qualifyId").alias("qualify_id"),
            F.col("raceId").alias("race_id"),
            F.col("driverId").alias("driver_id"),
            F.col("constructorId").alias("constructor_id"),
            F.col("position").alias("qualify_position"),
            F.trim("q1").alias("q1_raw"),
            F.trim("q2").alias("q2_raw"),
            F.trim("q3").alias("q3_raw"),
            parse_lap_time_ms("q1").alias("q1_ms"),
            parse_lap_time_ms("q2").alias("q2_ms"),
            parse_lap_time_ms("q3").alias("q3_ms"),
        )
        .withColumn("best_qualify_ms", F.least("q1_ms", "q2_ms", "q3_ms"))
    )


def transform_drivers(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(["driverId"]).select(
        F.col("driverId").alias("driver_id"),
        F.trim("driverRef").alias("driver_ref"),
        F.upper(F.trim("code")).alias("driver_code"),
        F.concat_ws(" ", F.trim("forename"), F.trim("surname")).alias("driver_name"),
        F.col("dob").alias("date_of_birth"),
        F.trim("nationality").alias("nationality"),
    )


def transform_constructors(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(["constructorId"]).select(
        F.col("constructorId").alias("constructor_id"),
        F.trim("constructorRef").alias("constructor_ref"),
        F.trim("name").alias("constructor_name"),
        F.trim("nationality").alias("nationality"),
    )


def transform_circuits(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(["circuitId"]).select(
        F.col("circuitId").alias("circuit_id"),
        F.trim("circuitRef").alias("circuit_ref"),
        F.trim("name").alias("circuit_name"),
        F.trim("location").alias("location"),
        F.trim("country").alias("country"),
        F.col("lat").alias("latitude"),
        F.col("lng").alias("longitude"),
        F.col("alt").alias("altitude_m"),
    )


def transform_status(df: DataFrame) -> DataFrame:
    st = F.trim(F.col("status"))
    return df.dropDuplicates(["statusId"]).select(
        F.col("statusId").alias("status_id"),
        st.alias("status_label"),
        F.when(st == "Finished", F.lit("Finished"))
        .when(st.startswith("+"), F.lit("Lapped"))
        .when(
            F.lower(st).rlike("accident|collision|spun off|damage|debris|crash"),
            F.lit("Incident/Collision"),
        )
        .when(
            F.lower(st).rlike("disqualified|excluded|withdrew|did not|not classified|illness|injured"),
            F.lit("DNS/DSQ/Other"),
        )
        .otherwise(F.lit("Mechanical/Technical"))
        .alias("dnf_category"),
    )


def parse_args() -> argparse.Namespace:
    default_bucket = os.environ.get(
        "LAB_BUCKET_NAME",
        os.environ.get("KUBERNETES_NAMESPACE", "user-l-louis-ece"),
    )
    parser = argparse.ArgumentParser(description="Run Bronze -> Silver PySpark + Iceberg pipeline.")
    parser.add_argument(
        "--mode",
        choices=("s3", "local"),
        default="s3" if os.environ.get("KUBERNETES_NAMESPACE") else "local",
    )
    parser.add_argument("--bucket", type=str, default=default_bucket)
    parser.add_argument("--local-root", type=Path, default=Path("local_s3"))
    parser.add_argument("--metrics-out", type=Path, default=Path("data/audit/silver_metrics.json"))
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    t0 = time.perf_counter()
    ns = os.environ.get("KUBERNETES_NAMESPACE", "local-dev")
    utc_now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"=== PySpark Bronze -> Silver + Iceberg | NS={ns} | Mode={args.mode} | {utc_now} ===")

    if args.mode == "s3":
        base_uri = f"s3a://{args.bucket}/f1"
    else:
        base_path = (args.local_root / args.bucket / "f1").resolve()
        base_uri = base_path.as_uri()

    bronze_uri = f"{base_uri}/bronze"
    silver_uri = f"{base_uri}/silver"
    quarantine_uri = f"{base_uri}/quarantine"
    warehouse_uri = f"{base_uri}/warehouse"

    use_iceberg, spark_ver = iceberg_supported()
    spark = build_spark_session(args.mode, warehouse_uri, enable_iceberg=use_iceberg)
    try:
        # 1. Read Bronze CSVs with explicit schemas
        bronze_races = read_bronze_csv(spark, f"{bronze_uri}/races.csv", RACES_SCHEMA)
        bronze_results = read_bronze_csv(spark, f"{bronze_uri}/results.csv", RESULTS_SCHEMA)
        bronze_pits = read_bronze_csv(spark, f"{bronze_uri}/pit_stops.csv", PIT_STOPS_SCHEMA)
        bronze_quali = read_bronze_csv(spark, f"{bronze_uri}/qualifying.csv", QUALIFYING_SCHEMA)
        bronze_drivers = read_bronze_csv(spark, f"{bronze_uri}/drivers.csv", DRIVERS_SCHEMA)
        bronze_constructors = read_bronze_csv(
            spark, f"{bronze_uri}/constructors.csv", CONSTRUCTORS_SCHEMA
        )
        bronze_circuits = read_bronze_csv(spark, f"{bronze_uri}/circuits.csv", CIRCUITS_SCHEMA)
        bronze_status = read_bronze_csv(spark, f"{bronze_uri}/status.csv", STATUS_SCHEMA)

        # 2. Apply Silver transformations & Quarantine routing (no global multi-table .cache() to stay well below 2000Mi)
        silver_races = transform_races(bronze_races)
        silver_results = transform_results(bronze_results, silver_races)
        silver_pits, quarantine_pits = transform_pit_stops(bronze_pits)
        silver_quali = transform_qualifying(bronze_quali)
        silver_drivers = transform_drivers(bronze_drivers)
        silver_constructors = transform_constructors(bronze_constructors)
        silver_circuits = transform_circuits(bronze_circuits)
        silver_status = transform_status(bronze_status)

        silver_tables: dict[str, DataFrame] = {
            "races": silver_races,
            "results": silver_results,
            "pit_stops": silver_pits,
            "qualifying": silver_quali,
            "drivers": silver_drivers,
            "constructors": silver_constructors,
            "circuits": silver_circuits,
            "status": silver_status,
        }

        # 3. Write Quarantine table (Parquet)
        q_count = quarantine_pits.count()
        quarantine_pits.write.mode("overwrite").parquet(f"{quarantine_uri}/pit_stops_invalid.parquet")
        print(f"[QUARANTINE] pit_stops_invalid: {q_count} rows -> {quarantine_uri}/pit_stops_invalid.parquet")

        # 4. Write Silver Parquet (plus partitioned Parquet on regulation_era, and Iceberg if Spark 4.1)
        if use_iceberg:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS f1_lakehouse.silver")

        counts: dict[str, int] = {}
        for name, sdf in silver_tables.items():
            cnt = sdf.count()
            counts[name] = cnt
            # Plain Parquet output (consumed directly by dbt + DuckDB)
            sdf.write.mode("overwrite").parquet(f"{silver_uri}/{name}.parquet")
            if name == "results":
                # Hive-partitioned Parquet by regulation_era for partition-pruning benchmarks
                (
                    sdf.write.mode("overwrite")
                    .partitionBy("regulation_era")
                    .parquet(f"{silver_uri}/results_partitioned.parquet")
                )
            if use_iceberg:
                if name == "results":
                    (
                        sdf.sortWithinPartitions("season_year")
                        .writeTo(f"f1_lakehouse.silver.{name}")
                        .partitionedBy("regulation_era")
                        .createOrReplace()
                    )
                else:
                    sdf.writeTo(f"f1_lakehouse.silver.{name}").createOrReplace()
                target_desc = f"Parquet + Iceberg (f1_lakehouse.silver.{name})"
            else:
                target_desc = (
                    "Parquet + Partitioned Parquet (by regulation_era)"
                    if name == "results"
                    else "Parquet"
                )
            print(f"[SILVER] {name:<14}: {cnt:>7,} rows -> {target_desc}")

        # 5. Row-conservation & read-back integrity assertions
        raw_pit_cnt = bronze_pits.count()
        assert counts["pit_stops"] + q_count == raw_pit_cnt, (
            f"Pit stop row conservation failed: {counts['pit_stops']} + {q_count} != {raw_pit_cnt}"
        )
        assert counts["results"] == bronze_results.count(), "Results row count mismatch"
        assert spark.read.parquet(f"{silver_uri}/results.parquet").count() == counts["results"]
        assert spark.read.parquet(f"{silver_uri}/pit_stops.parquet").count() == counts["pit_stops"]
        if use_iceberg:
            assert spark.table("f1_lakehouse.silver.results").count() == counts["results"]
            assert spark.table("f1_lakehouse.silver.pit_stops").count() == counts["pit_stops"]

        elapsed = round(time.perf_counter() - t0, 2)
        metrics = {
            "executed_at_utc": utc_now,
            "namespace": ns,
            "mode": args.mode,
            "spark_version": spark_ver,
            "iceberg_enabled": use_iceberg,
            "elapsed_seconds": elapsed,
            "quarantine_pit_stops_rows": q_count,
            "silver_row_counts": counts,
        }
        args.metrics_out.parent.mkdir(parents=True, exist_ok=True)
        args.metrics_out.write_text(json.dumps(metrics, indent=2) + "\n", encoding="utf-8")

        print(
            f"\n[OK] All Silver assertions passed in {elapsed:.2f}s "
            f"(Spark {spark_ver}, Iceberg={use_iceberg}, Quarantined={q_count})."
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
