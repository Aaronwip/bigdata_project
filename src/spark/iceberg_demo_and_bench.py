#!/usr/bin/env python3
"""Apache Iceberg Metadata, Time Travel, Schema Evolution & Storage Benchmark.

Demonstrates Module 8 lakehouse capabilities on Onyxia S3 and collects exact
storage-size and query-latency measurements comparing:
  1. Bronze Raw CSV
  2. Silver Plain Parquet
  3. Silver Apache Iceberg (partitioned by regulation_era)

Note: Schema evolution and append/time-travel are executed on an isolated
table (`f1_lakehouse.silver.results_timetravel_demo`) so the production
`f1_lakehouse.silver.results` table remains strictly at 27,744 clean rows.

Executed on Onyxia vscode-pyspark (Spark 4.1.1 + Iceberg 1.11.0):
    uv run python src/spark/iceberg_demo_and_bench.py --mode s3
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

from bronze_to_silver import RESULTS_SCHEMA, build_spark_session, read_bronze_csv


def dir_size_local(path: Path) -> tuple[int, int]:
    if path.is_file():
        return path.stat().st_size, 1
    if not path.exists():
        return 0, 0
    files = [p for p in path.rglob("*") if p.is_file() and not p.name.endswith(".crc")]
    return sum(p.stat().st_size for p in files), len(files)


def prefix_size_s3(bucket: str, prefix: str) -> tuple[int, int]:
    import boto3

    endpoint = os.environ.get("S3_ENDPOINT_URL") or (
        f"https://{os.environ['AWS_S3_ENDPOINT']}" if os.environ.get("AWS_S3_ENDPOINT") else None
    )
    profile = os.environ.get("AWS_PROFILE")
    session = boto3.Session(profile_name=profile) if profile else boto3.Session()
    s3 = session.client("s3", endpoint_url=endpoint)
    paginator = s3.get_paginator("list_objects_v2")
    total_bytes = 0
    file_count = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            total_bytes += int(obj["Size"])
            file_count += 1
    return total_bytes, file_count


def measure_prefix(mode: str, bucket: str, prefix: str, local_root: Path) -> tuple[int, int]:
    if mode == "s3":
        return prefix_size_s3(bucket, prefix)
    return dir_size_local(local_root / bucket / prefix)


def time_query(fn, runs: int = 5) -> dict[str, float]:
    # Warmup run to exclude JVM/JIT/cache cold-start skew
    fn()
    timings_ms: list[float] = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn()
        timings_ms.append((time.perf_counter() - t0) * 1000.0)
    return {
        "mean_ms": round(statistics.mean(timings_ms), 2),
        "median_ms": round(statistics.median(timings_ms), 2),
        "min_ms": round(min(timings_ms), 2),
        "max_ms": round(max(timings_ms), 2),
    }


def parse_args() -> argparse.Namespace:
    default_bucket = os.environ.get(
        "LAB_BUCKET_NAME",
        os.environ.get("KUBERNETES_NAMESPACE", "user-l-louis-ece"),
    )
    parser = argparse.ArgumentParser(description="Iceberg metadata, time-travel & storage benchmark.")
    parser.add_argument(
        "--mode",
        choices=("s3", "local"),
        default="s3" if os.environ.get("KUBERNETES_NAMESPACE") else "local",
    )
    parser.add_argument("--bucket", type=str, default=default_bucket)
    parser.add_argument("--local-root", type=Path, default=Path("local_s3"))
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--out-json", type=Path, default=Path("data/audit/iceberg_benchmark.json"))
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    ns = os.environ.get("KUBERNETES_NAMESPACE", "local-dev")
    utc_now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"=== Iceberg Metadata, Time Travel & Benchmark | NS={ns} | Mode={args.mode} | {utc_now} ===")

    if args.mode == "s3":
        base_uri = f"s3a://{args.bucket}/f1"
    else:
        base_uri = (args.local_root / args.bucket / "f1").resolve().as_uri()

    bronze_uri = f"{base_uri}/bronze"
    silver_uri = f"{base_uri}/silver"
    warehouse_uri = f"{base_uri}/warehouse"

    spark = build_spark_session(args.mode, warehouse_uri)
    try:
        # -------------------------------------------------------------------
        # 1. Inspect production Iceberg table metadata & data files
        # -------------------------------------------------------------------
        print("\n--- 1. Production Iceberg Snapshots (f1_lakehouse.silver.results) ---")
        spark.sql(
            """
            SELECT snapshot_id, operation, committed_at
            FROM f1_lakehouse.silver.results.snapshots
            ORDER BY committed_at
            """
        ).show(truncate=False)

        print("--- 2. Production Iceberg Data Files (partitioned by regulation_era) ---")
        spark.sql(
            """
            SELECT partition, file_format, record_count, file_size_in_bytes
            FROM f1_lakehouse.silver.results.files
            ORDER BY record_count DESC
            """
        ).show(truncate=False)

        # -------------------------------------------------------------------
        # 2. Isolated Schema Evolution + Snapshot Time Travel Demo
        # -------------------------------------------------------------------
        print("--- 3. Schema Evolution & Snapshot Time Travel Demo ---")
        demo_tbl = "f1_lakehouse.silver.results_timetravel_demo"
        spark.sql(f"DROP TABLE IF EXISTS {demo_tbl}")
        spark.table("f1_lakehouse.silver.results").writeTo(demo_tbl).partitionedBy(
            "regulation_era"
        ).create()

        snap_v1 = spark.sql(
            f"SELECT snapshot_id FROM {demo_tbl}.snapshots ORDER BY committed_at ASC"
        ).collect()[0]["snapshot_id"]
        count_v1 = spark.table(demo_tbl).count()

        # Metadata-only schema evolution (zero Parquet files rewritten)
        spark.sql(f"ALTER TABLE {demo_tbl} ADD COLUMN ingestion_source STRING")

        # Append 1 synthetic verification row using the evolved schema
        spark.sql(
            f"""
            INSERT INTO {demo_tbl}
            SELECT
                -1 AS result_id, race_id, driver_id, constructor_id, status_id,
                car_number, grid_position, finish_position, position_text, position_order,
                points, laps_completed, race_milliseconds, fastest_lap_number,
                fastest_lap_speed_kph, did_not_start, started_from_pit_lane,
                is_dnf, is_podium, is_win, positions_gained, season_year,
                regulation_era, 'iceberg-schema-evolution-demo' AS ingestion_source
            FROM {demo_tbl}
            LIMIT 1
            """
        )

        snaps = spark.sql(
            f"""
            SELECT snapshot_id, operation, committed_at
            FROM {demo_tbl}.snapshots
            ORDER BY committed_at ASC
            """
        ).collect()
        count_v2 = spark.table(demo_tbl).count()
        count_time_travel = spark.sql(
            f"SELECT count(*) AS c FROM {demo_tbl} VERSION AS OF {snap_v1}"
        ).collect()[0]["c"]

        assert count_v1 == 27_744, f"Expected 27744 in v1, got {count_v1}"
        assert count_v2 == 27_745, f"Expected 27745 in v2, got {count_v2}"
        assert count_time_travel == count_v1, "Time travel snapshot count mismatch!"
        print(
            f"Snapshot v1 ({snap_v1}): {count_v1:,} rows\n"
            f"Snapshot v2 ({snaps[-1]['snapshot_id']}): {count_v2:,} rows (after ALTER TABLE + INSERT)\n"
            f"VERSION AS OF {snap_v1}: {count_time_travel:,} rows -> TIME TRAVEL VERIFIED!"
        )

        # Clean up isolated demo table so warehouse stays clean
        spark.sql(f"DROP TABLE IF EXISTS {demo_tbl}")

        # -------------------------------------------------------------------
        # 3. Storage Footprint Comparison: Bronze CSV vs Silver Parquet vs Iceberg
        # -------------------------------------------------------------------
        print("\n--- 4. Storage Footprint Comparison (Bytes & Compression Ratio) ---")
        csv_res_b, csv_res_n = measure_prefix(args.mode, args.bucket, "f1/bronze/results.csv", args.local_root)
        pq_res_b, pq_res_n = measure_prefix(args.mode, args.bucket, "f1/silver/results.parquet/", args.local_root)
        ice_res_data_b, ice_res_data_n = measure_prefix(
            args.mode, args.bucket, "f1/warehouse/silver/results/data/", args.local_root
        )
        ice_res_meta_b, ice_res_meta_n = measure_prefix(
            args.mode, args.bucket, "f1/warehouse/silver/results/metadata/", args.local_root
        )

        csv_all_b, csv_all_n = measure_prefix(args.mode, args.bucket, "f1/bronze/", args.local_root)
        pq_all_b, pq_all_n = measure_prefix(args.mode, args.bucket, "f1/silver/", args.local_root)
        ice_all_b, ice_all_n = measure_prefix(args.mode, args.bucket, "f1/warehouse/silver/", args.local_root)

        ratio_pq = round(csv_res_b / pq_res_b, 2) if pq_res_b else 0.0
        ratio_ice = round(csv_res_b / (ice_res_data_b + ice_res_meta_b), 2) if (ice_res_data_b + ice_res_meta_b) else 0.0
        print(
            f"results table -> CSV: {csv_res_b/1024:,.1f} KB ({csv_res_n} file) | "
            f"Parquet: {pq_res_b/1024:,.1f} KB ({pq_res_n} files, {ratio_pq}x smaller) | "
            f"Iceberg: {(ice_res_data_b+ice_res_meta_b)/1024:,.1f} KB "
            f"(data={ice_res_data_b/1024:,.1f} KB + meta={ice_res_meta_b/1024:,.1f} KB, {ratio_ice}x smaller)"
        )
        print(
            f"All 8 tables  -> Bronze CSV: {csv_all_b/1024:,.1f} KB ({csv_all_n} objs) | "
            f"Silver Parquet: {pq_all_b/1024:,.1f} KB ({pq_all_n} objs) | "
            f"Silver Iceberg: {ice_all_b/1024:,.1f} KB ({ice_all_n} objs)"
        )

        # -------------------------------------------------------------------
        # 4. Query Latency Benchmark (Filtered Analytical Aggregation)
        # -------------------------------------------------------------------
        print(f"\n--- 5. Spark Query Latency Benchmark ({args.runs} timed runs after warmup) ---")

        def q_csv():
            df = read_bronze_csv(spark, f"{bronze_uri}/results.csv", RESULTS_SCHEMA)
            return df.filter("grid = 1").groupBy("statusId").count().collect()

        def q_parquet():
            df = spark.read.parquet(f"{silver_uri}/results.parquet")
            return (
                df.filter("regulation_era = 'Ground-Effect (2022-2025)' AND grid_position = 1")
                .groupBy("is_win")
                .count()
                .collect()
            )

        def q_iceberg():
            return spark.sql(
                """
                SELECT is_win, count(*) AS cnt
                FROM f1_lakehouse.silver.results
                WHERE regulation_era = 'Ground-Effect (2022-2025)' AND grid_position = 1
                GROUP BY is_win
                """
            ).collect()

        lat_csv = time_query(q_csv, runs=args.runs)
        lat_pq = time_query(q_parquet, runs=args.runs)
        lat_ice = time_query(q_iceberg, runs=args.runs)

        print(f"Bronze CSV scan       : mean={lat_csv['mean_ms']} ms (median={lat_csv['median_ms']} ms)")
        print(f"Silver Parquet scan   : mean={lat_pq['mean_ms']} ms (median={lat_pq['median_ms']} ms)")
        print(f"Silver Iceberg pruned : mean={lat_ice['mean_ms']} ms (median={lat_ice['median_ms']} ms)")

        bench = {
            "executed_at_utc": utc_now,
            "namespace": ns,
            "mode": args.mode,
            "time_travel_verified": True,
            "time_travel_v1_snapshot_id": str(snap_v1),
            "time_travel_v1_rows": count_v1,
            "time_travel_v2_rows": count_v2,
            "storage_bytes": {
                "results_csv": {"bytes": csv_res_b, "objects": csv_res_n},
                "results_parquet": {"bytes": pq_res_b, "objects": pq_res_n},
                "results_iceberg_data": {"bytes": ice_res_data_b, "objects": ice_res_data_n},
                "results_iceberg_meta": {"bytes": ice_res_meta_b, "objects": ice_res_meta_n},
                "all_bronze_csv": {"bytes": csv_all_b, "objects": csv_all_n},
                "all_silver_parquet": {"bytes": pq_all_b, "objects": pq_all_n},
                "all_silver_iceberg": {"bytes": ice_all_b, "objects": ice_all_n},
            },
            "query_latency_ms": {
                "bronze_csv": lat_csv,
                "silver_parquet": lat_pq,
                "silver_iceberg_partition_pruned": lat_ice,
            },
        }
        args.out_json.parent.mkdir(parents=True, exist_ok=True)
        args.out_json.write_text(json.dumps(bench, indent=2) + "\n", encoding="utf-8")
        print(f"\n[OK] Benchmark report saved to {args.out_json}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
