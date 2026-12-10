#!/usr/bin/env python3
"""Bronze Data Quality Auditor for the Formula 1 Medallion Pipeline.

Reads the 8 raw Bronze CSV tables from Onyxia S3 (--mode s3) or the local Bronze
mirror (--mode local), profiles exact row counts, primary-key duplicates, foreign-key
integrity, and real data-quality anomalies with verbatim examples for the Silver
cleaning rules and project report.

Usage:
    python src/audit/profile_bronze.py --mode local
    uv run python src/audit/profile_bronze.py --mode s3
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

TABLES = (
    "results.csv",
    "pit_stops.csv",
    "qualifying.csv",
    "races.csv",
    "drivers.csv",
    "constructors.csv",
    "circuits.csv",
    "status.csv",
)

SENTINELS = {"\\N", ""}
NUMERIC_RE = re.compile(r"^\d+(\.\d+)?$")


def read_csv_rows_local(bronze_dir: Path, filename: str) -> list[dict[str, str]]:
    path = bronze_dir / filename
    with path.open("r", encoding="utf-8", errors="replace", newline="") as f:
        return list(csv.DictReader(f))


def read_csv_rows_s3(bucket: str, prefix: str, filename: str) -> list[dict[str, str]]:
    import boto3

    endpoint = os.environ.get("S3_ENDPOINT_URL") or (
        f"https://{os.environ['AWS_S3_ENDPOINT']}"
        if os.environ.get("AWS_S3_ENDPOINT")
        else None
    )
    profile = os.environ.get("AWS_PROFILE")
    session = boto3.Session(profile_name=profile) if profile else boto3.Session()
    s3 = session.client("s3", endpoint_url=endpoint)
    key = f"{prefix.rstrip('/')}/{filename}"
    obj = s3.get_object(Bucket=bucket, Key=key)
    body = obj["Body"].read().decode("utf-8", errors="replace")
    return list(csv.DictReader(io.StringIO(body)))


def load_all_tables(args: argparse.Namespace) -> dict[str, list[dict[str, str]]]:
    data: dict[str, list[dict[str, str]]] = {}
    for fname in TABLES:
        if args.mode == "local":
            bronze_dir = args.local_root / args.bucket / args.prefix
            data[fname] = read_csv_rows_local(bronze_dir, fname)
        else:
            data[fname] = read_csv_rows_s3(args.bucket, args.prefix, fname)
    return data


def audit_bronze(data: dict[str, list[dict[str, str]]]) -> dict:
    results = data["results.csv"]
    pit_stops = data["pit_stops.csv"]
    qualifying = data["qualifying.csv"]
    races = data["races.csv"]
    drivers = data["drivers.csv"]
    constructors = data["constructors.csv"]
    circuits = data["circuits.csv"]
    status = data["status.csv"]

    races_by_id = {r["raceId"]: r for r in races}
    drivers_by_id = {d["driverId"]: d for d in drivers}
    status_by_id = {s["statusId"]: s["status"] for s in status}
    constructors_by_id = {c["constructorId"]: c for c in constructors}
    circuits_by_id = {c["circuitId"]: c for c in circuits}

    # 1. Sentinel '\N' and empty string audit across all tables
    sentinel_summary: dict[str, dict] = {}
    total_sentinel_cells = 0
    total_rows_with_sentinel = 0
    for fname, rows in data.items():
        rows_with_backslash_n = 0
        rows_with_empty = 0
        col_counts: Counter[str] = Counter()
        for row in rows:
            has_bn = False
            has_emp = False
            for k, v in row.items():
                if v == "\\N":
                    has_bn = True
                    col_counts[k] += 1
                    total_sentinel_cells += 1
                elif v == "":
                    has_emp = True
                    col_counts[f"{k} (empty)"] += 1
            if has_bn:
                rows_with_backslash_n += 1
            if has_emp:
                rows_with_empty += 1
        total_rows_with_sentinel += rows_with_backslash_n
        sentinel_summary[fname] = {
            "total_rows": len(rows),
            "rows_with_backslash_N": rows_with_backslash_n,
            "rows_with_empty_str": rows_with_empty,
            "top_columns": dict(col_counts.most_common(5)),
        }

    # 2. Pit-lane / zero grid starts (grid == '0') in results.csv
    grid_zero_all = [r for r in results if r["grid"] == "0"]
    grid_zero_modern = [
        r for r in grid_zero_all
        if r["raceId"] in races_by_id and int(races_by_id[r["raceId"]]["year"]) >= 2011
    ]
    grid_zero_examples = []
    for r in grid_zero_modern[:3]:
        race = races_by_id.get(r["raceId"], {})
        drv = drivers_by_id.get(r["driverId"], {})
        grid_zero_examples.append(
            {
                "resultId": r["resultId"],
                "year": race.get("year"),
                "race": race.get("name"),
                "driver": f"{drv.get('forename', '')} {drv.get('surname', '')}".strip(),
                "grid": r["grid"],
                "positionOrder": r["positionOrder"],
                "positionText": r["positionText"],
            }
        )

    # 3. Mixed pit-stop duration format & red-flag outliers in pit_stops.csv
    pit_colon_format = [p for p in pit_stops if ":" in p["duration"]]
    pit_non_numeric = [p for p in pit_stops if not NUMERIC_RE.match(p["duration"])]
    pit_extreme_ms = [
        p for p in pit_stops
        if p["milliseconds"].isdigit() and int(p["milliseconds"]) > 120_000
    ]
    pit_invalid_ms = [
        p for p in pit_stops
        if not p["milliseconds"].isdigit() or int(p["milliseconds"]) <= 0
    ]
    pit_examples = []
    for p in pit_colon_format[:3]:
        race = races_by_id.get(p["raceId"], {})
        drv = drivers_by_id.get(p["driverId"], {})
        pit_examples.append(
            {
                "raceId": p["raceId"],
                "year": race.get("year"),
                "race": race.get("name"),
                "driver": f"{drv.get('forename', '')} {drv.get('surname', '')}".strip(),
                "stop": p["stop"],
                "lap": p["lap"],
                "duration": p["duration"],
                "milliseconds": p["milliseconds"],
            }
        )

    # 4. DNF / non-classified finishes (position == '\N')
    dnf_all = [r for r in results if r["position"] in SENTINELS]
    dnf_modern = [
        r for r in dnf_all
        if r["raceId"] in races_by_id and int(races_by_id[r["raceId"]]["year"]) >= 2011
    ]
    dnf_status_counts = Counter(
        status_by_id.get(r["statusId"], f"Unknown({r['statusId']})") for r in dnf_modern
    )
    dnf_examples = []
    for r in dnf_modern[:3]:
        race = races_by_id.get(r["raceId"], {})
        drv = drivers_by_id.get(r["driverId"], {})
        dnf_examples.append(
            {
                "resultId": r["resultId"],
                "year": race.get("year"),
                "race": race.get("name"),
                "driver": f"{drv.get('forename', '')} {drv.get('surname', '')}".strip(),
                "position": r["position"],
                "positionText": r["positionText"],
                "positionOrder": r["positionOrder"],
                "status": status_by_id.get(r["statusId"], ""),
            }
        )

    # 5. Qualifying missing Q1/Q2/Q3 times
    qual_missing_q1 = sum(1 for q in qualifying if q["q1"] in SENTINELS)
    qual_missing_q2 = sum(1 for q in qualifying if q["q2"] in SENTINELS)
    qual_missing_q3 = sum(1 for q in qualifying if q["q3"] in SENTINELS)

    # 6. Duplicate keys & shared drives (multiple rows for same raceId + driverId)
    result_id_dupes = len(results) - len({r["resultId"] for r in results})
    race_driver_counts = Counter((r["raceId"], r["driverId"]) for r in results)
    shared_drive_pairs = {k: v for k, v in race_driver_counts.items() if v > 1}
    shared_drive_rows = sum(shared_drive_pairs.values())
    shared_drive_modern = sum(
        v
        for (rid, _), v in shared_drive_pairs.items()
        if rid in races_by_id and int(races_by_id[rid]["year"]) >= 2011
    )

    pit_pk_dupes = len(pit_stops) - len(
        {(p["raceId"], p["driverId"], p["stop"]) for p in pit_stops}
    )

    # 7. Referential integrity checks (orphan foreign keys)
    orphan_checks = {
        "results_missing_raceId": sum(1 for r in results if r["raceId"] not in races_by_id),
        "results_missing_driverId": sum(1 for r in results if r["driverId"] not in drivers_by_id),
        "results_missing_constructorId": sum(
            1 for r in results if r["constructorId"] not in constructors_by_id
        ),
        "results_missing_statusId": sum(1 for r in results if r["statusId"] not in status_by_id),
        "pit_stops_missing_raceId": sum(1 for p in pit_stops if p["raceId"] not in races_by_id),
        "pit_stops_missing_driverId": sum(
            1 for p in pit_stops if p["driverId"] not in drivers_by_id
        ),
        "races_missing_circuitId": sum(1 for r in races if r["circuitId"] not in circuits_by_id),
    }

    # Modern era (2011-2026) scope counts
    modern_results_count = sum(
        1 for r in results
        if r["raceId"] in races_by_id and int(races_by_id[r["raceId"]]["year"]) >= 2011
    )
    modern_races_count = sum(1 for r in races if int(r["year"]) >= 2011)

    return {
        "scope": {
            "total_results_1950_2026": len(results),
            "modern_results_2011_2026": modern_results_count,
            "modern_races_2011_2026": modern_races_count,
            "total_pit_stops": len(pit_stops),
            "total_qualifying": len(qualifying),
        },
        "anomalies": {
            "sentinel_backslash_N": {
                "total_cells_across_all_tables": total_sentinel_cells,
                "total_rows_affected_across_all_tables": total_rows_with_sentinel,
                "per_table": sentinel_summary,
            },
            "grid_zero_pit_lane_starts": {
                "rows_all_years": len(grid_zero_all),
                "rows_modern_2011_2026": len(grid_zero_modern),
                "examples_modern": grid_zero_examples,
            },
            "pit_stop_duration_format_and_red_flags": {
                "rows_with_colon_M_SS_format": len(pit_colon_format),
                "rows_non_numeric_duration": len(pit_non_numeric),
                "rows_extreme_gt_120s_red_flag": len(pit_extreme_ms),
                "rows_invalid_or_nonpositive_ms": len(pit_invalid_ms),
                "examples": pit_examples,
            },
            "dnf_null_finish_position": {
                "rows_all_years": len(dnf_all),
                "rows_modern_2011_2026": len(dnf_modern),
                "top_modern_statuses": dict(dnf_status_counts.most_common(8)),
                "examples_modern": dnf_examples,
            },
            "qualifying_missing_sessions": {
                "missing_q1": qual_missing_q1,
                "missing_q2": qual_missing_q2,
                "missing_q3": qual_missing_q3,
            },
            "duplicate_keys_and_shared_drives": {
                "duplicate_resultId": result_id_dupes,
                "duplicate_pit_stop_pk": pit_pk_dupes,
                "shared_drive_race_driver_pairs_all_years": len(shared_drive_pairs),
                "shared_drive_rows_all_years": shared_drive_rows,
                "shared_drive_rows_modern_2011_2026": shared_drive_modern,
            },
            "referential_integrity_orphans": orphan_checks,
        },
    }


def print_report(report: dict) -> None:
    scope = report["scope"]
    anom = report["anomalies"]

    print("\n=== Dataset Scope ===")
    print(
        f"Results (all 1950-2026): {scope['total_results_1950_2026']:,} | "
        f"Modern (2011-2026): {scope['modern_results_2011_2026']:,} across {scope['modern_races_2011_2026']:,} races"
    )
    print(
        f"Pit stops: {scope['total_pit_stops']:,} | Qualifying: {scope['total_qualifying']:,}"
    )

    print("\n=== 1. Sentinel '\\N' Strings Across Bronze Tables ===")
    s_info = anom["sentinel_backslash_N"]
    print(
        f"Total '\\N' cells: {s_info['total_cells_across_all_tables']:,} "
        f"across {s_info['total_rows_affected_across_all_tables']:,} rows"
    )
    for fname, meta in s_info["per_table"].items():
        if meta["rows_with_backslash_N"] > 0 or meta["rows_with_empty_str"] > 0:
            print(
                f"  - {fname:<18}: {meta['rows_with_backslash_N']:>6,} rows with '\\N' "
                f"| {meta['rows_with_empty_str']:>6,} rows with empty str "
                f"| top cols: {meta['top_columns']}"
            )

    print("\n=== 2. Pit-Lane / Zero Grid Starts (grid = 0) ===")
    g = anom["grid_zero_pit_lane_starts"]
    print(
        f"Affected rows: {g['rows_all_years']:,} (all years) | "
        f"{g['rows_modern_2011_2026']:,} (modern 2011-2026)"
    )
    for ex in g["examples_modern"]:
        print(f"  Example: {ex}")

    print("\n=== 3. Pit-Stop Duration Format (M:SS.mmm) & Red-Flag Outliers (>120s) ===")
    p = anom["pit_stop_duration_format_and_red_flags"]
    print(
        f"Non-numeric 'M:SS.mmm' duration rows: {p['rows_with_colon_M_SS_format']:,} | "
        f"Extreme >120s (red-flag holds): {p['rows_extreme_gt_120s_red_flag']:,} | "
        f"Invalid ms: {p['rows_invalid_or_nonpositive_ms']:,}"
    )
    for ex in p["examples"]:
        print(f"  Example: {ex}")

    print("\n=== 4. DNF / Non-Classified Finishes (position = '\\N') ===")
    d = anom["dnf_null_finish_position"]
    print(
        f"Affected rows: {d['rows_all_years']:,} (all years) | "
        f"{d['rows_modern_2011_2026']:,} (modern 2011-2026)"
    )
    print(f"  Top modern statuses: {d['top_modern_statuses']}")
    for ex in d["examples_modern"][:2]:
        print(f"  Example: {ex}")

    print("\n=== 5. Qualifying Missing Q1/Q2/Q3 ===")
    q = anom["qualifying_missing_sessions"]
    print(
        f"Missing Q1: {q['missing_q1']:,} | Missing Q2: {q['missing_q2']:,} | Missing Q3: {q['missing_q3']:,}"
    )

    print("\n=== 6. Keys, Shared Drives & Referential Integrity ===")
    k = anom["duplicate_keys_and_shared_drives"]
    print(
        f"Duplicate resultId: {k['duplicate_resultId']} | "
        f"Duplicate pit_stop PK: {k['duplicate_pit_stop_pk']} | "
        f"Shared-drive rows (historical 1950s): {k['shared_drive_rows_all_years']} "
        f"(modern 2011-2026: {k['shared_drive_rows_modern_2011_2026']})"
    )
    print(f"Orphan FK counts: {anom['referential_integrity_orphans']}")


def parse_args() -> argparse.Namespace:
    default_bucket = os.environ.get(
        "LAB_BUCKET_NAME",
        os.environ.get("KUBERNETES_NAMESPACE", "user-l-louis-ece"),
    )
    parser = argparse.ArgumentParser(description="Audit F1 Bronze CSV data quality.")
    parser.add_argument(
        "--mode",
        choices=("s3", "local"),
        default="s3" if os.environ.get("KUBERNETES_NAMESPACE") else "local",
    )
    parser.add_argument("--bucket", type=str, default=default_bucket)
    parser.add_argument("--prefix", type=str, default="f1/bronze")
    parser.add_argument("--local-root", type=Path, default=Path("local_s3"))
    parser.add_argument("--out-json", type=Path, default=Path("data/audit/bronze_audit.json"))
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    ns = os.environ.get("KUBERNETES_NAMESPACE", "local-dev")
    utc_now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"=== Bronze Data Quality Audit | NS={ns} | Mode={args.mode} | {utc_now} ===")

    data = load_all_tables(args)
    report = audit_bronze(data)
    print_report(report)

    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"\n[OK] Audit JSON saved to {args.out_json}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
