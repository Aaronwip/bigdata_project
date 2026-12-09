#!/usr/bin/env python3
"""Download and verify the curated Formula 1 Bronze dataset (strictly 1-5 MB).

Downloads the public Ergast-schema Formula 1 CSV archive from TracingInsights/RaceData
(CC0 / Public Domain) and extracts only the 8 relational tables required for our
research question, excluding lap_times.csv (~17 MB) to stay strictly inside the
1.00 MB - 5.00 MB project constraint.

Usage:
    python src/ingest/download_and_verify.py
    python src/ingest/download_and_verify.py --out-dir data/raw
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import sys
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_URL = (
    "https://github.com/TracingInsights/RaceData/releases/latest/download/data.zip"
)
FALLBACK_URL = (
    "https://raw.githubusercontent.com/rubenv/ergast-mrd/master/f1db_csv.zip"
)

# Curated 8-table relational subset (~2.5 - 4.0 MB total; excludes lap_times.csv)
REQUIRED_TABLES = (
    "results.csv",
    "pit_stops.csv",
    "qualifying.csv",
    "races.csv",
    "drivers.csv",
    "constructors.csv",
    "circuits.csv",
    "status.csv",
)

# Strict bounds covering both MiB (1,048,576 B) and decimal MB (5,000,000 B)
MIN_TOTAL_BYTES = 1_048_576  # >= 1.00 MiB (also > 1.00 MB)
MAX_TOTAL_BYTES = 5_000_000  # <= 5.00 MB (also < 4.77 MiB)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def download_zip(urls: list[str]) -> tuple[bytes, str]:
    last_err: Exception | None = None
    headers = {"User-Agent": "ece-bigdata-f1-project/1.0"}
    for url in urls:
        try:
            print(f"[INFO] Downloading archive from: {url}")
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=60) as resp:
                payload = resp.read()
            print(f"[INFO] Downloaded {len(payload):,} bytes from canonical URL")
            return payload, url
        except Exception as exc:  # noqa: BLE001
            print(f"[WARN] Download failed for {url}: {exc}", file=sys.stderr)
            last_err = exc
    raise RuntimeError(f"All dataset download URLs failed. Last error: {last_err}")


def inspect_csv(path: Path) -> tuple[int, list[str]]:
    with path.open("r", encoding="utf-8", errors="replace", newline="") as f:
        reader = csv.reader(f)
        try:
            header = next(reader)
        except StopIteration:
            return 0, []
        row_count = sum(1 for _ in reader)
    return row_count, header


def extract_and_verify(
    zip_bytes: bytes,
    out_dir: Path,
    source_url: str,
) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)

    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        members = {Path(name).name: name for name in zf.namelist() if not name.endswith("/")}
        missing = [t for t in REQUIRED_TABLES if t not in members]
        if missing:
            available = sorted(members.keys())
            raise FileNotFoundError(
                f"Missing required CSV tables in archive: {missing}. "
                f"Available files: {available}"
            )

        files_meta: list[dict] = []
        total_bytes = 0

        for table in REQUIRED_TABLES:
            raw_bytes = zf.read(members[table])
            dest = out_dir / table
            dest.write_bytes(raw_bytes)
            size_bytes = len(raw_bytes)
            total_bytes += size_bytes
            row_count, columns = inspect_csv(dest)
            files_meta.append(
                {
                    "file": table,
                    "size_bytes": size_bytes,
                    "size_kb": round(size_bytes / 1024, 2),
                    "rows": row_count,
                    "columns": columns,
                    "sha256": sha256_bytes(raw_bytes),
                }
            )

    if not (MIN_TOTAL_BYTES <= total_bytes <= MAX_TOTAL_BYTES):
        raise ValueError(
            f"Total raw dataset size {total_bytes:,} bytes "
            f"({total_bytes / 1_000_000:.3f} MB) violates the strict 1-5 MB constraint "
            f"([{MIN_TOTAL_BYTES:,}, {MAX_TOTAL_BYTES:,}] bytes)."
        )

    manifest = {
        "dataset_name": "Formula 1 World Championship Dataset (Ergast / TracingInsights subset)",
        "source_url": source_url,
        "license": "CC0 1.0 Universal (Public Domain)",
        "downloaded_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "total_bytes": total_bytes,
        "total_mb_decimal": round(total_bytes / 1_000_000, 3),
        "total_mib_binary": round(total_bytes / (1024 * 1024), 3),
        "size_constraint_passed": True,
        "tables": files_meta,
    }

    manifest_path = out_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def print_summary(manifest: dict) -> None:
    print("\n=== F1 Bronze Dataset Verification Summary ===")
    print(f"Downloaded (UTC) : {manifest['downloaded_at_utc']}")
    print(f"Source URL       : {manifest['source_url']}")
    print(
        f"Total raw size   : {manifest['total_bytes']:,} bytes "
        f"({manifest['total_mb_decimal']:.3f} MB / {manifest['total_mib_binary']:.3f} MiB) -> PASS [1-5 MB]"
    )
    print(f"\n{'File':<18} {'Size (KB)':>10} {'Rows':>10} {'Cols':>6}  SHA-256 (prefix)")
    print("-" * 68)
    for t in manifest["tables"]:
        print(
            f"{t['file']:<18} {t['size_kb']:>10.2f} {t['rows']:>10,} "
            f"{len(t['columns']):>6}  {t['sha256'][:16]}"
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Download and verify F1 Bronze CSVs (1-5 MB).")
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path("data/raw"),
        help="Destination directory for raw CSV files (default: data/raw)",
    )
    parser.add_argument(
        "--url",
        type=str,
        default=None,
        help="Optional custom zip URL (overrides default + fallback mirrors)",
    )
    parser.add_argument(
        "--local-zip",
        type=Path,
        default=None,
        help="Optional path to an already downloaded zip archive (offline mode)",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.local_zip is not None:
        zip_bytes = args.local_zip.read_bytes()
        source_url = f"local://{args.local_zip.resolve()}"
    else:
        urls = [args.url] if args.url else [DEFAULT_URL, FALLBACK_URL]
        zip_bytes, source_url = download_zip(urls)

    manifest = extract_and_verify(zip_bytes, args.out_dir, source_url)
    print_summary(manifest)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
