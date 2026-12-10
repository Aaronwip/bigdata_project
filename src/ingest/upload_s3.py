#!/usr/bin/env python3
"""Upload verified F1 Bronze CSVs to Onyxia S3 (or local S3 mirror fallback).

Supports two execution modes:
  - s3    (Onyxia cluster): uploads to s3://$LAB_BUCKET_NAME/f1/bronze/ using
            either boto3 or the aws CLI with Onyxia's default profile / STS env vars,
            and verifies strong read-after-write byte sizes against manifest.json.
  - local (Offline / Onyxia-unavailable dev fallback): mirrors the exact S3 bucket
            prefix layout under local_s3/<bucket>/f1/bronze/ so downstream stages
            can be developed and tested locally when Onyxia is unreachable.

Usage:
    python src/ingest/upload_s3.py --mode local
    uv run python src/ingest/upload_s3.py --mode s3
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

from download_and_verify import REQUIRED_TABLES


def load_manifest(raw_dir: Path) -> dict:
    manifest_path = raw_dir / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(
            f"Missing {manifest_path}. Run `python src/ingest/download_and_verify.py` first."
        )
    return json.loads(manifest_path.read_text(encoding="utf-8"))


def upload_local(raw_dir: Path, bucket: str, prefix: str, local_root: Path) -> None:
    dest_dir = local_root / bucket / prefix
    dest_dir.mkdir(parents=True, exist_ok=True)
    manifest = load_manifest(raw_dir)
    expected = {t["file"]: t["size_bytes"] for t in manifest["tables"]}

    files_to_copy = list(REQUIRED_TABLES) + ["manifest.json"]
    total_bytes = 0
    for fname in files_to_copy:
        src = raw_dir / fname
        dst = dest_dir / fname
        shutil.copy2(src, dst)
        copied_size = dst.stat().st_size
        if fname in expected and copied_size != expected[fname]:
            raise RuntimeError(
                f"Size mismatch for {fname}: expected {expected[fname]}, got {copied_size}"
            )
        if fname in expected:
            total_bytes += copied_size

    print(
        f"[OK] Local Bronze mirror synced to {dest_dir} "
        f"({len(REQUIRED_TABLES)} CSVs, {total_bytes:,} bytes / {total_bytes / 1_000_000:.3f} MB)"
    )


def upload_s3_boto3(raw_dir: Path, bucket: str, prefix: str, endpoint_url: str) -> None:
    import boto3

    profile = os.environ.get("AWS_PROFILE")
    session = boto3.Session(profile_name=profile) if profile else boto3.Session()
    s3 = session.client("s3", endpoint_url=endpoint_url)

    manifest = load_manifest(raw_dir)
    expected = {t["file"]: t["size_bytes"] for t in manifest["tables"]}

    files_to_upload = list(REQUIRED_TABLES) + ["manifest.json"]
    for fname in files_to_upload:
        src = raw_dir / fname
        key = f"{prefix.rstrip('/')}/{fname}"
        s3.upload_file(str(src), bucket, key)
        head = s3.head_object(Bucket=bucket, Key=key)
        remote_size = head["ContentLength"]
        if fname in expected and remote_size != expected[fname]:
            raise RuntimeError(
                f"S3 size mismatch for s3://{bucket}/{key}: "
                f"expected {expected[fname]}, got {remote_size}"
            )
        print(f"  PUT s3://{bucket}/{key} ({remote_size:,} bytes) -> VERIFIED")


def upload_s3_cli(raw_dir: Path, bucket: str, prefix: str) -> None:
    endpoint_url = resolve_endpoint()
    files_to_upload = list(REQUIRED_TABLES) + ["manifest.json"]
    for fname in files_to_upload:
        src = raw_dir / fname
        uri = f"s3://{bucket}/{prefix.rstrip('/')}/{fname}"
        subprocess.run(
            ["aws", "s3", "--endpoint-url", endpoint_url, "cp", str(src), uri],
            check=True,
        )
    subprocess.run(
        ["aws", "s3", "--endpoint-url", endpoint_url, "ls", f"s3://{bucket}/{prefix.rstrip('/')}/", "--recursive"],
        check=True,
    )


def resolve_endpoint() -> str:
    if os.environ.get("S3_ENDPOINT_URL"):
        return os.environ["S3_ENDPOINT_URL"]
    if os.environ.get("AWS_S3_ENDPOINT"):
        ep = os.environ["AWS_S3_ENDPOINT"]
        return ep if ep.startswith("http") else f"https://{ep}"
    raise EnvironmentError(
        "Neither S3_ENDPOINT_URL nor AWS_S3_ENDPOINT is set. "
        "Export Onyxia S3 environment variables or use --mode local."
    )


def parse_args() -> argparse.Namespace:
    default_bucket = os.environ.get(
        "LAB_BUCKET_NAME",
        os.environ.get("KUBERNETES_NAMESPACE", "user-l-louis-ece"),
    )
    parser = argparse.ArgumentParser(description="Upload F1 Bronze CSVs to S3 or local mirror.")
    parser.add_argument(
        "--mode",
        choices=("s3", "local"),
        default="s3" if os.environ.get("KUBERNETES_NAMESPACE") else "local",
        help="Target storage backend (auto-detects 's3' on Onyxia, 'local' otherwise)",
    )
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--bucket", type=str, default=default_bucket)
    parser.add_argument("--prefix", type=str, default="f1/bronze")
    parser.add_argument("--local-root", type=Path, default=Path("local_s3"))
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    utc_now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    ns = os.environ.get("KUBERNETES_NAMESPACE", "local-dev")
    print(f"=== Bronze Upload | NS={ns} | Bucket={args.bucket} | Mode={args.mode} | {utc_now} ===")

    if args.mode == "local":
        upload_local(args.raw_dir, args.bucket, args.prefix, args.local_root)
        return 0

    try:
        endpoint_url = resolve_endpoint()
        upload_s3_boto3(args.raw_dir, args.bucket, args.prefix, endpoint_url)
    except ImportError:
        print("[INFO] boto3 unavailable, falling back to aws CLI...", file=sys.stderr)
        upload_s3_cli(args.raw_dir, args.bucket, args.prefix)
    print(f"[OK] Bronze upload complete at s3://{args.bucket}/{args.prefix}/")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
