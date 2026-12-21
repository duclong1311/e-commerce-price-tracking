"""AWS S3 Bronze layer helper: upload, backfill, list, and read gzipped raw JSON.

Partition layout in S3:
    s3://<S3_BUCKET>/<S3_PREFIX>/dt=YYYY-MM-DD/city=<city_slug>/brand=<brand_slug>/
        all_dishes_raw.json.gz
        stores.json.gz
        stores_raw_search.json.gz  (optional)
"""

from __future__ import annotations

import argparse
import gzip
import io
import json
import re
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from pipeline.config import PROJECT_ROOT, PipelineConfig, load_config

BRONZE_FILES = (
    "all_dishes_raw.json",
    "stores.json",
    "stores_raw_search.json",
)
KEY_PARTITION_RE = re.compile(
    r"dt=(?P<dt>\d{4}-\d{2}-\d{2})/city=(?P<city>[^/]+)/brand=(?P<brand>[^/]+)/(?P<filename>[^/]+)$"
)


@dataclass(frozen=True)
class BronzeObjectRef:
    bucket: str
    key: str
    snapshot_date: str
    city_slug: str
    brand_slug: str
    filename: str
    size: int

    @property
    def s3_uri(self) -> str:
        return f"s3://{self.bucket}/{self.key}"


def create_s3_client(config: PipelineConfig) -> Any:
    """Create a configured, reusable boto3 S3 client."""
    session = boto3.Session(
        profile_name=config.aws_profile,
        region_name=config.aws_region,
    )
    botocore_config = Config(
        retries={"total_max_attempts": 5, "mode": "adaptive"},
        connect_timeout=10,
        read_timeout=60,
        max_pool_connections=20,
    )
    client_kwargs: dict[str, Any] = {"config": botocore_config}
    if config.s3_endpoint_url:
        client_kwargs["endpoint_url"] = config.s3_endpoint_url
    return session.client("s3", **client_kwargs)


def build_bronze_prefix(
    base_prefix: str,
    snapshot_date: str,
    city_slug: str | None = None,
    brand_slug: str | None = None,
) -> str:
    parts = [base_prefix.strip("/"), f"dt={snapshot_date}"]
    if city_slug:
        parts.append(f"city={city_slug}")
        if brand_slug:
            parts.append(f"brand={brand_slug}")
    return "/".join(p for p in parts if p)


def upload_json_as_gzip(
    s3_client: Any,
    bucket: str,
    key: str,
    local_file: Path,
    metadata: dict[str, str] | None = None,
) -> tuple[int, int]:
    """Compress a local JSON file with gzip and upload using managed upload_fileobj.

    Returns:
        (raw_bytes, compressed_bytes)
    """
    raw_bytes = local_file.read_bytes()
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=6) as gz:
        gz.write(raw_bytes)
    compressed_size = buf.tell()
    buf.seek(0)

    extra_args: dict[str, Any] = {
        "ContentType": "application/json; charset=utf-8",
        "ContentEncoding": "gzip",
    }
    if metadata:
        extra_args["Metadata"] = metadata

    s3_client.upload_fileobj(buf, bucket, key, ExtraArgs=extra_args)
    return len(raw_bytes), compressed_size


def upload_dataset_to_bronze(
    s3_client: Any,
    bucket: str,
    base_prefix: str,
    dataset_dir: Path,
    snapshot_date: str,
    city_slug: str,
    brand_slug: str,
) -> list[dict[str, Any]]:
    """Upload raw dataset JSON files from local dataset_dir to S3 Bronze."""
    if not dataset_dir.is_dir():
        raise FileNotFoundError(f"Dataset directory not found: {dataset_dir}")

    partition_prefix = build_bronze_prefix(base_prefix, snapshot_date, city_slug, brand_slug)
    uploaded: list[dict[str, Any]] = []

    for filename in BRONZE_FILES:
        local_path = dataset_dir / filename
        if not local_path.exists():
            if filename == "all_dishes_raw.json":
                raise FileNotFoundError(f"Required file missing: {local_path}")
            continue
        key = f"{partition_prefix}/{filename}.gz"
        raw_sz, gz_sz = upload_json_as_gzip(
            s3_client=s3_client,
            bucket=bucket,
            key=key,
            local_file=local_path,
            metadata={
                "snapshot-date": snapshot_date,
                "city-slug": city_slug,
                "brand-slug": brand_slug,
                "source": "shopeefood",
            },
        )
        uploaded.append(
            {
                "local_path": str(local_path),
                "s3_uri": f"s3://{bucket}/{key}",
                "raw_bytes": raw_sz,
                "gzip_bytes": gz_sz,
            }
        )
    return uploaded


def list_bronze_objects(
    s3_client: Any,
    bucket: str,
    base_prefix: str,
    snapshot_date: str,
    city_slug: str | None = None,
    brand_slug: str | None = None,
    filename_filter: str = "all_dishes_raw.json.gz",
) -> list[BronzeObjectRef]:
    """List Bronze objects for a given snapshot_date using boto3 paginator."""
    prefix = build_bronze_prefix(base_prefix, snapshot_date, city_slug, brand_slug) + "/"
    paginator = s3_client.get_paginator("list_objects_v2")
    results: list[BronzeObjectRef] = []

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            match = KEY_PARTITION_RE.search(key)
            if not match:
                continue
            fname = match.group("filename")
            if filename_filter and fname != filename_filter:
                continue
            if brand_slug and match.group("brand") != brand_slug:
                continue
            results.append(
                BronzeObjectRef(
                    bucket=bucket,
                    key=key,
                    snapshot_date=match.group("dt"),
                    city_slug=match.group("city"),
                    brand_slug=match.group("brand"),
                    filename=fname,
                    size=int(obj.get("Size", 0)),
                )
            )
    return results


def download_gzip_json(s3_client: Any, bucket: str, key: str) -> Any:
    """Download a gzipped JSON object from S3 via managed download_fileobj and parse it."""
    buf = io.BytesIO()
    s3_client.download_fileobj(bucket, key, buf)
    buf.seek(0)
    raw = gzip.decompress(buf.getvalue())
    return json.loads(raw.decode("utf-8"))


def infer_snapshot_date(dataset_dir: Path, tz_name: str) -> str:
    """Infer YYYY-MM-DD snapshot date from all_dishes_raw.json fetched_at timestamp."""
    raw_file = dataset_dir / "all_dishes_raw.json"
    if raw_file.exists():
        records = json.loads(raw_file.read_text(encoding="utf-8"))
        for rec in records:
            ts = rec.get("fetched_at")
            if ts:
                dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                return dt.astimezone(ZoneInfo(tz_name)).strftime("%Y-%m-%d")
    return datetime.now(ZoneInfo(tz_name)).strftime("%Y-%m-%d")


def _require_bucket(config: PipelineConfig, bucket_override: str | None) -> str:
    bucket = (bucket_override or config.s3_bucket).strip()
    if not bucket or bucket == "your-shopeefood-bronze-bucket":
        raise ValueError(
            "S3 bucket is not configured. Set S3_BUCKET in .env or pass --bucket."
        )
    return bucket


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Manage ShopeeFood Bronze raw JSON archives in AWS S3."
    )
    parser.add_argument("--bucket", default=None, help="Override S3_BUCKET from .env.")
    parser.add_argument("--prefix", default=None, help="Override S3_PREFIX from .env.")

    sub = parser.add_subparsers(dest="command", required=True)

    up = sub.add_parser("upload", help="Upload a single local dataset directory to S3 Bronze.")
    up.add_argument("--dataset-dir", type=Path, required=True)
    up.add_argument("--brand", required=True, help="Brand slug, e.g. phe-la.")
    up.add_argument("--city", default=None, help="City slug, e.g. ha-noi.")
    up.add_argument(
        "--date",
        default=None,
        help="Snapshot date YYYY-MM-DD (inferred from fetched_at if omitted).",
    )

    bf = sub.add_parser(
        "backfill", help="Upload all brand subdirectories under a datasets root to S3 Bronze."
    )
    bf.add_argument(
        "--datasets-root",
        type=Path,
        default=PROJECT_ROOT / "output" / "datasets",
    )
    bf.add_argument("--city", default=None, help="City slug, e.g. ha-noi.")
    bf.add_argument(
        "--date",
        default=None,
        help="Snapshot date YYYY-MM-DD (inferred per dataset if omitted).",
    )

    ls_cmd = sub.add_parser("list", help="List Bronze archives in S3 for a snapshot date.")
    ls_cmd.add_argument("--date", required=True, help="Snapshot date YYYY-MM-DD.")
    ls_cmd.add_argument("--city", default=None)
    ls_cmd.add_argument("--brand", default=None)

    return parser


def main() -> int:
    parser = _build_parser()
    args = parser.parse_args()
    config = load_config()

    try:
        bucket = _require_bucket(config, args.bucket)
        prefix = (args.prefix or config.s3_prefix).strip("/")
        s3_client = create_s3_client(config)

        if args.command == "upload":
            city = (args.city or config.default_city).strip().lower()
            snap_date = args.date or infer_snapshot_date(
                args.dataset_dir, config.snapshot_timezone
            )
            uploaded = upload_dataset_to_bronze(
                s3_client=s3_client,
                bucket=bucket,
                base_prefix=prefix,
                dataset_dir=args.dataset_dir,
                snapshot_date=snap_date,
                city_slug=city,
                brand_slug=args.brand.strip().lower(),
            )
            for item in uploaded:
                ratio = (
                    (1 - item["gzip_bytes"] / item["raw_bytes"]) * 100
                    if item["raw_bytes"]
                    else 0.0
                )
                print(
                    f"Uploaded {item['s3_uri']} "
                    f"({item['raw_bytes']:,} -> {item['gzip_bytes']:,} bytes, -{ratio:.1f}%)"
                )
            return 0

        if args.command == "backfill":
            city = (args.city or config.default_city).strip().lower()
            root = args.datasets_root
            if not root.is_dir():
                raise FileNotFoundError(f"Datasets root not found: {root}")
            dirs = sorted(p for p in root.iterdir() if p.is_dir())
            if not dirs:
                print(f"No dataset subdirectories found under {root}", file=sys.stderr)
                return 1
            for ds_dir in dirs:
                snap_date = args.date or infer_snapshot_date(ds_dir, config.snapshot_timezone)
                uploaded = upload_dataset_to_bronze(
                    s3_client=s3_client,
                    bucket=bucket,
                    base_prefix=prefix,
                    dataset_dir=ds_dir,
                    snapshot_date=snap_date,
                    city_slug=city,
                    brand_slug=ds_dir.name.lower(),
                )
                for item in uploaded:
                    print(
                        f"[{ds_dir.name} dt={snap_date}] Uploaded {item['s3_uri']} "
                        f"({item['gzip_bytes']:,} bytes)"
                    )
            return 0

        if args.command == "list":
            refs = list_bronze_objects(
                s3_client=s3_client,
                bucket=bucket,
                base_prefix=prefix,
                snapshot_date=args.date,
                city_slug=args.city,
                brand_slug=args.brand,
                filename_filter="",
            )
            print(f"Found {len(refs)} objects for dt={args.date}:")
            for ref in refs:
                print(f"  {ref.s3_uri} ({ref.size:,} bytes)")
            return 0

        return 1
    except (ClientError, ValueError, FileNotFoundError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
