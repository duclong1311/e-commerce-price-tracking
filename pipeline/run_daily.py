"""Daily Hybrid Pipeline Orchestrator: Playwright -> AWS S3 Bronze -> BigQuery Silver/Gold."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from botocore.exceptions import ClientError
from google.api_core.exceptions import GoogleAPIError
from google.cloud import bigquery

from crawl_dishes import slugify
from pipeline.config import PROJECT_ROOT, load_config
from pipeline.load_bigquery import (
    DISHES_SCHEMA,
    STORES_SCHEMA,
    collect_and_transform_from_s3,
    ensure_bigquery_resources,
    load_partition_ndjson,
)
from pipeline.s3_bronze import create_s3_client, upload_dataset_to_bronze


def load_targets(targets_file: Path) -> list[dict[str, Any]]:
    if not targets_file.exists():
        raise FileNotFoundError(f"Targets file not found: {targets_file}")
    parsed = json.loads(targets_file.read_text(encoding="utf-8"))
    if not isinstance(parsed, list) or not parsed:
        raise ValueError(f"Expected a non-empty JSON array in {targets_file}")
    return parsed


def run_crawler_for_target(
    target: dict[str, Any],
    default_city: str,
    delay: float,
    output_dir: Path,
    headed: bool = False,
) -> None:
    """Invoke crawl_dishes.py in a subprocess for a single brand target."""
    cmd = [sys.executable, str(PROJECT_ROOT / "crawl_dishes.py")]

    if target.get("search_url"):
        cmd.extend(["--search-url", str(target["search_url"])])
    if target.get("keyword"):
        cmd.extend(["--keyword", str(target["keyword"])])

    city = str(target.get("city") or default_city).strip().lower()
    cmd.extend(["--city", city])

    if target.get("filter_mode"):
        cmd.extend(["--filter-mode", str(target["filter_mode"])])
    if target.get("brand_id") is not None:
        cmd.extend(["--brand-id", str(target["brand_id"])])
    if target.get("limit") is not None:
        cmd.extend(["--limit", str(target["limit"])])

    cmd.extend(["--delay", str(target.get("delay", delay))])
    cmd.extend(["--output-dir", str(output_dir)])
    if headed:
        cmd.append("--headed")

    subprocess.run(cmd, cwd=str(PROJECT_ROOT), check=True)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run daily Playwright crawl -> AWS S3 Bronze -> BigQuery load."
    )
    parser.add_argument(
        "--targets-file",
        type=Path,
        default=PROJECT_ROOT / "targets.json",
        help="Path to targets.json listing brands/cities to crawl.",
    )
    parser.add_argument(
        "--date",
        default=None,
        help="Snapshot date YYYY-MM-DD (defaults to today in SNAPSHOT_TIMEZONE).",
    )
    parser.add_argument("--skip-crawl", action="store_true", help="Skip Playwright crawl stage.")
    parser.add_argument("--skip-s3", action="store_true", help="Skip S3 Bronze upload stage.")
    parser.add_argument("--skip-bq", action="store_true", help="Skip BigQuery load stage.")
    parser.add_argument(
        "--headed",
        action="store_true",
        help="Pass --headed to crawl_dishes.py for browser debugging.",
    )
    return parser


def main() -> int:
    parser = _build_parser()
    args = parser.parse_args()
    config = load_config()

    snap_date = args.date or datetime.now(ZoneInfo(config.snapshot_timezone)).strftime("%Y-%m-%d")
    run_root = PROJECT_ROOT / "output" / "runs" / snap_date

    try:
        targets = load_targets(args.targets_file)
        succeeded_runs: list[tuple[str, str, Path]] = []
        crawl_failures: list[str] = []

        # Stage 1: Playwright Crawl
        if not args.skip_crawl:
            print(f"=== STAGE 1: CRAWL ({len(targets)} targets, dt={snap_date}) ===", flush=True)
            for idx, target in enumerate(targets, start=1):
                keyword = str(target.get("keyword") or "").strip()
                city = str(target.get("city") or config.default_city).strip().lower()
                brand_slug = str(target.get("slug") or slugify(keyword or f"target-{idx}"))
                target_out = run_root / city / brand_slug
                print(
                    f"\n[crawl {idx}/{len(targets)}] keyword='{keyword}' city='{city}' -> {target_out}",
                    flush=True,
                )
                try:
                    run_crawler_for_target(
                        target=target,
                        default_city=config.default_city,
                        delay=config.crawl_delay,
                        output_dir=target_out,
                        headed=args.headed,
                    )
                    succeeded_runs.append((city, brand_slug, target_out))
                except subprocess.CalledProcessError as exc:
                    print(
                        f"[crawl] FAILED for '{keyword}' ({city}): exit code {exc.returncode}",
                        file=sys.stderr,
                        flush=True,
                    )
                    crawl_failures.append(f"{city}/{brand_slug}")
        else:
            # Discover existing run folders if skipping crawl
            if run_root.is_dir():
                for city_dir in sorted(p for p in run_root.iterdir() if p.is_dir()):
                    for brand_dir in sorted(p for p in city_dir.iterdir() if p.is_dir()):
                        if (brand_dir / "all_dishes_raw.json").exists():
                            succeeded_runs.append((city_dir.name, brand_dir.name, brand_dir))

        # Stage 2: Upload Bronze archives to AWS S3
        if not args.skip_s3:
            if not config.s3_bucket or config.s3_bucket == "your-shopeefood-bronze-bucket":
                raise ValueError("S3_BUCKET is not configured in .env.")
            print(f"\n=== STAGE 2: UPLOAD TO S3 BRONZE (dt={snap_date}) ===", flush=True)
            if not succeeded_runs:
                raise RuntimeError(f"No local crawl outputs available to upload under {run_root}")

            s3_client = create_s3_client(config)
            for city, brand_slug, target_out in succeeded_runs:
                uploaded = upload_dataset_to_bronze(
                    s3_client=s3_client,
                    bucket=config.s3_bucket,
                    base_prefix=config.s3_prefix,
                    dataset_dir=target_out,
                    snapshot_date=snap_date,
                    city_slug=city,
                    brand_slug=brand_slug,
                )
                for item in uploaded:
                    print(
                        f"[s3] Uploaded {item['s3_uri']} ({item['gzip_bytes']:,} bytes)",
                        flush=True,
                    )

        # Stage 3: Transform from S3 Bronze and Load BigQuery daily partition
        if not args.skip_bq:
            if not config.gcp_project_id or config.gcp_project_id == "your-gcp-project-id":
                raise ValueError("GCP_PROJECT_ID is not configured in .env.")
            print(f"\n=== STAGE 3: TRANSFORM & LOAD BIGQUERY (dt={snap_date}) ===", flush=True)
            store_rows, dish_rows, stats, sources = collect_and_transform_from_s3(
                config=config,
                snapshot_date=snap_date,
            )
            bq_client = bigquery.Client(
                project=config.gcp_project_id,
                location=config.bq_location,
            )
            ensure_bigquery_resources(
                bq_client=bq_client,
                project_id=config.gcp_project_id,
                dataset_id=config.bq_dataset,
                location=config.bq_location,
            )
            loaded_stores = load_partition_ndjson(
                bq_client=bq_client,
                project_id=config.gcp_project_id,
                dataset_id=config.bq_dataset,
                table_name="stores_snapshot",
                snapshot_date=snap_date,
                rows=store_rows,
                schema=STORES_SCHEMA,
            )
            loaded_dishes = load_partition_ndjson(
                bq_client=bq_client,
                project_id=config.gcp_project_id,
                dataset_id=config.bq_dataset,
                table_name="dishes_snapshot",
                snapshot_date=snap_date,
                rows=dish_rows,
                schema=DISHES_SCHEMA,
            )
            print(
                f"[bq] Loaded partition {snap_date} from {len(sources)} S3 files: "
                f"stores={loaded_stores}, dishes={loaded_dishes} "
                f"(dedup_removed={stats.promo_duplicates_removed}, "
                f"nfc_fixed={stats.nfc_strings_fixed}, "
                f"ws_fixed={stats.whitespace_strings_fixed})",
                flush=True,
            )

        if crawl_failures:
            print(
                f"\nPipeline finished with crawl failures: {', '.join(crawl_failures)}",
                file=sys.stderr,
                flush=True,
            )
            return 1

        print(f"\nPipeline completed successfully for dt={snap_date}.", flush=True)
        return 0
    except (ClientError, GoogleAPIError, ValueError, FileNotFoundError, RuntimeError) as exc:
        print(f"Pipeline error: {exc}", file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
