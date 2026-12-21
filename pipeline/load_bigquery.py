"""Load cleaned ShopeeFood snapshots from AWS S3 Bronze (or local datasets) into BigQuery.

Uses BigQuery Batch Load Jobs with gzipped NDJSON + partition decorator overwrite
(`table$YYYYMMDD` with WRITE_TRUNCATE):
  - 100% idempotent when re-running a date (no duplicate rows).
  - Compatible with BigQuery Free Tier and BigQuery Sandbox (free batch loads,
    no paid streaming inserts or DML required).
"""

from __future__ import annotations

import argparse
import gzip
import io
import json
import sys
from pathlib import Path
from typing import Any

from botocore.exceptions import ClientError
from google.api_core.exceptions import GoogleAPIError
from google.cloud import bigquery

from pipeline.config import PROJECT_ROOT, PipelineConfig, load_config
from pipeline.s3_bronze import (
    create_s3_client,
    download_gzip_json,
    infer_snapshot_date,
    list_bronze_objects,
)
from pipeline.transform import TransformStats, transform_records

STORES_SCHEMA: list[bigquery.SchemaField] = [
    bigquery.SchemaField("snapshot_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("city_slug", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("brand_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("brand_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("restaurant_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("delivery_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("restaurant_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("address", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("rating_avg", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("rating_total_review", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("rating_display_total", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("store_total_order", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("is_open", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("is_quality_merchant", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("city_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("district_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("lat", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("lng", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("menu_catalog_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("menu_dish_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("fetched_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("source_s3_uri", "STRING", mode="NULLABLE"),
]

DISHES_SCHEMA: list[bigquery.SchemaField] = [
    bigquery.SchemaField("snapshot_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("city_slug", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("brand_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("brand_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("restaurant_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("restaurant_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("catalog_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("catalog_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("dish_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("dish_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("price", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_price", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("effective_price", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("list_price", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("is_on_promo", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("discount_remaining_quantity", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("listing_status", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("is_hidden", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("is_in_sale_time", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("total_order", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("sales_volume_mask", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("total_like", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("rating_good", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("category_name_vi", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("mms_image", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("fetched_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("source_s3_uri", "STRING", mode="NULLABLE"),
]

DAILY_SALES_VIEW_SQL = """
WITH ordered AS (
  SELECT
    snapshot_date,
    city_slug,
    brand_id,
    brand_name,
    restaurant_id,
    restaurant_name,
    catalog_id,
    catalog_name,
    dish_id,
    dish_name,
    price,
    discount_price,
    effective_price,
    is_on_promo,
    listing_status,
    is_hidden,
    total_order,
    total_like,
    rating_good,
    LAG(snapshot_date) OVER (
      PARTITION BY restaurant_id, dish_id
      ORDER BY snapshot_date
    ) AS prev_snapshot_date,
    LAG(total_order) OVER (
      PARTITION BY restaurant_id, dish_id
      ORDER BY snapshot_date
    ) AS prev_total_order,
    LAG(effective_price) OVER (
      PARTITION BY restaurant_id, dish_id
      ORDER BY snapshot_date
    ) AS prev_effective_price
  FROM `{project}.{dataset}.dishes_snapshot`
)
SELECT
  *,
  DATE_DIFF(snapshot_date, prev_snapshot_date, DAY) AS days_since_prev,
  CASE
    WHEN prev_total_order IS NULL THEN NULL
    WHEN total_order >= prev_total_order THEN total_order - prev_total_order
    ELSE 0
  END AS delta_orders,
  CASE
    WHEN prev_total_order IS NULL THEN NULL
    WHEN total_order >= prev_total_order THEN (total_order - prev_total_order) * effective_price
    ELSE 0
  END AS estimated_delta_revenue,
  CASE
    WHEN prev_effective_price IS NULL THEN NULL
    ELSE effective_price - prev_effective_price
  END AS price_delta
FROM ordered
"""


def ensure_bigquery_resources(
    bq_client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    location: str,
) -> None:
    """Create dataset, partitioned/clustered tables, and daily sales view if missing."""
    dataset_ref = f"{project_id}.{dataset_id}"
    dataset = bigquery.Dataset(dataset_ref)
    dataset.location = location
    dataset.description = "ShopeeFood daily store and dish snapshots"
    bq_client.create_dataset(dataset, exists_ok=True)

    stores_table = bigquery.Table(f"{dataset_ref}.stores_snapshot", schema=STORES_SCHEMA)
    stores_table.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY,
        field="snapshot_date",
    )
    stores_table.clustering_fields = ["brand_id", "restaurant_id"]
    bq_client.create_table(stores_table, exists_ok=True)

    dishes_table = bigquery.Table(f"{dataset_ref}.dishes_snapshot", schema=DISHES_SCHEMA)
    dishes_table.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY,
        field="snapshot_date",
    )
    dishes_table.clustering_fields = ["brand_id", "restaurant_id", "dish_id"]
    bq_client.create_table(dishes_table, exists_ok=True)

    view_ref = f"{dataset_ref}.v_dishes_daily_sales"
    view = bigquery.Table(view_ref)
    view.view_query = DAILY_SALES_VIEW_SQL.format(project=project_id, dataset=dataset_id)
    try:
        bq_client.create_table(view)
    except GoogleAPIError:
        bq_client.update_table(view, ["view_query"])


def rows_to_ndjson_bytes(rows: list[dict[str, Any]]) -> bytes:
    """Serialize rows to UTF-8 newline-delimited JSON bytes."""
    lines = [json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in rows]
    return ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8")


def validate_rows_against_schema(
    rows: list[dict[str, Any]],
    schema: list[bigquery.SchemaField],
    table_name: str,
) -> None:
    """Validate keys and REQUIRED fields locally before submitting a BigQuery load job."""
    schema_cols = {field.name for field in schema}
    required_cols = {field.name for field in schema if field.mode == "REQUIRED"}
    for idx, row in enumerate(rows):
        row_keys = set(row.keys())
        extra = row_keys - schema_cols
        missing = schema_cols - row_keys
        if extra or missing:
            raise ValueError(
                f"{table_name}[{idx}] schema mismatch: extra={sorted(extra)}, missing={sorted(missing)}"
            )
        for req in required_cols:
            if row.get(req) is None:
                raise ValueError(f"{table_name}[{idx}] has NULL in REQUIRED column '{req}'")


TABLE_CLUSTERING: dict[str, list[str]] = {
    "stores_snapshot": ["brand_id", "restaurant_id"],
    "dishes_snapshot": ["brand_id", "restaurant_id", "dish_id"],
}


def load_partition_ndjson(
    bq_client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    table_name: str,
    snapshot_date: str,
    rows: list[dict[str, Any]],
    schema: list[bigquery.SchemaField],
    write_disposition: str = bigquery.WriteDisposition.WRITE_TRUNCATE,
    clustering_fields: list[str] | None = None,
) -> int:
    """Load rows into `project.dataset.table$YYYYMMDD` via a single batch load job."""
    validate_rows_against_schema(rows, schema, table_name)
    if not rows:
        return 0

    partition_suffix = snapshot_date.replace("-", "")
    destination = f"{project_id}.{dataset_id}.{table_name}${partition_suffix}"

    ndjson_bytes = rows_to_ndjson_bytes(rows)
    gz_buf = io.BytesIO()
    with gzip.GzipFile(fileobj=gz_buf, mode="wb", compresslevel=6) as gz:
        gz.write(ndjson_bytes)
    gz_buf.seek(0)

    resolved_clustering = (
        clustering_fields if clustering_fields is not None else TABLE_CLUSTERING.get(table_name)
    )
    job_config = bigquery.LoadJobConfig(
        schema=schema,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition=write_disposition,
        time_partitioning=bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="snapshot_date",
        ),
        clustering_fields=resolved_clustering,
    )
    load_job = bq_client.load_table_from_file(
        gz_buf,
        destination,
        job_config=job_config,
    )
    load_job.result()
    return int(load_job.output_rows or len(rows))


def collect_and_transform_from_s3(
    config: PipelineConfig,
    snapshot_date: str,
    city_slug: str | None = None,
    brand_slug: str | None = None,
    bucket_override: str | None = None,
    prefix_override: str | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], TransformStats, list[str]]:
    """Read Bronze archives from S3 for snapshot_date and transform into Silver rows."""
    bucket = (bucket_override or config.s3_bucket).strip()
    if not bucket or bucket == "your-shopeefood-bronze-bucket":
        raise ValueError("S3_BUCKET is not configured. Set it in .env or pass --bucket.")
    prefix = (prefix_override or config.s3_prefix).strip("/")

    s3_client = create_s3_client(config)
    refs = list_bronze_objects(
        s3_client=s3_client,
        bucket=bucket,
        base_prefix=prefix,
        snapshot_date=snapshot_date,
        city_slug=city_slug,
        brand_slug=brand_slug,
        filename_filter="all_dishes_raw.json.gz",
    )
    if not refs:
        raise FileNotFoundError(
            f"No Bronze archives found at s3://{bucket}/{prefix}/dt={snapshot_date}/"
        )

    stats = TransformStats()
    all_stores: list[dict[str, Any]] = []
    all_dishes: list[dict[str, Any]] = []
    sources: list[str] = []

    for ref in refs:
        records = download_gzip_json(s3_client, ref.bucket, ref.key)
        s_rows, d_rows, _ = transform_records(
            records=records,
            snapshot_date=ref.snapshot_date,
            city_slug=ref.city_slug,
            source_s3_uri=ref.s3_uri,
            stats=stats,
        )
        all_stores.extend(s_rows)
        all_dishes.extend(d_rows)
        sources.append(ref.s3_uri)

    # Deduplicate across overlapping brands/searches on the same snapshot_date
    dedup_stores = _deduplicate_by_key(all_stores, ("snapshot_date", "restaurant_id"))
    dedup_dishes = _deduplicate_by_key(all_dishes, ("snapshot_date", "restaurant_id", "dish_id"))
    return dedup_stores, dedup_dishes, stats, sources


def collect_and_transform_local(
    datasets_root: Path,
    snapshot_date: str | None,
    city_slug: str,
    tz_name: str,
    brand_slug: str | None = None,
) -> tuple[str, list[dict[str, Any]], list[dict[str, Any]], TransformStats, list[str]]:
    """Read local output/datasets/* directories and transform into Silver rows (for dry-run/offline check)."""
    if not datasets_root.is_dir():
        raise FileNotFoundError(f"Datasets root not found: {datasets_root}")

    dirs = sorted(p for p in datasets_root.iterdir() if p.is_dir())
    if brand_slug:
        dirs = [p for p in dirs if p.name.lower() == brand_slug.lower()]
    if not dirs:
        raise FileNotFoundError(f"No matching dataset directories under {datasets_root}")

    resolved_date = snapshot_date or infer_snapshot_date(dirs[0], tz_name)
    stats = TransformStats()
    all_stores: list[dict[str, Any]] = []
    all_dishes: list[dict[str, Any]] = []
    sources: list[str] = []

    for ds_dir in dirs:
        raw_path = ds_dir / "all_dishes_raw.json"
        if not raw_path.exists():
            continue
        records = json.loads(raw_path.read_text(encoding="utf-8"))
        source_label = f"local://{raw_path}"
        s_rows, d_rows, _ = transform_records(
            records=records,
            snapshot_date=resolved_date,
            city_slug=city_slug,
            source_s3_uri=source_label,
            stats=stats,
        )
        all_stores.extend(s_rows)
        all_dishes.extend(d_rows)
        sources.append(source_label)

    dedup_stores = _deduplicate_by_key(all_stores, ("snapshot_date", "restaurant_id"))
    dedup_dishes = _deduplicate_by_key(all_dishes, ("snapshot_date", "restaurant_id", "dish_id"))
    return resolved_date, dedup_stores, dedup_dishes, stats, sources


def _deduplicate_by_key(
    rows: list[dict[str, Any]],
    key_fields: tuple[str, ...],
) -> list[dict[str, Any]]:
    """Keep the row with the latest fetched_at for each composite primary key."""
    latest: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        key = tuple(row.get(k) for k in key_fields)
        prev = latest.get(key)
        if prev is None or str(row.get("fetched_at", "")) >= str(prev.get("fetched_at", "")):
            latest[key] = row
    return list(latest.values())


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Transform Bronze snapshots and load into BigQuery partitioned tables."
    )
    parser.add_argument(
        "--date",
        default=None,
        help="Snapshot date YYYY-MM-DD (required when reading from S3; optional with --local-datasets-root).",
    )
    parser.add_argument("--city", default=None, help="Optional city slug filter (e.g. ha-noi).")
    parser.add_argument("--brand", default=None, help="Optional brand slug filter (e.g. phe-la).")
    parser.add_argument("--bucket", default=None, help="Override S3_BUCKET from .env.")
    parser.add_argument("--prefix", default=None, help="Override S3_PREFIX from .env.")
    parser.add_argument("--project", default=None, help="Override GCP_PROJECT_ID from .env.")
    parser.add_argument("--dataset", default=None, help="Override BQ_DATASET from .env.")
    parser.add_argument(
        "--local-datasets-root",
        type=Path,
        default=None,
        help="Read from local datasets folder instead of S3 (useful for dry-run validation).",
    )
    parser.add_argument(
        "--append",
        action="store_true",
        help="Use WRITE_APPEND instead of atomic partition WRITE_TRUNCATE (only use when loading a single brand into an existing date partition).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run Transform and BigQuery schema validation without writing to BigQuery.",
    )
    parser.add_argument(
        "--dump-ndjson-dir",
        type=Path,
        default=None,
        help="Optional directory to write transformed stores/dishes NDJSON files for inspection.",
    )
    return parser


def main() -> int:
    parser = _build_parser()
    args = parser.parse_args()
    config = load_config()

    try:
        if args.local_datasets_root is not None:
            city = (args.city or config.default_city).strip().lower()
            snap_date, store_rows, dish_rows, stats, sources = collect_and_transform_local(
                datasets_root=args.local_datasets_root,
                snapshot_date=args.date,
                city_slug=city,
                tz_name=config.snapshot_timezone,
                brand_slug=args.brand,
            )
        else:
            if not args.date:
                raise ValueError("--date YYYY-MM-DD is required when loading from S3 Bronze.")
            snap_date = args.date
            store_rows, dish_rows, stats, sources = collect_and_transform_from_s3(
                config=config,
                snapshot_date=snap_date,
                city_slug=args.city,
                brand_slug=args.brand,
                bucket_override=args.bucket,
                prefix_override=args.prefix,
            )

        validate_rows_against_schema(store_rows, STORES_SCHEMA, "stores_snapshot")
        validate_rows_against_schema(dish_rows, DISHES_SCHEMA, "dishes_snapshot")

        print(f"Snapshot date             : {snap_date}")
        print(f"Sources processed         : {len(sources)}")
        print(f"Stores clean rows         : {len(store_rows)} (empty menu: {stats.empty_menu_stores})")
        print(f"Dishes clean rows         : {len(dish_rows)} (from {stats.raw_dish_entries} raw entries)")
        print(f"Promo duplicates removed  : {stats.promo_duplicates_removed}")
        print(f"Unicode NFC fixes applied : {stats.nfc_strings_fixed}")
        print(f"Whitespace fixes applied  : {stats.whitespace_strings_fixed}")
        print(f"Bad records skipped       : {stats.bad_records_skipped}")

        if args.dump_ndjson_dir is not None:
            args.dump_ndjson_dir.mkdir(parents=True, exist_ok=True)
            (args.dump_ndjson_dir / f"stores_{snap_date}.ndjson").write_bytes(
                rows_to_ndjson_bytes(store_rows)
            )
            (args.dump_ndjson_dir / f"dishes_{snap_date}.ndjson").write_bytes(
                rows_to_ndjson_bytes(dish_rows)
            )
            print(f"Wrote NDJSON preview to   : {args.dump_ndjson_dir}")

        if args.dry_run:
            print("Dry run succeeded: schema validation passed, BigQuery not modified.")
            return 0

        project_id = (args.project or config.gcp_project_id).strip()
        if not project_id or project_id == "your-gcp-project-id":
            raise ValueError(
                "GCP_PROJECT_ID is not configured. Set it in .env or pass --project."
            )
        dataset_id = (args.dataset or config.bq_dataset).strip()

        if args.brand and not args.append:
            raise ValueError(
                "Refusing to overwrite the full daily partition when --brand is set. "
                "Omit --brand to atomically replace the full day's partition from S3 Bronze, "
                "or explicitly pass --append."
            )

        disposition = (
            bigquery.WriteDisposition.WRITE_APPEND
            if args.append
            else bigquery.WriteDisposition.WRITE_TRUNCATE
        )

        bq_client = bigquery.Client(project=project_id, location=config.bq_location)
        ensure_bigquery_resources(bq_client, project_id, dataset_id, config.bq_location)

        loaded_stores = load_partition_ndjson(
            bq_client=bq_client,
            project_id=project_id,
            dataset_id=dataset_id,
            table_name="stores_snapshot",
            snapshot_date=snap_date,
            rows=store_rows,
            schema=STORES_SCHEMA,
            write_disposition=disposition,
        )
        loaded_dishes = load_partition_ndjson(
            bq_client=bq_client,
            project_id=project_id,
            dataset_id=dataset_id,
            table_name="dishes_snapshot",
            snapshot_date=snap_date,
            rows=dish_rows,
            schema=DISHES_SCHEMA,
            write_disposition=disposition,
        )

        print(
            f"Loaded into BigQuery {project_id}.{dataset_id} "
            f"(partition {snap_date}, mode={disposition}): "
            f"stores={loaded_stores}, dishes={loaded_dishes}"
        )
        return 0
    except (ClientError, GoogleAPIError, ValueError, FileNotFoundError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
