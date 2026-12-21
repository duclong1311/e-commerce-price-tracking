"""Configuration helpers for the Hybrid AWS S3 + BigQuery pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class PipelineConfig:
    aws_profile: str | None
    aws_region: str
    s3_bucket: str
    s3_prefix: str
    s3_endpoint_url: str | None
    gcp_project_id: str
    bq_dataset: str
    bq_location: str
    google_credentials_path: str | None
    default_city: str
    crawl_delay: float
    snapshot_timezone: str


def load_config(env_file: Path | None = None) -> PipelineConfig:
    """Load pipeline configuration from .env and environment variables."""
    target_env = env_file or (PROJECT_ROOT / ".env")
    if target_env.exists():
        load_dotenv(dotenv_path=target_env, override=False)

    # Remove empty AWS_PROFILE set by blank lines in .env so botocore uses default credentials
    if os.environ.get("AWS_PROFILE", None) == "":
        os.environ.pop("AWS_PROFILE", None)

    creds = os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "").strip() or None
    if creds:
        creds_path = Path(creds)
        if not creds_path.is_absolute():
            creds_path = (PROJECT_ROOT / creds_path).resolve()
        creds = str(creds_path)
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = creds

    return PipelineConfig(
        aws_profile=os.getenv("AWS_PROFILE", "").strip() or None,
        aws_region=os.getenv("AWS_REGION", "ap-southeast-1").strip() or "ap-southeast-1",
        s3_bucket=os.getenv("S3_BUCKET", "").strip(),
        s3_prefix=os.getenv("S3_PREFIX", "bronze/shopeefood").strip().strip("/"),
        s3_endpoint_url=os.getenv("S3_ENDPOINT_URL", "").strip() or None,
        gcp_project_id=os.getenv("GCP_PROJECT_ID", "").strip(),
        bq_dataset=os.getenv("BQ_DATASET", "shopeefood").strip() or "shopeefood",
        bq_location=os.getenv("BQ_LOCATION", "asia-southeast1").strip() or "asia-southeast1",
        google_credentials_path=creds,
        default_city=os.getenv("DEFAULT_CITY", "ha-noi").strip() or "ha-noi",
        crawl_delay=float(os.getenv("CRAWL_DELAY", "1.0").strip() or "1.0"),
        snapshot_timezone=os.getenv("SNAPSHOT_TIMEZONE", "Asia/Ho_Chi_Minh").strip()
        or "Asia/Ho_Chi_Minh",
    )
