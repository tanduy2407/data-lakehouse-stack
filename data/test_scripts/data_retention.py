#!/usr/bin/env python3
"""AWS Lambda that deletes S3 year/month partitions outside a rolling retention range."""
import json
import logging
import os
from datetime import datetime, timezone

import boto3

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
logger.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

YEAR_PREFIX = "year="
MONTH_PREFIX = "month="
DELETE_BATCH_SIZE = 1000
CALENDAR_START_MONTH = {"calendar": 1, "fiscal": 4}
s3_client = boto3.client("s3")


class RetentionPolicyError(ValueError):
    """Raised when the retention policy input is invalid."""


def _retention_range(
    retention_years: int,
    calendar_type: str,
) -> tuple[tuple[int, int], tuple[int, int]]:
    """Return the inclusive month bounds for a calendar or fiscal retention period."""
    if not isinstance(retention_years, int) or isinstance(retention_years, bool):
        raise RetentionPolicyError("retention_years must be an integer")
    if retention_years < 1:
        raise RetentionPolicyError("retention_years must be at least 1")

    reference = datetime.now(timezone.utc)
    start_month = CALENDAR_START_MONTH.get(calendar_type)
    if start_month is None:
        raise RetentionPolicyError("calendar_type must be 'calendar' or 'fiscal'")

    # Example: October 2026 with calendar starts in January, so current period is 2026.
    # Example: February 2027 with fiscal starts in April, so current period is 2026.
    current_period_year = (
        reference.year if reference.month >= start_month else reference.year - 1
    )
    cutoff_year = current_period_year - retention_years
    # Example: five calendar years in October 2026 keeps 2021 onward and deletes 2020 and earlier.
    # Example: five fiscal years in October 2026 keeps April 2021 onward and deletes earlier months.
    return (cutoff_year, start_month), (reference.year, reference.month)


def _format_month(year_month: tuple[int, int]) -> str:
    """Render a (year, month) pair as year=YYYY/month=MM."""
    year, month = year_month
    return f"{YEAR_PREFIX}{year}/{MONTH_PREFIX}{month:02d}"


def _list_child_prefixes(bucket: str, prefix: str) -> list[str]:
    """List the immediate child prefixes of an S3 prefix."""
    children = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/"):
        children.extend(entry["Prefix"] for entry in page.get("CommonPrefixes", []))
    return children


def _partition_value(child_prefix: str, key_prefix: str) -> str | None:
    """Return the value of a key=value prefix, or None when it does not match."""
    name = child_prefix.rstrip("/").rsplit("/", 1)[-1]
    if not name.startswith(key_prefix):
        return None
    value = name.removeprefix(key_prefix)
    return value if value.isdigit() else None


def _list_month_partitions(bucket: str, table_prefix: str) -> tuple[list[dict], list[str]]:
    """List year=YYYY/month=MM partitions under an S3 table prefix."""
    partitions = []
    skipped = []

    for year_prefix in _list_child_prefixes(bucket, table_prefix):
        year_value = _partition_value(year_prefix, YEAR_PREFIX)
        if year_value is None:
            skipped.append(f"s3://{bucket}/{year_prefix}")
            continue

        for month_prefix in _list_child_prefixes(bucket, year_prefix):
            month_value = _partition_value(month_prefix, MONTH_PREFIX)
            location = f"s3://{bucket}/{month_prefix}"
            if month_value is None or not 1 <= int(month_value) <= 12:
                skipped.append(location)
                continue

            partitions.append(
                {
                    "partition": f"{YEAR_PREFIX}{year_value}/{MONTH_PREFIX}{month_value}",
                    "location": location.rstrip("/"),
                    "year_month": (int(year_value), int(month_value)),
                    "key_prefix": month_prefix,
                }
            )

    partitions.sort(key=lambda item: item["year_month"])
    return partitions, skipped

def _delete_batch(bucket: str, batch: list[dict]) -> int:
    """Delete one batch of object keys and return how many were removed."""
    response = s3_client.delete_objects(Bucket=bucket, Delete={"Objects": batch})
    errors = response.get("Errors", [])
    for error in errors:
        logger.error(
            "Failed to delete s3://%s/%s: %s", bucket, error["Key"], error.get("Message")
        )
    if errors:
        raise RuntimeError(
            f"Failed to delete {len(errors)} object(s) from s3://{bucket}"
        )
    return len(response.get("Deleted", []))


def _delete_prefix(bucket: str, key_prefix: str) -> int:
    """Delete every object under an S3 prefix and return how many were removed."""
    deleted = 0
    batch = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=key_prefix):
        for entry in page.get("Contents", []):
            batch.append({"Key": entry["Key"]})
            if len(batch) == DELETE_BATCH_SIZE:
                deleted += _delete_batch(bucket, batch)
                batch = []
    if batch:
        deleted += _delete_batch(bucket, batch)
    return deleted


def _parse_s3_uri(s3_uri: str) -> tuple[str, str]:
    """Parse an S3 URI and return its bucket and key prefix ending in a slash."""
    if not isinstance(s3_uri, str) or not s3_uri.startswith("s3://"):
        raise ValueError("S3 URI must start with s3://")

    bucket, separator, key = s3_uri.removeprefix("s3://").partition("/")
    if not bucket or not separator or not key:
        raise ValueError("S3 URI must include both a bucket and a key prefix")
    return bucket, key.rstrip("/") + "/"


def _load_retention_config() -> list[dict]:
    """Load the table configuration list from the configured S3 object."""
    config_uri = os.environ.get("RETENTION_CONFIG_S3_URI")
    if not config_uri or not config_uri.startswith("s3://"):
        raise ValueError("RETENTION_CONFIG_S3_URI must be an s3:// URI")

    bucket, separator, key = config_uri.removeprefix("s3://").partition("/")
    if not bucket or not separator or not key:
        raise ValueError("RETENTION_CONFIG_S3_URI must include a bucket and object key")

    response = s3_client.get_object(Bucket=bucket, Key=key)
    body = response["Body"]
    try:
        config = json.loads(body.read())
    finally:
        body.close()

    if not isinstance(config, list):
        raise ValueError("Retention config in S3 must be a list of table configs")
    return config


def apply_retention(
    s3_uri: str, retention_years: int, calendar_type: str = "calendar"
) -> dict:
    """Delete partitions before the configured calendar or fiscal cutoff."""
    bucket, table_prefix = _parse_s3_uri(s3_uri)
    range_start, range_end = _retention_range(retention_years, calendar_type)
    partitions, skipped = _list_month_partitions(bucket, table_prefix)
    retained = []
    expired = []
    for partition in partitions:
        entry = {"partition": partition["partition"], "location": partition["location"]}
        if partition["year_month"] >= range_start:
            retained.append(entry)
            continue

        entry["deleted_objects"] = _delete_prefix(bucket, partition["key_prefix"])
        logger.info(
            "Deleted %s (%d object(s))", partition["location"], entry["deleted_objects"]
        )
        expired.append(entry)

    if skipped:
        logger.warning(
            "Skipped %d prefix(es) under %s that are not year/month partitions",
            len(skipped),
            s3_uri,
        )

    return {
        "s3_uri": s3_uri,
        "retention_years": retention_years,
        "calendar_type": calendar_type,
        "retention_range": {
            "start": _format_month(range_start),
            "end": _format_month(range_end),
        },
        "partition_count": len(partitions),
        "retained_partitions": retained,
        "deleted_count": len(expired),
        "deleted_partitions": expired,
        "skipped_prefixes": skipped,
    }


def lambda_handler(event, context):
    """Apply retention using table configs stored in S3; the trigger event is ignored."""
    tables = _load_retention_config()
    results = []
    for table in tables:
        if not isinstance(table, dict):
            raise ValueError("Each table entry must be an object")

        required_fields = ("s3_uri", "retention_years", "calendar_type")
        missing_fields = [field for field in required_fields if field not in table]
        if missing_fields:
            raise ValueError(
                f"Each table entry must include: {', '.join(missing_fields)}"
            )

        s3_uri = table["s3_uri"]
        retention_years = table["retention_years"]
        calendar_type = table["calendar_type"]
        try:
            results.append(apply_retention(s3_uri, retention_years, calendar_type))
        except Exception as error:  # noqa: BLE001 - report and continue with remaining tables
            logger.error("Failed to apply retention to %s: %s", s3_uri, error)
            results.append({"s3_uri": s3_uri, "error": str(error)})

    total = sum(result.get("deleted_count", 0) for result in results)
    logger.info(
        "Deleted %d partition(s) across %d prefix(es)",
        total,
        len(results),
    )
    return {
        "reference_date": datetime.now(timezone.utc).date().isoformat(),
        "total_deleted": total,
        "results": results,
    }
