"""Trip enrichment with pickup and drop-off taxi zone lookup tables.

Key guarantees:
- Validates required lookup columns (``LocationID``, ``Borough``, ``Zone``);
  treats ``service_zone`` as optional.
- Checks ``LocationID`` uniqueness (and reports null keys) before joining,
  raising ``ValueError`` if duplicate keys exist so joins cannot multiply rows.
- Uses two separate lookup aliases (pickup and drop-off) with **left joins**
  so unmatched Location IDs are preserved with NULL labels and explicitly counted.
- Verifies ``pre_join_rows == post_join_rows`` after enrichment.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, functions as F

from src.cleaning import write_parquet_dataset
from src.config import (
    PipelineConfig,
    SourceConfig,
    VALID_SOURCE_MODES,
    format_relative_path,
    load_config,
)
from src.ingestion import load_zone_lookup
from src.spark_session import configure_logging, spark_session

LOGGER = logging.getLogger("cityride.enrichment")

REQUIRED_LOOKUP_COLUMNS: tuple[str, ...] = ("LocationID", "Borough", "Zone")
OPTIONAL_LOOKUP_COLUMNS: tuple[str, ...] = ("service_zone",)


def read_parquet_safe(spark: SparkSession, path: Path) -> DataFrame:
    """Read a Parquet file or directory, handling Windows NativeIO limitations."""
    if not path.exists():
        raise FileNotFoundError(
            f"Parquet input not found at '{format_relative_path(path)}'. "
            "Run Phase 4 (`python -m src.cleaning`) first."
        )
    try:
        return spark.read.parquet(str(path))
    except Exception as exc:
        if "NativeIO" not in str(exc) or not path.is_dir():
            raise
        parquet_files = sorted(str(p) for p in path.rglob("*.parquet") if p.is_file())
        if not parquet_files:
            raise FileNotFoundError(
                f"No .parquet files found inside '{format_relative_path(path)}'."
            ) from exc
        LOGGER.warning(
            "Windows NativeIO directory listing failed for %s; reading %d "
            "explicit .parquet file(s) instead.",
            format_relative_path(path),
            len(parquet_files),
        )
        return spark.read.parquet(*parquet_files)


def validate_zone_lookup(lookup_df: DataFrame) -> dict[str, Any]:
    """Validate required columns, null keys, and uniqueness of ``LocationID``."""
    actual_cols = set(lookup_df.columns)
    missing = [col for col in REQUIRED_LOOKUP_COLUMNS if col not in actual_cols]
    if missing:
        raise ValueError(
            f"Zone lookup is missing required column(s): {', '.join(missing)}. "
            f"Found columns: {lookup_df.columns}"
        )

    has_service_zone = "service_zone" in actual_cols

    counts = lookup_df.agg(
        F.count("*").alias("total_rows"),
        F.sum(F.when(F.col("LocationID").isNull(), 1).otherwise(0)).alias("null_ids"),
        F.countDistinct("LocationID").alias("distinct_non_null_ids"),
    ).first()

    total_rows = int(counts["total_rows"] or 0)
    null_ids = int(counts["null_ids"] or 0)
    distinct_non_null_ids = int(counts["distinct_non_null_ids"] or 0)

    dup_rows = (
        lookup_df.filter(F.col("LocationID").isNotNull())
        .groupBy("LocationID")
        .count()
        .filter(F.col("count") > 1)
        .orderBy(F.desc("count"), F.asc("LocationID"))
        .limit(20)
        .collect()  # Bounded summary (at most 20 duplicate IDs).
    )

    if null_ids > 0:
        raise ValueError(
            f"Zone lookup contains {null_ids} row(s) with NULL LocationID. "
            "Fix or deduplicate the lookup file before joining."
        )
    if dup_rows or distinct_non_null_ids != total_rows:
        dup_preview = {str(r["LocationID"]): int(r["count"]) for r in dup_rows}
        raise ValueError(
            "Zone lookup LocationID is not unique "
            f"(total_rows={total_rows}, distinct_ids={distinct_non_null_ids}). "
            f"Duplicate LocationID sample: {dup_preview}. "
            "Stopping to prevent accidental row multiplication during joins."
        )

    LOGGER.info(
        "Zone lookup validated: rows=%d, distinct_LocationID=%d, "
        "service_zone_present=%s",
        total_rows,
        distinct_non_null_ids,
        has_service_zone,
    )
    return {
        "lookup_rows": total_rows,
        "distinct_location_ids": distinct_non_null_ids,
        "null_location_ids": null_ids,
        "is_unique": True,
        "service_zone_present": has_service_zone,
    }


def _build_lookup_alias(
    lookup_df: DataFrame, prefix: str, has_service_zone: bool
) -> tuple[DataFrame, str]:
    """Select and rename lookup columns for either pickup or drop-off joins."""
    key_col = f"__{prefix}_location_key"
    selected = [
        F.col("LocationID").alias(key_col),
        F.col("Borough").alias(f"{prefix}_borough"),
        F.col("Zone").alias(f"{prefix}_zone"),
    ]
    if has_service_zone:
        selected.append(F.col("service_zone").alias(f"{prefix}_service_zone"))
    return lookup_df.select(*selected), key_col


def _summarize_unmatched(
    enriched_df: DataFrame, id_col: str, match_key_col: str, limit: int = 20
) -> dict[str, Any]:
    """Measure unmatched trip rows and return a bounded sample of missing IDs."""
    unmatched_df = enriched_df.filter(F.col(match_key_col).isNull())
    row_count = int(unmatched_df.count())
    if row_count == 0:
        return {
            "unmatched_rows": 0,
            "distinct_unmatched_ids": 0,
            "top_unmatched_ids": {},
        }

    distinct_ids = int(unmatched_df.select(F.countDistinct(id_col)).first()[0] or 0)
    top_rows = (
        unmatched_df.groupBy(id_col)
        .count()
        .orderBy(F.desc("count"), F.asc(id_col))
        .limit(limit)
        .collect()  # Bounded summary (at most `limit` unmatched IDs).
    )
    return {
        "unmatched_rows": row_count,
        "distinct_unmatched_ids": distinct_ids,
        "top_unmatched_ids": {str(r[id_col]): int(r["count"]) for r in top_rows},
    }


def enrich_trips(
    trips_df: DataFrame, lookup_df: DataFrame, preview_limit: int = 20
) -> tuple[DataFrame, dict[str, Any]]:
    """Enrich cleaned trips with pickup and drop-off zone descriptions."""
    for required_trip_key in ("PULocationID", "DOLocationID"):
        if required_trip_key not in trips_df.columns:
            raise ValueError(
                f"Trip DataFrame is missing required join key '{required_trip_key}'."
            )

    lookup_validation = validate_zone_lookup(lookup_df)
    has_service_zone = bool(lookup_validation["service_zone_present"])

    input_rows = int(trips_df.count())

    pu_lookup, pu_key = _build_lookup_alias(lookup_df, "pickup", has_service_zone)
    do_lookup, do_key = _build_lookup_alias(lookup_df, "dropoff", has_service_zone)

    joined_df = trips_df.join(
        pu_lookup,
        on=F.col("PULocationID") == F.col(pu_key),
        how="left",
    ).join(
        do_lookup,
        on=F.col("DOLocationID") == F.col(do_key),
        how="left",
    )

    pickup_unmatched = _summarize_unmatched(
        joined_df, "PULocationID", pu_key, limit=preview_limit
    )
    dropoff_unmatched = _summarize_unmatched(
        joined_df, "DOLocationID", do_key, limit=preview_limit
    )

    enriched_df = joined_df.drop(pu_key, do_key)
    enriched_rows = int(enriched_df.count())

    row_count_matches = input_rows == enriched_rows
    if not row_count_matches:
        raise RuntimeError(
            "Row count changed after left joins "
            f"(input_rows={input_rows}, enriched_rows={enriched_rows}). "
            "Check lookup key uniqueness and join expressions."
        )

    LOGGER.info(
        "Enrichment row-count check OK: input=%d, enriched=%d, "
        "unmatched_pickup_rows=%d, unmatched_dropoff_rows=%d",
        input_rows,
        enriched_rows,
        pickup_unmatched["unmatched_rows"],
        dropoff_unmatched["unmatched_rows"],
    )

    added_columns = [
        "pickup_borough",
        "pickup_zone",
        *(["pickup_service_zone"] if has_service_zone else []),
        "dropoff_borough",
        "dropoff_zone",
        *(["dropoff_service_zone"] if has_service_zone else []),
    ]

    metrics: dict[str, Any] = {
        "lookup_validation": lookup_validation,
        "row_count_check": {
            "input_rows": input_rows,
            "enriched_rows": enriched_rows,
            "difference": enriched_rows - input_rows,
            "checks_passed": row_count_matches,
        },
        "unmatched_pickup": pickup_unmatched,
        "unmatched_dropoff": dropoff_unmatched,
        "added_columns": added_columns,
    }
    return enriched_df, metrics


def write_enrichment_summary(
    summary: dict[str, Any], output_reports_dir: Path, source_mode: str
) -> Path:
    """Save the enrichment validation summary JSON under ``output/reports/``."""
    output_reports_dir.mkdir(parents=True, exist_ok=True)
    report_path = output_reports_dir / f"enrichment_summary_{source_mode}.json"
    with report_path.open("w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2)
    LOGGER.info("Wrote enrichment summary to %s", format_relative_path(report_path))
    return report_path


def run_enrichment(
    mode: str | None = None,
    config: PipelineConfig | None = None,
    show_output: bool = True,
) -> tuple[dict[str, Any], Path]:
    """Load cleaned trips + zone lookup, enrich via left joins, and write Parquet."""
    configure_logging()
    cfg = config if config is not None else load_config()
    selected_mode = mode if mode is not None else cfg.source_mode
    source: SourceConfig = cfg.get_source_config(selected_mode)

    cleaned_dir = cfg.processed_paths["cleaned_trips"]
    enriched_dir = cfg.processed_paths["enriched_trips"]

    with spark_session(cfg) as spark:
        cleaned_df = read_parquet_safe(spark, cleaned_dir)
        lookup_df = load_zone_lookup(spark, source)
        enriched_df, metrics = enrich_trips(
            cleaned_df, lookup_df, preview_limit=cfg.preview_limit
        )
        writer_used = write_parquet_dataset(enriched_df, enriched_dir)

        summary: dict[str, Any] = {
            "run_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "source_mode": source.mode,
            "cleaned_trips_input": format_relative_path(cleaned_dir, cfg.project_root),
            "zone_lookup_input": format_relative_path(
                source.zone_lookup_path, cfg.project_root
            ),
            "enriched_trips_output": format_relative_path(
                enriched_dir, cfg.project_root
            ),
            "parquet_writer_used": writer_used,
            "overwrite_behavior": (
                "Overwrites data/processed/enriched_trips/ with the enriched "
                "records from the current cleaned_trips dataset."
            ),
            **metrics,
        }
        report_path = write_enrichment_summary(
            summary, cfg.output_reports_dir, source.mode
        )

        if show_output:
            print(f"\n=== Enrichment Summary ({source.mode}) ===")
            print(json.dumps(summary["row_count_check"], indent=2))
            print(
                f"Unmatched pickup rows : {summary['unmatched_pickup']['unmatched_rows']:,} "
                f"(distinct IDs: {summary['unmatched_pickup']['distinct_unmatched_ids']})"
            )
            print(
                f"Unmatched dropoff rows: {summary['unmatched_dropoff']['unmatched_rows']:,} "
                f"(distinct IDs: {summary['unmatched_dropoff']['distinct_unmatched_ids']})"
            )
            preview_cols = [
                col
                for col in (
                    "PULocationID",
                    "pickup_borough",
                    "pickup_zone",
                    "pickup_service_zone",
                    "DOLocationID",
                    "dropoff_borough",
                    "dropoff_zone",
                    "dropoff_service_zone",
                    "trip_distance",
                    "total_amount",
                )
                if col in enriched_df.columns
            ]
            print(f"\n=== Enriched Trips Preview (limit {cfg.preview_limit}) ===")
            enriched_df.select(*preview_cols).show(cfg.preview_limit, truncate=False)

    return summary, report_path


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run CITYRIDE Phase 5 pickup/drop-off taxi zone enrichment."
    )
    parser.add_argument(
        "--mode",
        choices=VALID_SOURCE_MODES,
        default=None,
        help="Override CITYRIDE_SOURCE_MODE to choose which zone lookup CSV to load.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    run_enrichment(mode=args.mode)
