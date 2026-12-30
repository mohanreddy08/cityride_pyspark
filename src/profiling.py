"""Data profiling, schema inspection, and RDD fundamentals demonstration.

Key design guarantees:
- Never calls ``.collect()`` or ``.toPandas()`` on full trip datasets.
- Uses single-pass Spark SQL aggregations for null/blank counts, distinct
  counts, and numeric min/max summaries.
- Adapts automatically to whatever columns exist in the source schema so both
  synthetic CSVs and official NYC TLC Parquet files work cleanly.
- Includes a small RDD exercise on a tiny in-memory sample list only.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import DoubleType, FloatType, NumericType, StringType

from src.config import (
    PipelineConfig,
    SourceConfig,
    VALID_SOURCE_MODES,
    format_relative_path,
    load_config,
)
from src.ingestion import inspect_optional_columns, load_inputs
from src.spark_session import configure_logging, spark_session

LOGGER = logging.getLogger("cityride.profiling")

IMPORTANT_TRIP_FIELDS: tuple[str, ...] = (
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "tolls_amount",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
    "airport_fee",
    "cbd_congestion_fee",
)

KEY_CATEGORICAL_FIELDS: tuple[str, ...] = (
    "VendorID",
    "RatecodeID",
    "store_and_fwd_flag",
    "payment_type",
    "PULocationID",
    "DOLocationID",
    "Borough",
    "service_zone",
)

KEY_NUMERIC_FIELDS: tuple[str, ...] = (
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
    "airport_fee",
    "cbd_congestion_fee",
    "LocationID",
)


def _to_json_safe(value: Any) -> Any:
    """Convert Spark/Python scalar values to JSON-serializable primitives."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    return str(value)


def _schema_fields_metadata(df: DataFrame) -> list[dict[str, Any]]:
    """Extract column name, Spark type, and nullability metadata."""
    return [
        {
            "name": field.name,
            "data_type": field.dataType.simpleString(),
            "nullable": field.nullable,
        }
        for field in df.schema.fields
    ]


def _compute_null_or_blank_counts(
    df: DataFrame, candidate_columns: tuple[str, ...]
) -> dict[str, int]:
    """Count nulls (plus blank strings and float NaNs) in one Spark pass."""
    field_map = {field.name: field for field in df.schema.fields}
    present_cols = [c for c in candidate_columns if c in field_map]
    if not present_cols:
        return {}

    agg_exprs = []
    for col_name in present_cols:
        dtype = field_map[col_name].dataType
        col_ref = F.col(f"`{col_name}`")
        if isinstance(dtype, StringType):
            cond = col_ref.isNull() | (F.trim(col_ref) == "")
        elif isinstance(dtype, (FloatType, DoubleType)):
            cond = col_ref.isNull() | F.isnan(col_ref)
        else:
            cond = col_ref.isNull()
        agg_exprs.append(F.sum(F.when(cond, 1).otherwise(0)).alias(col_name))

    row = df.agg(*agg_exprs).first()
    return {c: int(row[c] or 0) for c in present_cols} if row is not None else {}


def _compute_distinct_counts(
    df: DataFrame, candidate_columns: tuple[str, ...]
) -> dict[str, int]:
    """Compute distinct non-null counts for present categorical columns."""
    actual = set(df.columns)
    present_cols = [c for c in candidate_columns if c in actual]
    if not present_cols:
        return {}

    agg_exprs = [F.countDistinct(F.col(f"`{c}`")).alias(c) for c in present_cols]
    row = df.agg(*agg_exprs).first()
    return {c: int(row[c] or 0) for c in present_cols} if row is not None else {}


def _compute_numeric_min_max(
    df: DataFrame, candidate_columns: tuple[str, ...]
) -> dict[str, dict[str, Any]]:
    """Compute min/max summaries for present numeric columns in one pass."""
    field_map = {field.name: field for field in df.schema.fields}
    present_cols = [
        c
        for c in candidate_columns
        if c in field_map and isinstance(field_map[c].dataType, NumericType)
    ]
    if not present_cols:
        return {}

    agg_exprs = []
    for col_name in present_cols:
        col_ref = F.col(f"`{col_name}`")
        agg_exprs.append(F.min(col_ref).alias(f"{col_name}__min"))
        agg_exprs.append(F.max(col_ref).alias(f"{col_name}__max"))

    row = df.agg(*agg_exprs).first()
    if row is None:
        return {}
    return {
        col_name: {
            "min": _to_json_safe(row[f"{col_name}__min"]),
            "max": _to_json_safe(row[f"{col_name}__max"]),
        }
        for col_name in present_cols
    }


def profile_dataframe(
    df: DataFrame,
    dataset_name: str,
    preview_limit: int = 20,
    important_fields: tuple[str, ...] | None = None,
    categorical_fields: tuple[str, ...] = KEY_CATEGORICAL_FIELDS,
    numeric_fields: tuple[str, ...] = KEY_NUMERIC_FIELDS,
    show_output: bool = True,
) -> dict[str, Any]:
    """Profile a Spark DataFrame safely without collecting full rows."""
    row_count = int(df.count())
    fields_to_check = (
        important_fields if important_fields is not None else tuple(df.columns)
    )
    null_counts = _compute_null_or_blank_counts(df, fields_to_check)
    distinct_counts = _compute_distinct_counts(df, categorical_fields)
    numeric_min_max = _compute_numeric_min_max(df, numeric_fields)

    if show_output:
        print(f"\n=== Schema: {dataset_name} ({len(df.columns)} columns) ===")
        df.printSchema()
        print(f"Total row count ({dataset_name}): {row_count:,}")
        print(
            f"\n=== Bounded Sample Preview: {dataset_name} "
            f"(limit {preview_limit}) ==="
        )
        df.show(preview_limit, truncate=False)

    return {
        "dataset_name": dataset_name,
        "row_count": row_count,
        "column_count": len(df.columns),
        "columns": list(df.columns),
        "schema_fields": _schema_fields_metadata(df),
        "optional_columns_present": (
            inspect_optional_columns(df) if dataset_name == "trips" else {}
        ),
        "null_or_blank_counts": null_counts,
        "distinct_counts": distinct_counts,
        "numeric_min_max": numeric_min_max,
        "sample_preview_limit": preview_limit,
    }


def run_rdd_fundamentals_demo(spark: SparkSession) -> dict[str, Any]:
    """Demonstrate basic RDD transformations and actions on a tiny sample list.

    This intentionally operates on 5 fictional in-memory tuples rather than the
    trip dataset, showing how Spark separates lazy transformations from eager
    actions.
    """
    sample_trips = [
        ("Manhattan", 2.4, 14.50),
        ("Queens", 9.8, 36.00),
        ("Brooklyn", 1.1, 8.75),
        ("Manhattan", 5.6, 24.20),
        ("Bronx", 3.2, 16.40),
    ]
    sc = spark.sparkContext
    trips_rdd = sc.parallelize(sample_trips, numSlices=2)

    # Lazy transformations (no computation happens yet; Spark records the DAG):
    long_trips_rdd = trips_rdd.filter(lambda row: row[1] > 2.0)
    borough_fare_rdd = long_trips_rdd.map(lambda row: (row[0], round(row[2], 2)))

    # Actions (trigger job execution and return small bounded results):
    long_trip_count = int(long_trips_rdd.count())
    preview_items = borough_fare_rdd.take(5)

    explanation = (
        "Transformations (such as filter and map) are lazy: they define a new "
        "RDD and add a step to Spark's execution DAG without running immediately. "
        "Actions (such as count and take) trigger Spark to execute the DAG and "
        "return a result to the driver. DataFrames are preferred for the main "
        "CITYRIDE pipeline because they add schema enforcement, Catalyst query "
        "optimization, Tungsten compact memory execution, Parquet column pruning, "
        "and Spark SQL support without per-row Python serialization overhead."
    )

    LOGGER.info(
        "RDD demo (5-row sample): count(distance > 2.0)=%d, take(5)=%s",
        long_trip_count,
        preview_items,
    )

    return {
        "sample_input_count": len(sample_trips),
        "sample_input": [
            {"borough": b, "trip_distance": d, "total_amount": a}
            for b, d, a in sample_trips
        ],
        "transformations": [
            "filter(lambda row: row[1] > 2.0)",
            "map(lambda row: (row[0], round(row[2], 2)))",
        ],
        "actions": ["count()", "take(5)"],
        "long_trip_count": long_trip_count,
        "mapped_preview": [
            {"borough": b, "total_amount": a} for b, a in preview_items
        ],
        "explanation": explanation,
    }


def build_profiling_report(
    spark: SparkSession,
    trips_df: DataFrame,
    zones_df: DataFrame,
    source: SourceConfig,
    config: PipelineConfig,
    show_output: bool = True,
) -> dict[str, Any]:
    """Build the full profiling report dict for trips, zones, and RDD demo."""
    trip_fields = tuple(
        col for col in IMPORTANT_TRIP_FIELDS if col in trips_df.columns
    )
    # Also include any unexpected extra columns in null/blank profiling.
    all_trip_fields = tuple(dict.fromkeys([*trip_fields, *trips_df.columns]))

    trips_profile = profile_dataframe(
        trips_df,
        dataset_name="trips",
        preview_limit=config.preview_limit,
        important_fields=all_trip_fields,
        show_output=show_output,
    )
    zones_profile = profile_dataframe(
        zones_df,
        dataset_name="zone_lookup",
        preview_limit=config.preview_limit,
        important_fields=tuple(zones_df.columns),
        show_output=show_output,
    )
    rdd_demo = run_rdd_fundamentals_demo(spark)

    return {
        "run_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "source_mode": source.mode,
        "input_paths": {
            "trip_path": format_relative_path(source.trip_path, config.project_root),
            "trip_format": source.trip_format,
            "zone_lookup_path": format_relative_path(
                source.zone_lookup_path, config.project_root
            ),
            "zone_lookup_format": source.zone_lookup_format,
        },
        "trips_profile": trips_profile,
        "zone_lookup_profile": zones_profile,
        "rdd_fundamentals_demo": rdd_demo,
    }


def write_profiling_report(
    report: dict[str, Any], output_reports_dir: Path, source_mode: str
) -> Path:
    """Persist the profiling summary dictionary as readable JSON."""
    output_reports_dir.mkdir(parents=True, exist_ok=True)
    report_path = output_reports_dir / f"profiling_report_{source_mode}.json"
    with report_path.open("w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2)
    LOGGER.info("Wrote profiling report to %s", format_relative_path(report_path))
    return report_path


def run_profiling(
    mode: str | None = None, show_output: bool = True
) -> tuple[dict[str, Any], Path]:
    """Load configured inputs, run profiling + RDD demo, and save JSON report."""
    configure_logging()
    config = load_config()
    selected_mode = mode if mode is not None else config.source_mode

    with spark_session(config) as spark:
        trips_df, zones_df, source = load_inputs(spark, config, mode=selected_mode)
        report = build_profiling_report(
            spark=spark,
            trips_df=trips_df,
            zones_df=zones_df,
            source=source,
            config=config,
            show_output=show_output,
        )
        report_path = write_profiling_report(
            report, config.output_reports_dir, source.mode
        )
    return report, report_path


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run CITYRIDE data ingestion, schema inspection, and profiling."
    )
    parser.add_argument(
        "--mode",
        choices=VALID_SOURCE_MODES,
        default=None,
        help="Override CITYRIDE_SOURCE_MODE for this profiling run.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    run_profiling(mode=args.mode)
