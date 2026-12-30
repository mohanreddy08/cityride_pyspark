"""Repeatable data cleaning, duplicate separation, and quarantine routing.

Deduplication strategy:
    NYC TLC Yellow Taxi trip files do not expose a universal unique trip primary
    key. This module therefore detects **exact full-row duplicates** across all
    ingested source columns using a window ``row_number()``. The first
    occurrence (``row_number == 1``) continues to validation; excess duplicate
    occurrences (``row_number > 1``) are preserved under
    ``data/processed/duplicates/``.

Row-count reconciliation invariants:
    - ``input_rows == duplicate_rows_removed + deduplicated_rows``
    - ``deduplicated_rows == rejected_rows + accepted_rows``
    - ``input_rows == duplicate_rows_removed + rejected_rows + accepted_rows``
    A single rejected row may trigger multiple rules inside
    ``rejection_reasons``; ``rejected_rows`` counts distinct rejected records
    (never double-counted), while ``rejection_reason_counts`` counts occurrences
    per rule.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import shutil
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from src.config import (
    PipelineConfig,
    SourceConfig,
    VALID_SOURCE_MODES,
    format_relative_path,
    load_config,
)
from src.ingestion import inspect_optional_columns, load_trip_data
from src.spark_session import configure_logging, spark_session
from src.transformations import (
    cast_numeric_columns,
    derive_trip_features,
    parse_timestamps,
)

LOGGER = logging.getLogger("cityride.cleaning")


def deduplicate_exact_rows(
    df: DataFrame,
) -> tuple[DataFrame, DataFrame, int, int]:
    """Split exact full-row duplicates while preserving duplicate occurrences.

    Returns ``(deduplicated_df, duplicates_df, input_rows, duplicate_rows)``.
    """
    source_cols = list(df.columns)
    input_rows = int(df.count())

    # Partition by every source column so only truly identical rows collide.
    # Spark SQL treats NULL values as equal within partitionBy().
    window_spec = Window.partitionBy(*[F.col(f"`{c}`") for c in source_cols]).orderBy(
        F.lit(1)
    )
    numbered = df.withColumn("_dup_rn", F.row_number().over(window_spec))

    deduplicated_df = numbered.filter(F.col("_dup_rn") == 1).drop("_dup_rn")
    duplicates_df = numbered.filter(F.col("_dup_rn") > 1).drop("_dup_rn")
    duplicate_rows = int(duplicates_df.count())

    LOGGER.info(
        "Exact deduplication: input_rows=%d, duplicate_rows_removed=%d, "
        "deduplicated_rows=%d",
        input_rows,
        duplicate_rows,
        input_rows - duplicate_rows,
    )
    return deduplicated_df, duplicates_df, input_rows, duplicate_rows


def _build_rejection_reason_exprs(
    df: DataFrame, min_pax: int, max_pax: int
) -> list[Any]:
    """Build Spark SQL Column expressions returning rule labels or NULL."""
    cols = set(df.columns)
    reasons = []

    if "tpep_pickup_datetime" in cols:
        reasons.append(
            F.when(
                F.col("tpep_pickup_datetime").isNull(),
                F.lit("missing_or_invalid_pickup_timestamp"),
            )
        )
    else:
        reasons.append(F.lit("missing_pickup_datetime_column"))

    if "tpep_dropoff_datetime" in cols:
        reasons.append(
            F.when(
                F.col("tpep_dropoff_datetime").isNull(),
                F.lit("missing_or_invalid_dropoff_timestamp"),
            )
        )
    else:
        reasons.append(F.lit("missing_dropoff_datetime_column"))

    if "tpep_pickup_datetime" in cols and "tpep_dropoff_datetime" in cols:
        reasons.append(
            F.when(
                F.col("tpep_pickup_datetime").isNotNull()
                & F.col("tpep_dropoff_datetime").isNotNull()
                & (F.col("tpep_dropoff_datetime") <= F.col("tpep_pickup_datetime")),
                F.lit("dropoff_not_after_pickup"),
            )
        )

    if "trip_distance" in cols:
        reasons.append(
            F.when(
                F.col("trip_distance").isNull() | (F.col("trip_distance") <= 0.0),
                F.lit("invalid_trip_distance"),
            )
        )
    else:
        reasons.append(F.lit("missing_trip_distance_column"))

    # Project validation rule (configurable): passenger_count in [min_pax, max_pax].
    if "passenger_count" in cols:
        reasons.append(
            F.when(
                F.col("passenger_count").isNull()
                | (F.col("passenger_count") < min_pax)
                | (F.col("passenger_count") > max_pax),
                F.lit("invalid_passenger_count"),
            )
        )
    else:
        reasons.append(F.lit("missing_passenger_count_column"))

    if "fare_amount" in cols:
        reasons.append(
            F.when(
                F.col("fare_amount").isNull() | (F.col("fare_amount") < 0.0),
                F.lit("invalid_fare_amount"),
            )
        )
    else:
        reasons.append(F.lit("missing_fare_amount_column"))

    if "PULocationID" in cols:
        reasons.append(
            F.when(
                F.col("PULocationID").isNull(),
                F.lit("missing_or_invalid_pu_location_id"),
            )
        )
    else:
        reasons.append(F.lit("missing_pu_location_id_column"))

    if "DOLocationID" in cols:
        reasons.append(
            F.when(
                F.col("DOLocationID").isNull(),
                F.lit("missing_or_invalid_do_location_id"),
            )
        )
    else:
        reasons.append(F.lit("missing_do_location_id_column"))

    return reasons


def clean_trips(
    raw_df: DataFrame, config: PipelineConfig
) -> tuple[DataFrame, DataFrame, DataFrame, dict[str, Any]]:
    """Run deduplication, parsing, validation, quarantine split, and features.

    Returns ``(accepted_df, quarantine_df, duplicates_df, quality_metrics)``.
    """
    optional_present = inspect_optional_columns(raw_df)

    # 1. Separate exact duplicates using original raw columns before mutation.
    dedup_raw_df, duplicates_df, input_rows, duplicate_rows = deduplicate_exact_rows(
        raw_df
    )

    # 2. Parse timestamps and cast numeric fields safely (ANSI-safe).
    parsed_df = cast_numeric_columns(parse_timestamps(dedup_raw_df))

    # 3. Evaluate transparent validation rules into rejection_reasons array.
    reason_exprs = _build_rejection_reason_exprs(
        parsed_df,
        min_pax=config.min_passenger_count,
        max_pax=config.max_passenger_count,
    )
    flagged_df = parsed_df.withColumn(
        "rejection_reasons",
        F.filter(F.array(*reason_exprs), lambda item: item.isNotNull()),
    )

    # 4. Split accepted vs quarantined records.
    accepted_base_df = flagged_df.filter(F.size(F.col("rejection_reasons")) == 0).drop(
        "rejection_reasons"
    )
    accepted_df = derive_trip_features(accepted_base_df)
    quarantine_df = flagged_df.filter(F.size(F.col("rejection_reasons")) > 0)

    # Cache counts safely on laptop scale? Keep lazy/simple with single agg pass!
    counts_row = flagged_df.agg(
        F.count("*").alias("deduplicated_rows"),
        F.sum(F.when(F.size("rejection_reasons") == 0, 1).otherwise(0)).alias(
            "accepted_rows"
        ),
        F.sum(F.when(F.size("rejection_reasons") > 0, 1).otherwise(0)).alias(
            "rejected_rows"
        ),
        F.sum(F.when(F.size("rejection_reasons") > 1, 1).otherwise(0)).alias(
            "multi_reason_rows"
        ),
    ).first()

    deduplicated_rows = int(counts_row["deduplicated_rows"] or 0)
    accepted_rows = int(counts_row["accepted_rows"] or 0)
    rejected_rows = int(counts_row["rejected_rows"] or 0)
    multi_reason_rows = int(counts_row["multi_reason_rows"] or 0)

    # Aggregate individual reason counts without double-counting rejected_rows.
    reason_rows = (
        quarantine_df.select(F.explode(F.col("rejection_reasons")).alias("reason"))
        .groupBy("reason")
        .count()
        .orderBy(F.desc("count"), F.asc("reason"))
        .collect()  # Tiny summary table (at most ~8 distinct reason labels).
    )
    reason_counts = {str(r["reason"]): int(r["count"]) for r in reason_rows}

    reconciliation_ok = (
        input_rows == duplicate_rows + deduplicated_rows
        and deduplicated_rows == rejected_rows + accepted_rows
        and input_rows == duplicate_rows + rejected_rows + accepted_rows
    )

    metrics: dict[str, Any] = {
        "reconciliation": {
            "input_rows": input_rows,
            "duplicate_rows_removed": duplicate_rows,
            "deduplicated_rows": deduplicated_rows,
            "rejected_rows": rejected_rows,
            "accepted_rows": accepted_rows,
            "multi_reason_rows": multi_reason_rows,
            "checks_passed": reconciliation_ok,
        },
        "rejection_reason_counts": reason_counts,
        "sum_of_reason_counts": sum(reason_counts.values()),
        "optional_columns_present": optional_present,
        "deduplication_strategy": (
            "Exact full-row deduplication across all ingested source columns "
            "using row_number() over Window.partitionBy(*source_columns). "
            "First occurrence is retained for validation; excess duplicates "
            "are written to data/processed/duplicates/. Required because TLC "
            "datasets do not include a universal unique trip primary key."
        ),
        "validation_rules": [
            "tpep_pickup_datetime is present and parseable as a timestamp",
            "tpep_dropoff_datetime is present and parseable as a timestamp",
            "tpep_dropoff_datetime is strictly later than tpep_pickup_datetime",
            "trip_distance is numeric and > 0",
            (
                "passenger_count is numeric integer within configured project "
                f"rule [{config.min_passenger_count}, {config.max_passenger_count}] "
                "(project validation rule, not a universal source guarantee)"
            ),
            "fare_amount is numeric and >= 0",
            "PULocationID is present and numeric integer",
            "DOLocationID is present and numeric integer",
        ],
    }

    if not reconciliation_ok:
        raise RuntimeError(f"Row-count reconciliation failed: {metrics['reconciliation']}")

    LOGGER.info(
        "Validation reconciliation OK: input=%d, duplicates=%d, rejected=%d, "
        "accepted=%d (multi_reason_rows=%d)",
        input_rows,
        duplicate_rows,
        rejected_rows,
        accepted_rows,
        multi_reason_rows,
    )
    return accepted_df, quarantine_df, duplicates_df, metrics


def _spark_type_to_arrow(spark_type: Any) -> Any:
    """Map Spark SQL field types to Spark-compatible PyArrow types."""
    import pyarrow as pa

    if isinstance(spark_type, StringType):
        return pa.string()
    if isinstance(spark_type, IntegerType):
        return pa.int32()
    if isinstance(spark_type, ShortType):
        return pa.int16()
    if isinstance(spark_type, LongType):
        return pa.int64()
    if isinstance(spark_type, FloatType):
        return pa.float32()
    if isinstance(spark_type, DoubleType):
        return pa.float64()
    if isinstance(spark_type, DecimalType):
        return pa.decimal128(spark_type.precision, spark_type.scale)
    if isinstance(spark_type, BooleanType):
        return pa.bool_()
    if isinstance(spark_type, DateType):
        return pa.date32()
    if isinstance(spark_type, (TimestampType, TimestampNTZType)):
        # Spark reads TIMESTAMP_MICROS reliably without nanosecond precision errors.
        return pa.timestamp("us")
    if isinstance(spark_type, ArrayType):
        return pa.list_(_spark_type_to_arrow(spark_type.elementType))
    return pa.string()


def _spark_schema_to_arrow(spark_schema: StructType) -> Any:
    import pyarrow as pa

    return pa.schema(
        [
            pa.field(field.name, _spark_type_to_arrow(field.dataType), nullable=True)
            for field in spark_schema.fields
        ]
    )


def _is_windows_hadoop_error(exc: Exception) -> bool:
    message = str(exc)
    return os.name == "nt" and (
        "HADOOP_HOME" in message
        or "winutils.exe" in message
        or "hadoop.home.dir" in message
    )


def _write_parquet_via_pyarrow_streaming(
    df: DataFrame, output_dir: Path, batch_size: int = 5000
) -> None:
    """Write a Spark DataFrame to Parquet in bounded streaming chunks.

    Uses ``df.toLocalIterator()`` instead of ``.collect()`` or ``.toPandas()``
    so only ``batch_size`` rows are buffered at a time.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    if output_dir.exists():
        shutil.rmtree(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    arrow_schema = _spark_schema_to_arrow(df.schema)
    col_names = [field.name for field in df.schema.fields]
    out_file = output_dir / "part-00000.parquet"

    writer = pq.ParquetWriter(out_file, arrow_schema)
    try:
        columns_buf: list[list[Any]] = [[] for _ in col_names]
        buf_count = 0

        for row in df.toLocalIterator():
            for idx, col_name in enumerate(col_names):
                columns_buf[idx].append(row[col_name])
            buf_count += 1
            if buf_count >= batch_size:
                table = pa.Table.from_arrays(
                    [
                        pa.array(vals, type=arrow_schema.field(i).type)
                        for i, vals in enumerate(columns_buf)
                    ],
                    schema=arrow_schema,
                )
                writer.write_table(table)
                columns_buf = [[] for _ in col_names]
                buf_count = 0

        if buf_count > 0:
            table = pa.Table.from_arrays(
                [
                    pa.array(vals, type=arrow_schema.field(i).type)
                    for i, vals in enumerate(columns_buf)
                ],
                schema=arrow_schema,
            )
            writer.write_table(table)
    finally:
        writer.close()


def write_parquet_dataset(df: DataFrame, output_dir: Path) -> str:
    """Write a DataFrame to Parquet under ``output_dir`` with overwrite semantics.

    Tries native Spark Parquet writing first. On Windows laptops where
    ``HADOOP_HOME`` / ``winutils.exe`` is unset, logs a clear warning and falls
    back to streaming PyArrow Parquet writing (without full ``.collect()``).
    Returns ``"spark"`` or ``"pyarrow_streaming_fallback"``.
    """
    rel_dir = format_relative_path(output_dir)
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    try:
        df.write.mode("overwrite").parquet(str(output_dir))
        LOGGER.info("Wrote Parquet via Spark to %s", rel_dir)
        return "spark"
    except Exception as exc:
        if not _is_windows_hadoop_error(exc):
            raise
        LOGGER.warning(
            "Native Spark Parquet write failed on Windows (HADOOP_HOME/winutils.exe "
            "unset). Falling back to streaming PyArrow writer for %s.",
            rel_dir,
        )
        _write_parquet_via_pyarrow_streaming(df, output_dir)
        LOGGER.info("Wrote Parquet via PyArrow streaming fallback to %s", rel_dir)
        return "pyarrow_streaming_fallback"


def load_quality_injections_reference(docs_dir: Path) -> dict[str, Any]:
    """Read ``docs/quality_issue_injections.csv`` if present for comparison."""
    ref_path = docs_dir / "quality_issue_injections.csv"
    if not ref_path.exists():
        return {
            "status": "file_not_present",
            "path": format_relative_path(ref_path),
            "rows": [],
            "note": (
                "docs/quality_issue_injections.csv is not present in the "
                "workspace; comparison skipped without fabricating expected counts."
            ),
        }

    import csv

    with ref_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        rows = list(reader)
    return {
        "status": "loaded",
        "path": format_relative_path(ref_path),
        "rows": rows,
    }


def write_quality_summary(
    summary: dict[str, Any], output_reports_dir: Path, source_mode: str
) -> Path:
    """Save the cleaning/quality summary JSON under ``output/reports/``."""
    output_reports_dir.mkdir(parents=True, exist_ok=True)
    report_path = output_reports_dir / f"quality_summary_{source_mode}.json"
    with report_path.open("w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2)
    LOGGER.info("Wrote quality summary to %s", format_relative_path(report_path))
    return report_path


def run_cleaning(
    mode: str | None = None,
    config: PipelineConfig | None = None,
    show_output: bool = True,
) -> tuple[dict[str, Any], Path]:
    """Execute Phase 4 cleaning, quarantine, Parquet writes, and summary export."""
    configure_logging()
    cfg = config if config is not None else load_config()
    selected_mode = mode if mode is not None else cfg.source_mode
    source: SourceConfig = cfg.get_source_config(selected_mode)

    with spark_session(cfg) as spark:
        raw_df = load_trip_data(spark, source)
        accepted_df, quarantine_df, duplicates_df, metrics = clean_trips(raw_df, cfg)

        cleaned_dir = cfg.processed_paths["cleaned_trips"]
        quarantine_dir = cfg.processed_paths["quarantine"]
        duplicates_dir = cfg.processed_paths["duplicates"]

        w_clean = write_parquet_dataset(accepted_df, cleaned_dir)
        w_quar = write_parquet_dataset(quarantine_df, quarantine_dir)
        w_dups = write_parquet_dataset(duplicates_df, duplicates_dir)

        injections_ref = load_quality_injections_reference(cfg.project_root / "docs")

        summary: dict[str, Any] = {
            "run_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "source_mode": source.mode,
            "input_path": format_relative_path(source.trip_path, cfg.project_root),
            "input_format": source.trip_format,
            "output_paths": {
                "cleaned_trips": format_relative_path(cleaned_dir, cfg.project_root),
                "quarantine": format_relative_path(quarantine_dir, cfg.project_root),
                "duplicates": format_relative_path(duplicates_dir, cfg.project_root),
            },
            "overwrite_behavior": (
                "Each run overwrites data/processed/{cleaned_trips,quarantine,duplicates}/ "
                "with the selected source_mode output. Summary JSON files include "
                "source_mode in their filename."
            ),
            "parquet_writer_used": {
                "cleaned_trips": w_clean,
                "quarantine": w_quar,
                "duplicates": w_dups,
            },
            "quality_issue_injections_reference": injections_ref,
            **metrics,
        }
        report_path = write_quality_summary(
            summary, cfg.output_reports_dir, source.mode
        )

        if show_output:
            print(f"\n=== Cleaning Summary ({source.mode}) ===")
            print(json.dumps(summary["reconciliation"], indent=2))
            if summary["rejection_reason_counts"]:
                print("\n=== Rejection Reason Counts (non-exclusive) ===")
                for reason, count in summary["rejection_reason_counts"].items():
                    print(f"  {reason}: {count:,}")
            print(
                f"\n=== Accepted Trips Preview (limit {cfg.preview_limit}) ==="
            )
            accepted_df.show(cfg.preview_limit, truncate=False)
            if metrics["reconciliation"]["rejected_rows"] > 0:
                print(
                    f"\n=== Quarantined Trips Preview (limit {cfg.preview_limit}) ==="
                )
                quarantine_df.show(cfg.preview_limit, truncate=False)

    return summary, report_path


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run CITYRIDE Phase 4 data cleaning, deduplication, and quarantine."
    )
    parser.add_argument(
        "--mode",
        choices=VALID_SOURCE_MODES,
        default=None,
        help="Override CITYRIDE_SOURCE_MODE for this cleaning run.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    run_cleaning(mode=args.mode)
