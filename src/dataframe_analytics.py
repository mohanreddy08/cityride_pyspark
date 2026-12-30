"""DataFrame API business analytics for CITYRIDE.

Produces six curated Parquet summaries under ``data/curated/``:
1. ``pickup_zone_demand``
2. ``hourly_demand``
3. ``weekday_demand``
4. ``popular_routes``
5. ``borough_metrics``
6. ``payment_type_summary``

All aggregations remain distributed in Spark. Only tiny scalar reconciliation
checks and bounded ``.show(preview_limit)`` previews touch the driver.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
from typing import Any

from pyspark.sql import Column, DataFrame, functions as F
from pyspark.sql.types import StringType

from src.cleaning import write_parquet_dataset
from src.config import (
    PipelineConfig,
    VALID_SOURCE_MODES,
    format_relative_path,
    load_config,
)
from src.enrichment import read_parquet_safe
from src.spark_session import configure_logging, spark_session

LOGGER = logging.getLogger("cityride.dataframe_analytics")

# Official NYC TLC Yellow Taxi payment_type reference mapping.
# Verify against the matching monthly TLC data dictionary when official mode is used.
OFFICIAL_TLC_PAYMENT_TYPE_MAP: dict[int, str] = {
    0: "Flex Fare trip",
    1: "Credit card",
    2: "Cash",
    3: "No charge",
    4: "Dispute",
    5: "Unknown",
    6: "Voided trip",
}


def _label_or_unknown(col_name: str) -> Column:
    """Replace NULL or blank text labels with ``'Unknown'``."""
    col_ref = F.col(col_name).cast(StringType())
    trimmed = F.trim(col_ref)
    return F.when(trimmed.isNull() | (trimmed == ""), F.lit("Unknown")).otherwise(
        trimmed
    )


def _payment_type_label_expr(source_mode: str) -> Column:
    """Map payment codes to labels for official mode; preserve raw codes otherwise."""
    pt_col = F.col("payment_type")
    if source_mode == "official":
        expr: Column | None = None
        for code, label in OFFICIAL_TLC_PAYMENT_TYPE_MAP.items():
            cond = pt_col == F.lit(code)
            expr = (
                F.when(cond, F.lit(label))
                if expr is None
                else expr.when(cond, F.lit(label))
            )
        assert expr is not None
        return expr.otherwise(
            F.when(pt_col.isNull(), F.lit("Unknown")).otherwise(
                F.concat(F.lit("Unmapped code "), pt_col.cast(StringType()))
            )
        )

    # Synthetic data dictionary is absent; avoid assuming official TLC labels.
    return F.when(pt_col.isNull(), F.lit("Unknown")).otherwise(
        F.concat(F.lit("Code "), pt_col.cast(StringType()))
    )


def _sum_trip_count(df: DataFrame) -> int:
    row = df.agg(F.sum("trip_count").alias("total")).first()
    return int(row["total"] or 0) if row is not None else 0


def build_pickup_zone_demand(enriched_df: DataFrame) -> DataFrame:
    """Trip count by pickup borough and pickup zone, descending by volume."""
    return (
        enriched_df.select(
            _label_or_unknown("pickup_borough").alias("pickup_borough"),
            _label_or_unknown("pickup_zone").alias("pickup_zone"),
        )
        .groupBy("pickup_borough", "pickup_zone")
        .agg(F.count("*").alias("trip_count"))
        .orderBy(F.desc("trip_count"), F.asc("pickup_borough"), F.asc("pickup_zone"))
    )


def build_hourly_demand(enriched_df: DataFrame) -> DataFrame:
    """Trip count by pickup hour (0–23), ordered chronologically."""
    return (
        enriched_df.groupBy(F.col("pickup_hour").cast("int").alias("pickup_hour"))
        .agg(F.count("*").alias("trip_count"))
        .orderBy(F.asc_nulls_last("pickup_hour"))
    )


def build_weekday_demand(enriched_df: DataFrame) -> DataFrame:
    """Trip count by pickup day of week, ordered descending by demand."""
    return (
        enriched_df.select(
            _label_or_unknown("pickup_day_of_week").alias("pickup_day_of_week")
        )
        .groupBy("pickup_day_of_week")
        .agg(F.count("*").alias("trip_count"))
        .orderBy(F.desc("trip_count"), F.asc("pickup_day_of_week"))
    )


def build_popular_routes(enriched_df: DataFrame) -> DataFrame:
    """Trip count by pickup-to-drop-off borough/zone pair, most frequent first."""
    return (
        enriched_df.select(
            _label_or_unknown("pickup_borough").alias("pickup_borough"),
            _label_or_unknown("pickup_zone").alias("pickup_zone"),
            _label_or_unknown("dropoff_borough").alias("dropoff_borough"),
            _label_or_unknown("dropoff_zone").alias("dropoff_zone"),
        )
        .groupBy(
            "pickup_borough",
            "pickup_zone",
            "dropoff_borough",
            "dropoff_zone",
        )
        .agg(F.count("*").alias("trip_count"))
        .orderBy(
            F.desc("trip_count"),
            F.asc("pickup_borough"),
            F.asc("pickup_zone"),
            F.asc("dropoff_borough"),
            F.asc("dropoff_zone"),
        )
    )


def build_borough_metrics(
    enriched_df: DataFrame,
) -> tuple[DataFrame, list[str]]:
    """Aggregate trip count and available average metrics by pickup borough.

    Returns ``(borough_metrics_df, omitted_metrics)`` so optional missing
    columns (for example ``total_amount`` in minimal schemas) are documented
    explicitly rather than failing the pipeline.
    """
    actual_cols = set(enriched_df.columns)
    agg_exprs: list[Column] = [F.count("*").alias("trip_count")]
    omitted_metrics: list[str] = []

    optional_metrics = (
        ("trip_distance", "avg_trip_distance"),
        ("trip_duration_minutes", "avg_trip_duration_minutes"),
        ("total_amount", "avg_total_amount"),
    )
    for src_col, alias in optional_metrics:
        if src_col in actual_cols:
            agg_exprs.append(F.round(F.avg(F.col(src_col)), 2).alias(alias))
        else:
            omitted_metrics.append(src_col)

    metrics_df = (
        enriched_df.select(
            _label_or_unknown("pickup_borough").alias("pickup_borough"),
            *[
                F.col(src_col)
                for src_col, _ in optional_metrics
                if src_col in actual_cols
            ],
        )
        .groupBy("pickup_borough")
        .agg(*agg_exprs)
        .orderBy(F.desc("trip_count"), F.asc("pickup_borough"))
    )
    return metrics_df, omitted_metrics


def build_payment_type_summary(
    enriched_df: DataFrame, total_accepted_trips: int, source_mode: str
) -> DataFrame:
    """Aggregate trip count and percentage of accepted trips by payment type."""
    if total_accepted_trips > 0:
        pct_expr = F.round(
            (F.col("trip_count") / F.lit(float(total_accepted_trips))) * 100.0, 2
        )
    else:
        pct_expr = F.lit(0.0)

    return (
        enriched_df.select(
            F.col("payment_type"),
            _payment_type_label_expr(source_mode).alias("payment_type_label"),
        )
        .groupBy("payment_type", "payment_type_label")
        .agg(F.count("*").alias("trip_count"))
        .withColumn("trip_percentage", pct_expr)
        .orderBy(F.desc("trip_count"), F.asc_nulls_last("payment_type"))
    )


def compute_all_dataframe_analytics(
    enriched_df: DataFrame, source_mode: str
) -> tuple[dict[str, DataFrame], dict[str, Any]]:
    """Build all six curated DataFrame summaries and validate trip counts."""
    accepted_trip_rows = int(enriched_df.count())

    pickup_zone_demand = build_pickup_zone_demand(enriched_df)
    hourly_demand = build_hourly_demand(enriched_df)
    weekday_demand = build_weekday_demand(enriched_df)
    popular_routes = build_popular_routes(enriched_df)
    borough_metrics, omitted_borough_metrics = build_borough_metrics(enriched_df)
    payment_type_summary = build_payment_type_summary(
        enriched_df, accepted_trip_rows, source_mode
    )

    datasets: dict[str, DataFrame] = {
        "pickup_zone_demand": pickup_zone_demand,
        "hourly_demand": hourly_demand,
        "weekday_demand": weekday_demand,
        "popular_routes": popular_routes,
        "borough_metrics": borough_metrics,
        "payment_type_summary": payment_type_summary,
    }

    reconciliation: dict[str, dict[str, Any]] = {}
    all_passed = True
    for name, summary_df in datasets.items():
        summary_trip_sum = _sum_trip_count(summary_df)
        summary_rows = int(summary_df.count())
        matches = summary_trip_sum == accepted_trip_rows
        if not matches:
            all_passed = False
        reconciliation[name] = {
            "summary_rows": summary_rows,
            "sum_trip_count": summary_trip_sum,
            "expected_trip_count": accepted_trip_rows,
            "matches_accepted_trips": matches,
        }

    pct_row = payment_type_summary.agg(F.sum("trip_percentage").alias("pct_sum")).first()
    pct_sum = round(float(pct_row["pct_sum"] or 0.0), 2) if pct_row else 0.0
    pct_ok = (accepted_trip_rows == 0 and pct_sum == 0.0) or (
        99.9 <= pct_sum <= 100.1
    )
    if not pct_ok:
        all_passed = False

    if not all_passed:
        raise RuntimeError(
            "Curated DataFrame summary reconciliation failed: "
            f"{reconciliation}, payment_pct_sum={pct_sum}"
        )

    metadata: dict[str, Any] = {
        "accepted_trip_rows": accepted_trip_rows,
        "omitted_borough_metrics": omitted_borough_metrics,
        "payment_type_pct_sum": pct_sum,
        "payment_type_pct_check_passed": pct_ok,
        "payment_type_label_note": (
            "Official NYC TLC mapping applied; confirm against the matching "
            "monthly TLC data dictionary."
            if source_mode == "official"
            else (
                "Raw numeric payment codes preserved as 'Code <n>' because "
                "docs/synthetic_data_dictionary.csv is absent; official TLC "
                "labels are applied only in 'official' mode."
            )
        ),
        "reconciliation": reconciliation,
        "all_checks_passed": all_passed,
    }
    LOGGER.info(
        "All 6 DataFrame analytics passed trip-count reconciliation "
        "(accepted_trip_rows=%d, payment_pct_sum=%.2f%%).",
        accepted_trip_rows,
        pct_sum,
    )
    return datasets, metadata


def write_analytics_summary(
    summary: dict[str, Any], output_reports_dir: Path, source_mode: str
) -> Path:
    """Save the analytics validation summary JSON under ``output/reports/``."""
    output_reports_dir.mkdir(parents=True, exist_ok=True)
    report_path = output_reports_dir / f"dataframe_analytics_summary_{source_mode}.json"
    with report_path.open("w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2)
    LOGGER.info("Wrote analytics summary to %s", format_relative_path(report_path))
    return report_path


def run_dataframe_analytics(
    mode: str | None = None,
    config: PipelineConfig | None = None,
    show_output: bool = True,
) -> tuple[dict[str, Any], Path]:
    """Load enriched trips, compute all 6 DataFrame summaries, and write Parquet."""
    configure_logging()
    cfg = config if config is not None else load_config()
    selected_mode = mode if mode is not None else cfg.source_mode
    enriched_dir = cfg.processed_paths["enriched_trips"]

    with spark_session(cfg) as spark:
        enriched_df = read_parquet_safe(spark, enriched_dir)
        datasets, metadata = compute_all_dataframe_analytics(
            enriched_df, source_mode=selected_mode
        )

        writers_used: dict[str, str] = {}
        output_paths: dict[str, str] = {}
        for name, summary_df in datasets.items():
            out_dir = cfg.curated_paths[name]
            writers_used[name] = write_parquet_dataset(summary_df, out_dir)
            output_paths[name] = format_relative_path(out_dir, cfg.project_root)

            if show_output:
                print(f"\n=== {name} (limit {cfg.preview_limit}) ===")
                summary_df.show(cfg.preview_limit, truncate=False)

        summary: dict[str, Any] = {
            "run_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "source_mode": selected_mode,
            "enriched_trips_input": format_relative_path(
                enriched_dir, cfg.project_root
            ),
            "output_paths": output_paths,
            "parquet_writers_used": writers_used,
            **metadata,
        }
        report_path = write_analytics_summary(
            summary, cfg.output_reports_dir, selected_mode
        )

    return summary, report_path


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run CITYRIDE Phase 6 DataFrame business analytics."
    )
    parser.add_argument(
        "--mode",
        choices=VALID_SOURCE_MODES,
        default=None,
        help="Override CITYRIDE_SOURCE_MODE (controls payment_type labeling).",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    run_dataframe_analytics(mode=args.mode)
