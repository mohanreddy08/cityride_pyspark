"""Window function analytics for within-borough pickup zone rankings.

Key concepts:
- ``groupBy`` collapses many rows into one summary row per group.
- Window functions (``over(Window.partitionBy(...).orderBy(...))``) preserve
  each zone row while computing ranks within its borough partition.
- Includes a small tie-handling demonstration comparing ``row_number()``,
  ``rank()``, and ``dense_rank()``.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from src.cleaning import write_parquet_dataset
from src.config import (
    PipelineConfig,
    VALID_SOURCE_MODES,
    format_relative_path,
    load_config,
)
from src.dataframe_analytics import build_pickup_zone_demand
from src.enrichment import read_parquet_safe
from src.spark_session import configure_logging, spark_session

LOGGER = logging.getLogger("cityride.window_analytics")


def compute_zone_rankings(
    pickup_zone_demand_df: DataFrame,
) -> tuple[DataFrame, dict[str, Any]]:
    """Rank pickup zones within each borough by descending trip count.

    Notice ``rank()`` and ``dense_rank()`` order solely by ``trip_count DESC``
    so equal volumes share the same rank, whereas ``row_number()`` adds
    ``pickup_zone ASC`` as a deterministic tie-breaker.
    """
    tie_window = Window.partitionBy("pickup_borough").orderBy(F.desc("trip_count"))
    row_num_window = Window.partitionBy("pickup_borough").orderBy(
        F.desc("trip_count"), F.asc("pickup_zone")
    )

    rankings_df = (
        pickup_zone_demand_df.withColumn("rank", F.rank().over(tie_window))
        .withColumn("dense_rank", F.dense_rank().over(tie_window))
        .withColumn("row_number", F.row_number().over(row_num_window))
        .select(
            "pickup_borough",
            "pickup_zone",
            "trip_count",
            "rank",
            "dense_rank",
            "row_number",
        )
        .orderBy(F.asc("pickup_borough"), F.asc("row_number"))
    )

    # Verify ranks restart at 1 inside every borough partition.
    checks_rows = (
        rankings_df.groupBy("pickup_borough")
        .agg(
            F.count("*").alias("zone_count"),
            F.min("rank").alias("min_rank"),
            F.min("dense_rank").alias("min_dense_rank"),
            F.min("row_number").alias("min_row_number"),
            F.max("row_number").alias("max_row_number"),
        )
        .orderBy("pickup_borough")
        .collect()  # Tiny summary: 1 row per borough.
    )

    borough_checks: dict[str, dict[str, Any]] = {}
    all_restarted = True
    for r in checks_rows:
        restarted_ok = (
            int(r["min_rank"]) == 1
            and int(r["min_dense_rank"]) == 1
            and int(r["min_row_number"]) == 1
            and int(r["max_row_number"]) == int(r["zone_count"])
        )
        if not restarted_ok:
            all_restarted = False
        borough_checks[str(r["pickup_borough"])] = {
            "zone_count": int(r["zone_count"]),
            "min_rank": int(r["min_rank"]),
            "min_dense_rank": int(r["min_dense_rank"]),
            "min_row_number": int(r["min_row_number"]),
            "max_row_number": int(r["max_row_number"]),
            "restarts_at_one": restarted_ok,
        }

    if not all_restarted:
        raise RuntimeError(
            f"Borough rank restart check failed: {borough_checks}"
        )

    total_rows = int(rankings_df.count())
    total_trips_row = rankings_df.agg(F.sum("trip_count").alias("total")).first()
    total_trips = int(total_trips_row["total"] or 0) if total_trips_row else 0

    LOGGER.info(
        "Zone rankings computed: %d zone rows across %d boroughs (all restart at 1).",
        total_rows,
        len(borough_checks),
    )
    return rankings_df, {
        "total_zone_rows": total_rows,
        "total_trip_count": total_trips,
        "borough_count": len(borough_checks),
        "borough_restart_checks": borough_checks,
        "all_boroughs_restart_at_one": all_restarted,
    }


def run_tie_ranking_demo(spark: SparkSession) -> list[dict[str, Any]]:
    """Illustrate ``row_number``, ``rank``, and ``dense_rank`` on a tiny tied sample."""
    sample_df = spark.createDataFrame(
        [
            ("ExampleBorough", "Zone Alpha", 100),
            ("ExampleBorough", "Zone Beta", 100),
            ("ExampleBorough", "Zone Gamma", 80),
            ("ExampleBorough", "Zone Delta", 50),
        ],
        ["pickup_borough", "pickup_zone", "trip_count"],
    )
    demo_df, _ = compute_zone_rankings(sample_df)
    rows = demo_df.collect()  # Tiny 4-row explanatory sample.
    return [
        {
            "pickup_borough": str(r["pickup_borough"]),
            "pickup_zone": str(r["pickup_zone"]),
            "trip_count": int(r["trip_count"]),
            "rank": int(r["rank"]),
            "dense_rank": int(r["dense_rank"]),
            "row_number": int(r["row_number"]),
        }
        for r in rows
    ]


def write_window_summary(
    summary: dict[str, Any], output_reports_dir: Path, source_mode: str
) -> Path:
    """Save window ranking summary JSON under ``output/reports/``."""
    output_reports_dir.mkdir(parents=True, exist_ok=True)
    report_path = output_reports_dir / f"window_analytics_summary_{source_mode}.json"
    with report_path.open("w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2)
    LOGGER.info("Wrote window analytics summary to %s", format_relative_path(report_path))
    return report_path


def run_window_analytics(
    mode: str | None = None,
    config: PipelineConfig | None = None,
    top_n_per_borough: int = 3,
    show_output: bool = True,
) -> tuple[dict[str, Any], Path]:
    """Compute within-borough zone rankings, verify restarts, and save Parquet."""
    configure_logging()
    cfg = config if config is not None else load_config()
    selected_mode = mode if mode is not None else cfg.source_mode

    demand_dir = cfg.curated_paths["pickup_zone_demand"]
    enriched_dir = cfg.processed_paths["enriched_trips"]
    rankings_dir = cfg.curated_paths["zone_rankings"]

    with spark_session(cfg) as spark:
        if demand_dir.exists() and any(demand_dir.rglob("*.parquet")):
            input_source = format_relative_path(demand_dir, cfg.project_root)
            demand_df = read_parquet_safe(spark, demand_dir)
        else:
            input_source = format_relative_path(enriched_dir, cfg.project_root)
            demand_df = build_pickup_zone_demand(read_parquet_safe(spark, enriched_dir))

        rankings_df, checks = compute_zone_rankings(demand_df)
        tie_demo = run_tie_ranking_demo(spark)
        writer_used = write_parquet_dataset(rankings_df, rankings_dir)

        if show_output:
            print(
                f"\n=== Top {top_n_per_borough} Ranked Zones per Borough "
                f"(bounded preview) ==="
            )
            (
                rankings_df.filter(F.col("row_number") <= top_n_per_borough)
                .orderBy(F.asc("pickup_borough"), F.asc("row_number"))
                .show(cfg.preview_limit, truncate=False)
            )
            print("=== Tie Handling Demo (rank vs dense_rank vs row_number) ===")
            for item in tie_demo:
                print(
                    f"  {item['pickup_zone']} (trips={item['trip_count']}): "
                    f"rank={item['rank']}, dense_rank={item['dense_rank']}, "
                    f"row_number={item['row_number']}"
                )

        summary: dict[str, Any] = {
            "run_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "source_mode": selected_mode,
            "demand_input": input_source,
            "zone_rankings_output": format_relative_path(
                rankings_dir, cfg.project_root
            ),
            "parquet_writer_used": writer_used,
            "window_definition": {
                "rank_and_dense_rank": "PARTITION BY pickup_borough ORDER BY trip_count DESC",
                "row_number": "PARTITION BY pickup_borough ORDER BY trip_count DESC, pickup_zone ASC",
            },
            "tie_handling_demo": tie_demo,
            "concept_note": (
                "groupBy collapses input rows into one aggregated row per group; "
                "window functions keep every row in the result and compute "
                "rankings/metrics across the defined borough partition."
            ),
            **checks,
        }
        report_path = write_window_summary(
            summary, cfg.output_reports_dir, selected_mode
        )

    return summary, report_path


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run CITYRIDE Phase 8 window function zone rankings."
    )
    parser.add_argument(
        "--mode",
        choices=VALID_SOURCE_MODES,
        default=None,
        help="Override CITYRIDE_SOURCE_MODE for the summary report.",
    )
    parser.add_argument(
        "--top-n",
        type=int,
        default=3,
        help="Number of top-ranked zones per borough to display in preview.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    run_window_analytics(mode=args.mode, top_n_per_borough=args.top_n)
