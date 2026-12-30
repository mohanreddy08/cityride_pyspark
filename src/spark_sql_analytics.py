"""Spark SQL analytics using temporary view ``cityride_trips``.

Loads reviewable SQL statements from ``docs/spark_sql_queries.sql`` (single
source of truth), executes each query via ``spark.sql()``, compares every SQL
result by exact values against its DataFrame API equivalent using distributed
``exceptAll()`` checks, and writes Parquet outputs under
``data/curated/sql_results/``.

No window functions are used in this module (window rankings belong to Phase 8).
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from src.cleaning import write_parquet_dataset
from src.config import (
    PROJECT_ROOT,
    PipelineConfig,
    VALID_SOURCE_MODES,
    format_relative_path,
    load_config,
)
from src.dataframe_analytics import (
    build_hourly_demand,
    build_payment_type_summary,
    build_pickup_zone_demand,
    build_popular_routes,
)
from src.enrichment import read_parquet_safe
from src.spark_session import configure_logging, spark_session

LOGGER = logging.getLogger("cityride.spark_sql")

TEMP_VIEW_NAME = "cityride_trips"
DEFAULT_SQL_FILE: Path = PROJECT_ROOT / "docs" / "spark_sql_queries.sql"


def load_sql_queries(sql_file: Path = DEFAULT_SQL_FILE) -> dict[str, str]:
    """Parse named SQL queries separated by ``-- @name: <query_name>`` headers."""
    if not sql_file.exists():
        raise FileNotFoundError(
            f"SQL query file not found at '{format_relative_path(sql_file)}'."
        )

    queries: dict[str, str] = {}
    current_name: str | None = None
    buffer: list[str] = []

    for raw_line in sql_file.read_text(encoding="utf-8").splitlines():
        stripped = raw_line.strip()
        if stripped.startswith("-- @name:"):
            if current_name is not None:
                stmt = "\n".join(buffer).strip().rstrip(";")
                if stmt:
                    queries[current_name] = stmt
            current_name = stripped.split(":", 1)[1].strip()
            buffer = []
        elif current_name is not None and not stripped.startswith("--"):
            buffer.append(raw_line)

    if current_name is not None:
        stmt = "\n".join(buffer).strip().rstrip(";")
        if stmt:
            queries[current_name] = stmt

    if not queries:
        raise ValueError(
            f"No '-- @name:' SQL queries found in '{format_relative_path(sql_file)}'."
        )
    return queries


def compare_dataframes_by_value(
    sql_df: DataFrame, api_df: DataFrame, query_name: str
) -> dict[str, Any]:
    """Compare SQL and DataFrame API results strictly by values (distributed).

    Uses ``exceptAll()`` in both directions so every row value, NULL, and
    duplicate multiplicity is verified inside Spark without collecting data.
    """
    sql_cols = list(sql_df.columns)
    api_cols = list(api_df.columns)
    columns_match = sql_cols == api_cols

    sql_count = int(sql_df.count())
    api_count = int(api_df.count())

    if not columns_match:
        return {
            "query_name": query_name,
            "columns_match": False,
            "sql_columns": sql_cols,
            "api_columns": api_cols,
            "sql_row_count": sql_count,
            "api_row_count": api_count,
            "sql_minus_api_rows": None,
            "api_minus_sql_rows": None,
            "values_match_exactly": False,
        }

    # Align float/decimal precision safely via double cast only if both are numeric
    # (here ROUND(..., 2) produces matching numeric types, checked directly).
    sql_minus_api = int(sql_df.exceptAll(api_df).count())
    api_minus_sql = int(api_df.exceptAll(sql_df).count())
    values_match = (
        sql_count == api_count and sql_minus_api == 0 and api_minus_sql == 0
    )

    return {
        "query_name": query_name,
        "columns_match": True,
        "sql_columns": sql_cols,
        "api_columns": api_cols,
        "sql_row_count": sql_count,
        "api_row_count": api_count,
        "sql_minus_api_rows": sql_minus_api,
        "api_minus_sql_rows": api_minus_sql,
        "values_match_exactly": values_match,
    }


def execute_spark_sql_analytics(
    spark: SparkSession,
    enriched_df: DataFrame,
    source_mode: str,
    sql_file: Path = DEFAULT_SQL_FILE,
) -> tuple[dict[str, DataFrame], dict[str, Any]]:
    """Register temp view, execute SQL queries, and verify DataFrame equivalence."""
    enriched_df.createOrReplaceTempView(TEMP_VIEW_NAME)
    LOGGER.info("Registered temporary view %r", TEMP_VIEW_NAME)

    queries = load_sql_queries(sql_file)
    sql_results: dict[str, DataFrame] = {}
    for name, statement in queries.items():
        LOGGER.info("Executing Spark SQL query: %s", name)
        sql_results[name] = spark.sql(statement)

    total_accepted_trips = int(enriched_df.count())
    df_equivalents: dict[str, DataFrame] = {
        "sql_top_pickup_zones": build_pickup_zone_demand(enriched_df),
        "sql_hourly_demand": build_hourly_demand(enriched_df),
        "sql_popular_routes": build_popular_routes(enriched_df),
        "sql_payment_type_summary": build_payment_type_summary(
            enriched_df, total_accepted_trips, source_mode
        ).select("payment_type", "trip_count", "trip_percentage"),
    }

    comparisons: dict[str, dict[str, Any]] = {}
    all_matched = True
    for name, api_df in df_equivalents.items():
        if name not in sql_results:
            raise KeyError(
                f"Expected SQL query {name!r} missing from "
                f"'{format_relative_path(sql_file)}'."
            )
        comp = compare_dataframes_by_value(sql_results[name], api_df, query_name=name)
        comparisons[name] = comp
        if not comp["values_match_exactly"]:
            all_matched = False

    if not all_matched:
        raise RuntimeError(
            f"Spark SQL vs DataFrame API mismatch detected: {comparisons}"
        )

    LOGGER.info(
        "Verified exact value equivalence for %d SQL queries vs DataFrame API.",
        len(comparisons),
    )
    metadata: dict[str, Any] = {
        "temp_view_name": TEMP_VIEW_NAME,
        "sql_file": format_relative_path(sql_file),
        "query_names": list(queries.keys()),
        "comparisons": comparisons,
        "all_comparisons_matched": all_matched,
    }
    return sql_results, metadata


def write_sql_summary(
    summary: dict[str, Any], output_reports_dir: Path, source_mode: str
) -> Path:
    """Save Spark SQL execution and equivalence evidence JSON report."""
    output_reports_dir.mkdir(parents=True, exist_ok=True)
    report_path = output_reports_dir / f"spark_sql_summary_{source_mode}.json"
    with report_path.open("w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2)
    LOGGER.info("Wrote Spark SQL summary to %s", format_relative_path(report_path))
    return report_path


def run_spark_sql_analytics(
    mode: str | None = None,
    config: PipelineConfig | None = None,
    show_output: bool = True,
) -> tuple[dict[str, Any], Path]:
    """Run all Phase 7 Spark SQL queries, compare against DataFrames, and save Parquet."""
    configure_logging()
    cfg = config if config is not None else load_config()
    selected_mode = mode if mode is not None else cfg.source_mode
    enriched_dir = cfg.processed_paths["enriched_trips"]
    sql_output_root = cfg.data_curated_dir / "sql_results"

    with spark_session(cfg) as spark:
        enriched_df = read_parquet_safe(spark, enriched_dir)
        sql_results, metadata = execute_spark_sql_analytics(
            spark=spark,
            enriched_df=enriched_df,
            source_mode=selected_mode,
        )

        output_paths: dict[str, str] = {}
        writers_used: dict[str, str] = {}
        for name, result_df in sql_results.items():
            out_dir = sql_output_root / name
            writers_used[name] = write_parquet_dataset(result_df, out_dir)
            output_paths[name] = format_relative_path(out_dir, cfg.project_root)

            if show_output:
                print(f"\n=== Spark SQL: {name} (limit {cfg.preview_limit}) ===")
                result_df.show(cfg.preview_limit, truncate=False)

        if show_output:
            print("\n=== SQL vs DataFrame API Value Comparison ===")
            for name, comp in metadata["comparisons"].items():
                print(
                    f"  {name}: rows={comp['sql_row_count']}/{comp['api_row_count']}, "
                    f"sql_minus_api={comp['sql_minus_api_rows']}, "
                    f"api_minus_sql={comp['api_minus_sql_rows']}, "
                    f"exact_match={comp['values_match_exactly']}"
                )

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
        report_path = write_sql_summary(
            summary, cfg.output_reports_dir, selected_mode
        )

    return summary, report_path


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run CITYRIDE Phase 7 Spark SQL analytics and DataFrame comparison."
    )
    parser.add_argument(
        "--mode",
        choices=VALID_SOURCE_MODES,
        default=None,
        help="Override CITYRIDE_SOURCE_MODE for the comparison report.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    run_spark_sql_analytics(mode=args.mode)
