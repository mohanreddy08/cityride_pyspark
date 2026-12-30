"""Phase 7 tests for Spark SQL temporary views and DataFrame API equivalence."""

from __future__ import annotations

from pathlib import Path

from src.cleaning import write_parquet_dataset
from src.config import PipelineConfig
from src.enrichment import read_parquet_safe
from src.spark_session import spark_session
from src.spark_sql_analytics import execute_spark_sql_analytics, load_sql_queries


def test_sql_queries_file_contains_no_window_functions() -> None:
    """Confirm Phase 7 SQL statements do not use window functions (`OVER (`)."""
    queries = load_sql_queries()
    assert set(queries.keys()) == {
        "sql_top_pickup_zones",
        "sql_hourly_demand",
        "sql_popular_routes",
        "sql_payment_type_summary",
    }
    for name, sql_text in queries.items():
        assert "OVER (" not in sql_text.upper(), f"Unexpected window in {name}"
        assert "OVER(" not in sql_text.upper(), f"Unexpected window in {name}"


def test_spark_sql_matches_dataframe_api_by_value(tmp_path: Path) -> None:
    """Register cityride_trips view and confirm exact value equality across all 4 queries."""
    cfg = PipelineConfig()
    with spark_session(cfg) as spark:
        rows = [
            ("Manhattan", "Zone A", "Queens", "Zone Q", 8, 1),
            ("Manhattan", "Zone A", "Queens", "Zone Q", 8, 1),
            ("Brooklyn", "Zone B", "Manhattan", "Zone A", 17, 2),
            (None, "", "Brooklyn", "Zone B", 17, 3),
        ]
        enriched_df = spark.createDataFrame(
            rows,
            [
                "pickup_borough",
                "pickup_zone",
                "dropoff_borough",
                "dropoff_zone",
                "pickup_hour",
                "payment_type",
            ],
        )

        sql_results, metadata = execute_spark_sql_analytics(
            spark=spark,
            enriched_df=enriched_df,
            source_mode="synthetic_quality",
        )

        assert metadata["temp_view_name"] == "cityride_trips"
        assert metadata["all_comparisons_matched"] is True
        for comp in metadata["comparisons"].values():
            assert comp["values_match_exactly"] is True
            assert comp["sql_minus_api_rows"] == 0
            assert comp["api_minus_sql_rows"] == 0

        # Parquet round-trip check for SQL output.
        out_dir = tmp_path / "sql_popular_routes"
        write_parquet_dataset(sql_results["sql_popular_routes"], out_dir)
        assert read_parquet_safe(spark, out_dir).count() == 3
