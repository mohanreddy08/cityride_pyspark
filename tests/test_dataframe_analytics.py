"""Phase 6 tests for DataFrame API curated business analytics."""

from __future__ import annotations

from pathlib import Path

from src.cleaning import write_parquet_dataset
from src.config import PipelineConfig
from src.dataframe_analytics import compute_all_dataframe_analytics
from src.enrichment import read_parquet_safe
from src.spark_session import spark_session


def test_dataframe_analytics_reconciliation_null_labels_and_optional_cols(
    tmp_path: Path,
) -> None:
    """Verify all 6 summaries reconcile counts, handle NULLs, and omit missing metrics."""
    cfg = PipelineConfig()
    with spark_session(cfg) as spark:
        # Omit `total_amount` intentionally to verify optional-column safety.
        rows = [
            ("Manhattan", "Zone A", "Queens", "Zone Q", 8, "Monday", 2.0, 10.0, 1),
            ("Manhattan", "Zone A", "Queens", "Zone Q", 8, "Monday", 4.0, 20.0, 1),
            (None, "", "Brooklyn", "Zone B", 14, "Friday", 3.0, 15.0, 2),
        ]
        enriched_df = spark.createDataFrame(
            rows,
            [
                "pickup_borough",
                "pickup_zone",
                "dropoff_borough",
                "dropoff_zone",
                "pickup_hour",
                "pickup_day_of_week",
                "trip_distance",
                "trip_duration_minutes",
                "payment_type",
            ],
        )

        datasets, metadata = compute_all_dataframe_analytics(
            enriched_df, source_mode="official"
        )

        assert set(datasets.keys()) == {
            "pickup_zone_demand",
            "hourly_demand",
            "weekday_demand",
            "popular_routes",
            "borough_metrics",
            "payment_type_summary",
        }
        assert metadata["accepted_trip_rows"] == 3
        assert metadata["all_checks_passed"] is True
        assert metadata["omitted_borough_metrics"] == ["total_amount"]

        # Verify NULL/blank borough & zone labels became "Unknown".
        borough_rows = {
            r["pickup_borough"]: r["trip_count"]
            for r in datasets["borough_metrics"].collect()
        }
        assert borough_rows == {"Manhattan": 2, "Unknown": 1}

        # Verify official TLC payment labels in official mode.
        pt_rows = {
            r["payment_type_label"]: (r["trip_count"], r["trip_percentage"])
            for r in datasets["payment_type_summary"].collect()
        }
        assert pt_rows == {"Credit card": (2, 66.67), "Cash": (1, 33.33)}

        # Verify Parquet round-trip for one summary.
        out_dir = tmp_path / "popular_routes"
        write_parquet_dataset(datasets["popular_routes"], out_dir)
        assert read_parquet_safe(spark, out_dir).count() == 2
