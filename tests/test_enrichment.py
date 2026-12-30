"""Phase 5 tests for lookup validation, left joins, unmatched IDs, and row-count safety."""

from __future__ import annotations

from pathlib import Path

import pytest

from src.cleaning import write_parquet_dataset
from src.config import PipelineConfig
from src.enrichment import enrich_trips, read_parquet_safe, validate_zone_lookup
from src.spark_session import spark_session


def test_duplicate_lookup_key_raises_value_error() -> None:
    """Duplicate LocationID rows must stop enrichment to prevent row multiplication."""
    cfg = PipelineConfig()
    with spark_session(cfg) as spark:
        dup_lookup = spark.createDataFrame(
            [
                (1, "Manhattan", "Zone A", "Yellow Zone"),
                (1, "Manhattan", "Zone A Duplicate", "Yellow Zone"),
                (2, "Queens", "Zone B", "Boro Zone"),
            ],
            ["LocationID", "Borough", "Zone", "service_zone"],
        )
        with pytest.raises(ValueError, match="LocationID is not unique"):
            validate_zone_lookup(dup_lookup)


def test_enrichment_left_join_preserves_unmatched_and_optional_service_zone(
    tmp_path: Path,
) -> None:
    """Left joins preserve unmatched IDs, match row counts, and support missing service_zone."""
    cfg = PipelineConfig()
    with spark_session(cfg) as spark:
        trips_df = spark.createDataFrame(
            [
                (1, 2, 3.2),
                (2, 99, 5.1),   # unmatched drop-off ID 99
                (88, 1, 1.4),   # unmatched pickup ID 88
            ],
            ["PULocationID", "DOLocationID", "trip_distance"],
        )
        # Omit optional `service_zone` column to verify graceful handling.
        lookup_df = spark.createDataFrame(
            [
                (1, "Manhattan", "Zone A"),
                (2, "Queens", "Zone B"),
            ],
            ["LocationID", "Borough", "Zone"],
        )

        enriched_df, metrics = enrich_trips(trips_df, lookup_df)

        assert metrics["row_count_check"]["input_rows"] == 3
        assert metrics["row_count_check"]["enriched_rows"] == 3
        assert metrics["row_count_check"]["checks_passed"] is True
        assert metrics["lookup_validation"]["service_zone_present"] is False
        assert "pickup_service_zone" not in enriched_df.columns
        assert "dropoff_service_zone" not in enriched_df.columns
        assert metrics["unmatched_pickup"]["unmatched_rows"] == 1
        assert metrics["unmatched_pickup"]["top_unmatched_ids"] == {"88": 1}
        assert metrics["unmatched_dropoff"]["unmatched_rows"] == 1
        assert metrics["unmatched_dropoff"]["top_unmatched_ids"] == {"99": 1}

        out_dir = tmp_path / "enriched_trips"
        write_parquet_dataset(enriched_df, out_dir)
        round_trip = read_parquet_safe(spark, out_dir)
        assert round_trip.count() == 3
