"""Phase 4 tests for timestamp parsing, deduplication, quarantine, and Parquet output."""

from __future__ import annotations

from pathlib import Path

from src.cleaning import clean_trips, write_parquet_dataset
from src.config import PipelineConfig
from src.spark_session import spark_session


def test_cleaning_rules_duplicates_and_multi_reason_reconciliation(
    tmp_path: Path,
) -> None:
    """Verify exact dedup, multi-reason quarantine, derived fields, and Parquet round-trip."""
    cfg = PipelineConfig(min_passenger_count=1, max_passenger_count=6)
    with spark_session(cfg) as spark:
        raw_rows = [
            # Valid row (appears twice -> 1 accepted, 1 exact duplicate removed)
            ("2025-03-01 08:00:00", "2025-03-01 08:15:00", "1", "2.5", "10.0", "1", "2"),
            ("2025-03-01 08:00:00", "2025-03-01 08:15:00", "1", "2.5", "10.0", "1", "2"),
            # Bad timestamp + negative fare + invalid distance (1 row, 3 reasons!)
            ("not-a-date", "2025-03-01 09:00:00", "2", "-1.0", "-5.0", "1", "3"),
            # Dropoff before pickup
            ("2025-03-01 10:00:00", "2025-03-01 09:50:00", "1", "1.2", "8.0", "3", "4"),
            # Passenger count outside configured 1-6 rule
            ("2025-03-01 11:00:00", "2025-03-01 11:20:00", "8", "3.0", "14.0", "4", "5"),
            # Blank/non-numeric Location IDs
            ("2025-03-01 12:00:00", "2025-03-01 12:10:00", "1", "1.5", "9.0", "", "abc"),
            # Fractional passenger count should be quarantined
            ("2025-03-01 13:00:00", "2025-03-01 13:10:00", "1.5", "1.5", "9.0", "1", "2"),
        ]
        # Notice optional columns like congestion_surcharge / cbd_congestion_fee omitted!
        raw_df = spark.createDataFrame(
            raw_rows,
            [
                "tpep_pickup_datetime",
                "tpep_dropoff_datetime",
                "passenger_count",
                "trip_distance",
                "fare_amount",
                "PULocationID",
                "DOLocationID",
            ],
        )

        accepted_df, quarantine_df, duplicates_df, metrics = clean_trips(raw_df, cfg)
        rec = metrics["reconciliation"]

        assert rec["input_rows"] == 7
        assert rec["duplicate_rows_removed"] == 1
        assert rec["deduplicated_rows"] == 6
        assert rec["accepted_rows"] == 1
        assert rec["rejected_rows"] == 5
        assert rec["multi_reason_rows"] == 2  # bad-ts/dist/fare row + blank/abc loc row
        assert rec["checks_passed"] is True
        assert metrics["sum_of_reason_counts"] > rec["rejected_rows"]
        assert metrics["optional_columns_present"]["cbd_congestion_fee"] is False

        # Check derived features on accepted row.
        for col_name in (
            "pickup_date",
            "pickup_hour",
            "pickup_day_of_week",
            "trip_duration_minutes",
        ):
            assert col_name in accepted_df.columns
        accepted_row = accepted_df.first()
        assert accepted_row is not None
        assert accepted_row["pickup_hour"] == 8
        assert accepted_row["pickup_day_of_week"] == "Saturday"
        assert accepted_row["trip_duration_minutes"] == 15.0

        # Verify Parquet write + Spark read-back for accepted, quarantine, duplicates.
        cleaned_dir = tmp_path / "cleaned_trips"
        quar_dir = tmp_path / "quarantine"
        dups_dir = tmp_path / "duplicates"
        w_clean = write_parquet_dataset(accepted_df, cleaned_dir)
        w_quar = write_parquet_dataset(quarantine_df, quar_dir)
        w_dups = write_parquet_dataset(duplicates_df, dups_dir)

        # On Windows without hadoop.dll/winutils.exe, Spark's directory listing
        # calls NativeIO$Windows.access0 and fails, whereas reading an explicit
        # .parquet file works directly in Spark.
        def _parquet_target(folder: Path, writer_used: str) -> str:
            if writer_used == "pyarrow_streaming_fallback":
                return str(folder / "part-00000.parquet")
            return str(folder)

        assert spark.read.parquet(_parquet_target(cleaned_dir, w_clean)).count() == 1
        assert spark.read.parquet(_parquet_target(quar_dir, w_quar)).count() == 5
        assert spark.read.parquet(_parquet_target(dups_dir, w_dups)).count() == 1
