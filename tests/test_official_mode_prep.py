"""Tests verifying official TLC mode isolation, schema variance, and filtering."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pytest

from src.config import PipelineConfig
from src.main import run_pipeline


def test_official_mode_output_folders_are_isolated() -> None:
    """Official mode writes under dedicated */official/ folders, never synthetic."""
    base = PipelineConfig(source_mode="synthetic_quality")
    official = base.with_mode_isolation(
        "official",
        official_trip_filename="yellow_tripdata_2025-01.parquet",
        official_zone_lookup_filename="taxi_zone_lookup.csv",
    )
    assert official.data_processed_dir == base.data_processed_dir / "official"
    assert official.data_curated_dir == base.data_curated_dir / "official"
    assert official.output_csv_dir == base.output_csv_dir / "official"
    assert official.output_json_dir == base.output_json_dir / "official"
    assert official.output_reports_dir == base.output_reports_dir / "official"
    # Calling again is idempotent (no official/official nesting).
    official_twice = official.with_mode_isolation("official")
    assert official_twice.data_curated_dir == official.data_curated_dir


def test_official_pre_2025_and_2025_parquet_schemas_and_year_month_filter(
    tmp_path: Path,
) -> None:
    """Handle both pre-2025 (no cbd_congestion_fee) and 2025+ TLC Parquet schemas."""
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    raw_dir = tmp_path / "data" / "raw"
    raw_dir.mkdir(parents=True)
    lookup_csv = raw_dir / "taxi_zone_lookup.csv"
    lookup_csv.write_text(
        "LocationID,Borough,Zone,service_zone\n"
        "132,Queens,JFK Airport,Airports\n"
        "161,Manhattan,Midtown Center,Yellow Zone\n",
        encoding="utf-8",
    )

    # Simulate a 2025-01 Parquet file including cbd_congestion_fee and an out-of-month row.
    pq_2025 = raw_dir / "yellow_tripdata_2025-01.parquet"
    table_2025 = pa.table(
        {
            "VendorID": pa.array([1, 2, 1], type=pa.int32()),
            "tpep_pickup_datetime": pa.array(
                [
                    datetime(2025, 1, 5, 8, 0, 0),
                    datetime(2025, 1, 5, 17, 0, 0),
                    datetime(2024, 12, 31, 23, 55, 0),  # out-of-month row
                ],
                type=pa.timestamp("us"),
            ),
            "tpep_dropoff_datetime": pa.array(
                [
                    datetime(2025, 1, 5, 8, 25, 0),
                    datetime(2025, 1, 5, 17, 35, 0),
                    datetime(2025, 1, 1, 0, 10, 0),
                ],
                type=pa.timestamp("us"),
            ),
            "passenger_count": pa.array([1.0, 2.0, 1.0], type=pa.float64()),
            "trip_distance": pa.array([4.2, 12.1, 3.0], type=pa.float64()),
            "PULocationID": pa.array([161, 132, 161], type=pa.int32()),
            "DOLocationID": pa.array([132, 161, 132], type=pa.int32()),
            "payment_type": pa.array([1, 0, 1], type=pa.int64()),  # 0 = Flex Fare trip
            "fare_amount": pa.array([18.0, 45.0, 15.0], type=pa.float64()),
            "total_amount": pa.array([25.25, 58.50, 20.00], type=pa.float64()),
            "Airport_fee": pa.array([0.0, 1.75, 0.0], type=pa.float64()),
            "cbd_congestion_fee": pa.array([0.75, 0.0, 0.0], type=pa.float64()),
        }
    )
    pq.write_table(table_2025, pq_2025)

    base_cfg = PipelineConfig(
        source_mode="official",
        project_root=tmp_path,
        data_raw_dir=raw_dir,
        data_processed_dir=tmp_path / "data" / "processed",
        data_curated_dir=tmp_path / "data" / "curated",
        output_csv_dir=tmp_path / "output" / "csv",
        output_json_dir=tmp_path / "output" / "json",
        output_reports_dir=tmp_path / "output" / "reports",
        logs_dir=tmp_path / "logs",
    )

    summary_2025, report_path = run_pipeline(
        mode="official",
        config=base_cfg,
        trip_file="yellow_tripdata_2025-01.parquet",
        zone_file="taxi_zone_lookup.csv",
        filter_year_month="2025-01",
        sample_rows=10,
        show_output=False,
    )

    assert "official" in report_path.parts
    assert summary_2025["is_official_data"] is True
    assert summary_2025["year_month"] == "2025-01"
    assert summary_2025["input_filtering_and_sampling"]["pre_filter_row_count"] == 3
    assert summary_2025["input_filtering_and_sampling"]["post_filter_row_count"] == 2
    assert summary_2025["reconciliation"]["accepted_rows"] == 2
    pt_labels = {
        row["payment_type_label"]
        for row in summary_2025["computed_metrics"]["payment_type_summary_all"]
    }
    assert pt_labels == {"Credit card", "Flex Fare trip"}
    assert summary_2025["output_validation"]["all_outputs_valid"] is True

    # Simulate a pre-2025 Parquet file WITHOUT cbd_congestion_fee and with lowercase airport_fee.
    pq_2024 = raw_dir / "yellow_tripdata_2024-06.parquet"
    table_2024 = pa.table(
        {
            "VendorID": pa.array([1], type=pa.int32()),
            "tpep_pickup_datetime": pa.array(
                [datetime(2024, 6, 10, 9, 0, 0)], type=pa.timestamp("us")
            ),
            "tpep_dropoff_datetime": pa.array(
                [datetime(2024, 6, 10, 9, 18, 0)], type=pa.timestamp("us")
            ),
            "passenger_count": pa.array([2.0], type=pa.float64()),
            "trip_distance": pa.array([2.8], type=pa.float64()),
            "PULocationID": pa.array([161], type=pa.int32()),
            "DOLocationID": pa.array([132], type=pa.int32()),
            "payment_type": pa.array([2], type=pa.int64()),
            "fare_amount": pa.array([14.0], type=pa.float64()),
            "total_amount": pa.array([18.5], type=pa.float64()),
            "airport_fee": pa.array([0.0], type=pa.float64()),
        }
    )
    pq.write_table(table_2024, pq_2024)

    summary_2024, _ = run_pipeline(
        mode="official",
        config=base_cfg,
        trip_file="yellow_tripdata_2024-06.parquet",
        zone_file="taxi_zone_lookup.csv",
        sample_rows=10,
        show_output=False,
    )
    assert summary_2024["year_month"] == "2024-06"
    assert summary_2024["reconciliation"]["accepted_rows"] == 1
    assert summary_2024["sql_all_comparisons_matched"] is True
