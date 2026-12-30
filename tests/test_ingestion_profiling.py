"""Phase 3 tests for ingestion, schema profiling, and RDD fundamentals."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.config import PipelineConfig, SourceConfig
from src.ingestion import load_trip_data, load_zone_lookup
from src.profiling import (
    build_profiling_report,
    run_rdd_fundamentals_demo,
    write_profiling_report,
)
from src.spark_session import spark_session


def test_missing_input_raises_friendly_error() -> None:
    """Missing trip files raise FileNotFoundError with a clear message."""
    cfg = PipelineConfig()
    missing_source = SourceConfig(
        mode="official",
        trip_path=cfg.data_raw_dir / "does_not_exist.parquet",
        trip_format="parquet",
        zone_lookup_path=cfg.data_raw_dir / "taxi_zone_lookup_synthetic.csv",
        zone_lookup_format="csv",
    )
    with spark_session(cfg) as spark:
        with pytest.raises(FileNotFoundError, match="Trip data input not found"):
            load_trip_data(spark, missing_source)


def test_wrong_format_extension_raises_value_error(tmp_path: Path) -> None:
    """Format mismatch between configured format and extension raises ValueError."""
    bad_file = tmp_path / "trips.txt"
    bad_file.write_text("a,b\n1,2\n", encoding="utf-8")
    source = SourceConfig(
        mode="synthetic_clean",
        trip_path=bad_file,
        trip_format="csv",
        zone_lookup_path=tmp_path / "zones.csv",
        zone_lookup_format="csv",
    )
    cfg = PipelineConfig()
    with spark_session(cfg) as spark:
        with pytest.raises(ValueError, match="expected a '.csv' file"):
            load_trip_data(spark, source)


def test_parquet_ingestion_and_profiling_report(tmp_path: Path) -> None:
    """Verify Parquet trip ingestion works cleanly even with optional columns missing.

    Creates the fixture Parquet file with PyArrow so this test verifies Spark
    Parquet *reading* independently of Windows ``winutils.exe``/``HADOOP_HOME``
    setup required by Spark's local Hadoop file writer.
    """
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    cfg = PipelineConfig(preview_limit=5)
    zone_csv = tmp_path / "taxi_zone_lookup.csv"
    zone_csv.write_text(
        "LocationID,Borough,Zone,service_zone\n"
        "1,Manhattan,Zone A,Yellow Zone\n"
        "2,Queens,Zone B,Boro Zone\n",
        encoding="utf-8",
    )
    parquet_path = tmp_path / "sample_trips.parquet"

    # Simulate an older official TLC Parquet file missing optional columns
    # (no congestion_surcharge, Airport_fee, or cbd_congestion_fee).
    table = pa.table(
        {
            "VendorID": pa.array([1, 2], type=pa.int32()),
            "PULocationID": pa.array([2, 1], type=pa.int32()),
            "DOLocationID": pa.array([1, 2], type=pa.int32()),
            "passenger_count": pa.array([2, 1], type=pa.int32()),
            "trip_distance": pa.array([3.5, None], type=pa.float64()),
            "total_amount": pa.array([18.0, 12.5], type=pa.float64()),
            "payment_type": pa.array([1, 2], type=pa.int32()),
        }
    )
    pq.write_table(table, parquet_path)

    with spark_session(cfg) as spark:
        source = SourceConfig(
            mode="official",
            trip_path=parquet_path,
            trip_format="parquet",
            zone_lookup_path=zone_csv,
            zone_lookup_format="csv",
        )
        trips_df = load_trip_data(spark, source)
        zones_df = load_zone_lookup(spark, source)

        report = build_profiling_report(
            spark=spark,
            trips_df=trips_df,
            zones_df=zones_df,
            source=source,
            config=cfg,
            show_output=False,
        )

        assert report["source_mode"] == "official"
        assert report["trips_profile"]["row_count"] == 2
        assert report["trips_profile"]["null_or_blank_counts"]["trip_distance"] == 1
        assert report["trips_profile"]["optional_columns_present"]["cbd_congestion_fee"] is False
        assert report["zone_lookup_profile"]["row_count"] == 2

        rdd_result = run_rdd_fundamentals_demo(spark)
        assert rdd_result["sample_input_count"] == 5
        assert rdd_result["long_trip_count"] == 4
        assert len(rdd_result["mapped_preview"]) == 4

        out_path = write_profiling_report(report, tmp_path / "reports", "official")
        assert out_path.exists()
        saved = json.loads(out_path.read_text(encoding="utf-8"))
        assert saved["trips_profile"]["row_count"] == 2
