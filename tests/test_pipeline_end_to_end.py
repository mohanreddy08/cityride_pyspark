"""Fast end-to-end pipeline test using a tiny fixture under ``tmp_path``."""

from __future__ import annotations

import json
from pathlib import Path

from src.config import PipelineConfig
from src.main import run_pipeline


def test_end_to_end_pipeline_tiny_fixture(tmp_path: Path) -> None:
    """Run all pipeline stages end-to-end without touching ``data/raw/``."""
    raw_dir = tmp_path / "data" / "raw"
    raw_dir.mkdir(parents=True)

    # 5 source rows: 1 duplicate, 1 invalid fare, 1 valid w/ unmatched DO ID 99, 2 valid.
    trip_csv = raw_dir / "synthetic_yellow_tripdata_raw_with_quality_issues.csv"
    trip_csv.write_text(
        "VendorID,tpep_pickup_datetime,tpep_dropoff_datetime,passenger_count,"
        "trip_distance,RatecodeID,store_and_fwd_flag,PULocationID,DOLocationID,"
        "payment_type,fare_amount,total_amount\n"
        "1,2025-03-01 08:00:00,2025-03-01 08:15:00,1,2.5,1,N,1,2,1,12.0,15.0\n"
        "1,2025-03-01 08:00:00,2025-03-01 08:15:00,1,2.5,1,N,1,2,1,12.0,15.0\n"
        "1,2025-03-01 17:00:00,2025-03-01 17:30:00,2,5.0,1,Y,2,1,2,20.0,22.5\n"
        "2,2025-03-02 09:00:00,2025-03-02 09:20:00,1,3.0,1,N,1,99,1,14.0,16.5\n"
        "2,2025-03-02 10:00:00,2025-03-02 10:10:00,1,1.0,1,N,1,2,1,-5.0,0.0\n",
        encoding="utf-8",
    )

    lookup_csv = raw_dir / "taxi_zone_lookup_synthetic.csv"
    lookup_csv.write_text(
        "LocationID,Borough,Zone,service_zone\n"
        "1,Manhattan,Zone M1,Yellow Zone\n"
        "2,Queens,Zone Q1,Yellow Zone\n",
        encoding="utf-8",
    )

    cfg = PipelineConfig(
        source_mode="synthetic_quality",
        project_root=tmp_path,
        data_raw_dir=raw_dir,
        data_processed_dir=tmp_path / "data" / "processed",
        data_curated_dir=tmp_path / "data" / "curated",
        output_csv_dir=tmp_path / "output" / "csv",
        output_json_dir=tmp_path / "output" / "json",
        output_reports_dir=tmp_path / "output" / "reports",
        logs_dir=tmp_path / "logs",
    )

    summary, report_path = run_pipeline(
        mode="synthetic_quality", config=cfg, sample_rows=10, show_output=False
    )

    assert report_path.exists()
    saved = json.loads(report_path.read_text(encoding="utf-8"))
    assert saved["reconciliation"] == {
        "input_rows": 5,
        "duplicate_rows_removed": 1,
        "deduplicated_rows": 4,
        "rejected_rows": 1,
        "accepted_rows": 3,
        "multi_reason_rows": 0,
        "checks_passed": True,
    }
    assert saved["unmatched_dropoff"]["unmatched_rows"] == 1
    assert saved["unmatched_dropoff"]["top_unmatched_ids"] == {"99": 1}
    assert saved["dataframe_analytics_checks_passed"] is True
    assert saved["sql_all_comparisons_matched"] is True
    assert saved["window_all_boroughs_restart_at_one"] is True
    assert saved["output_validation"]["all_outputs_valid"] is True
    assert summary["is_official_data"] is False
    assert "Synthetic-data demonstration" in summary["report_label"]
