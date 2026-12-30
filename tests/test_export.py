"""Phase 9 tests for bounded CSV/JSON exports, size comparison, and Parquet read-back."""

from __future__ import annotations

import csv
import json
from pathlib import Path

from src.cleaning import write_parquet_dataset
from src.config import PipelineConfig
from src.export import (
    compare_sample_csv_vs_parquet,
    verify_parquet_readback,
    write_bounded_json,
)
from src.spark_session import spark_session


def test_bounded_exports_size_comparison_and_readback(tmp_path: Path) -> None:
    """Verify bounded CSV/JSON exports, CSV-vs-Parquet comparison, and read-back."""
    cfg = PipelineConfig()
    with spark_session(cfg) as spark:
        rows = [(f"Manhattan", f"Zone {i}", float(i + 1), 15.0 + i) for i in range(10)]
        df = spark.createDataFrame(
            rows, ["pickup_borough", "pickup_zone", "trip_distance", "total_amount"]
        )

        csv_path = tmp_path / "sample.csv"
        comp = compare_sample_csv_vs_parquet(df, sample_rows=5, csv_output_path=csv_path)
        assert comp["sample_rows"] == 5
        assert comp["csv_bytes"] > 0
        assert comp["parquet_bytes"] > 0
        assert csv_path.exists()
        with csv_path.open("r", encoding="utf-8", newline="") as handle:
            csv_rows = list(csv.reader(handle))
        assert len(csv_rows) == 6  # header + 5 rows

        json_path = tmp_path / "sample.json"
        _, json_rows, json_bytes = write_bounded_json(df, json_path, max_rows=4)
        assert json_rows == 4
        assert json_bytes > 0
        loaded = json.loads(json_path.read_text(encoding="utf-8"))
        assert len(loaded) == 4

        pq_dir = tmp_path / "sample_pq"
        write_parquet_dataset(df, pq_dir)
        chk = verify_parquet_readback(spark, "sample_pq", pq_dir)
        assert chk["row_count"] == 10
        assert chk["column_count"] == 4
