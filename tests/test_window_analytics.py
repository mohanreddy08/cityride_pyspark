"""Phase 8 tests for window function rankings and tie handling."""

from __future__ import annotations

from pathlib import Path

from src.cleaning import write_parquet_dataset
from src.config import PipelineConfig
from src.enrichment import read_parquet_safe
from src.spark_session import spark_session
from src.window_analytics import compute_zone_rankings, run_tie_ranking_demo


def test_window_rankings_restart_per_borough_and_handle_ties(
    tmp_path: Path,
) -> None:
    """Verify ranks restart at 1 in each borough and rank/dense_rank differ on ties."""
    cfg = PipelineConfig()
    with spark_session(cfg) as spark:
        demand_df = spark.createDataFrame(
            [
                ("Manhattan", "Zone M1", 100),
                ("Manhattan", "Zone M2", 100),
                ("Manhattan", "Zone M3", 80),
                ("Queens", "Zone Q1", 60),
                ("Queens", "Zone Q2", 40),
            ],
            ["pickup_borough", "pickup_zone", "trip_count"],
        )

        rankings_df, checks = compute_zone_rankings(demand_df)
        assert checks["all_boroughs_restart_at_one"] is True
        assert checks["borough_count"] == 2
        assert checks["total_trip_count"] == 380

        rows = {
            (r["pickup_borough"], r["pickup_zone"]): (
                r["rank"],
                r["dense_rank"],
                r["row_number"],
            )
            for r in rankings_df.collect()
        }
        assert rows[("Manhattan", "Zone M1")] == (1, 1, 1)
        assert rows[("Manhattan", "Zone M2")] == (1, 1, 2)
        # After a tie at rank 1: rank skips to 3, dense_rank continues at 2!
        assert rows[("Manhattan", "Zone M3")] == (3, 2, 3)
        # Ranks restart cleanly at 1 for Queens.
        assert rows[("Queens", "Zone Q1")] == (1, 1, 1)
        assert rows[("Queens", "Zone Q2")] == (2, 2, 2)

        demo = run_tie_ranking_demo(spark)
        assert [d["rank"] for d in demo] == [1, 1, 3, 4]
        assert [d["dense_rank"] for d in demo] == [1, 1, 2, 3]
        assert [d["row_number"] for d in demo] == [1, 2, 3, 4]

        out_dir = tmp_path / "zone_rankings"
        write_parquet_dataset(rankings_df, out_dir)
        assert read_parquet_safe(spark, out_dir).count() == 5
