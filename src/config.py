"""Centralized configuration for the CITYRIDE PySpark pipeline.

All file paths are constructed relative to ``PROJECT_ROOT`` using ``pathlib``
so the project runs reproducibly without hard-coded user-specific paths.
Source selection, Spark settings, shuffle partitions, and preview sizes can be
adjusted here or overridden via ``CITYRIDE_*`` environment variables.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import os
from pathlib import Path
from typing import Literal

PROJECT_ROOT: Path = Path(__file__).resolve().parent.parent

SourceMode = Literal["synthetic_clean", "synthetic_quality", "official"]
FileFormat = Literal["csv", "parquet"]

VALID_SOURCE_MODES: tuple[SourceMode, ...] = (
    "synthetic_clean",
    "synthetic_quality",
    "official",
)


@dataclass(frozen=True)
class SourceConfig:
    """Input dataset paths and file formats for a selected source mode."""

    mode: SourceMode
    trip_path: Path
    trip_format: FileFormat
    zone_lookup_path: Path
    zone_lookup_format: FileFormat = "csv"


@dataclass(frozen=True)
class PipelineConfig:
    """Single configuration object shared across all pipeline modules."""

    # Source selection
    source_mode: SourceMode = "synthetic_clean"

    # Official NYC TLC filenames (placed under data/raw/ in later phases)
    official_trip_filename: str = "yellow_tripdata_2025-01.parquet"
    official_zone_lookup_filename: str = "taxi_zone_lookup.csv"

    # Spark local-mode settings
    app_name: str = "CityRideAnalytics"
    spark_master: str = "local[2]"
    shuffle_partitions: int = 4
    spark_ui_enabled: bool = True
    spark_ui_port: str = "4040"
    spark_log_level: str = "WARN"

    # Bounded preview / logging limits (never collect full trip datasets)
    preview_limit: int = 20

    # Project validation rules (configurable; not a universal TLC guarantee)
    min_passenger_count: int = 1
    max_passenger_count: int = 6

    # Project-relative base directories
    project_root: Path = PROJECT_ROOT
    data_raw_dir: Path = field(default_factory=lambda: PROJECT_ROOT / "data" / "raw")
    data_processed_dir: Path = field(
        default_factory=lambda: PROJECT_ROOT / "data" / "processed"
    )
    data_curated_dir: Path = field(
        default_factory=lambda: PROJECT_ROOT / "data" / "curated"
    )
    output_csv_dir: Path = field(default_factory=lambda: PROJECT_ROOT / "output" / "csv")
    output_json_dir: Path = field(
        default_factory=lambda: PROJECT_ROOT / "output" / "json"
    )
    output_reports_dir: Path = field(
        default_factory=lambda: PROJECT_ROOT / "output" / "reports"
    )
    logs_dir: Path = field(default_factory=lambda: PROJECT_ROOT / "logs")

    @property
    def is_official(self) -> bool:
        """Return True when configured for official NYC TLC mode."""
        return self.source_mode == "official"

    def _mode_subdir(self, base_dir: Path, mode: SourceMode | str | None = None) -> Path:
        """Keep official outputs completely separate from synthetic folders."""
        selected = mode if mode is not None else self.source_mode
        return base_dir / "official" if selected == "official" else base_dir

    def processed_dir_for(self, mode: SourceMode | str | None = None) -> Path:
        return self._mode_subdir(self.data_processed_dir, mode)

    def curated_dir_for(self, mode: SourceMode | str | None = None) -> Path:
        return self._mode_subdir(self.data_curated_dir, mode)

    def output_csv_dir_for(self, mode: SourceMode | str | None = None) -> Path:
        return self._mode_subdir(self.output_csv_dir, mode)

    def output_json_dir_for(self, mode: SourceMode | str | None = None) -> Path:
        return self._mode_subdir(self.output_json_dir, mode)

    def output_reports_dir_for(self, mode: SourceMode | str | None = None) -> Path:
        return self._mode_subdir(self.output_reports_dir, mode)

    def with_mode_isolation(
        self,
        mode: SourceMode | str,
        official_trip_filename: str | None = None,
        official_zone_lookup_filename: str | None = None,
    ) -> "PipelineConfig":
        """Return a derived config whose output folders are isolated for official runs."""
        from dataclasses import replace

        trip_file = (
            official_trip_filename
            if official_trip_filename is not None
            else self.official_trip_filename
        )
        zone_file = (
            official_zone_lookup_filename
            if official_zone_lookup_filename is not None
            else self.official_zone_lookup_filename
        )

        # Validate mode early.
        if mode not in VALID_SOURCE_MODES:
            raise ValueError(
                f"Unsupported source_mode {mode!r}. "
                f"Expected one of: {', '.join(VALID_SOURCE_MODES)}."
            )

        if mode == "official":
            return replace(
                self,
                source_mode="official",
                official_trip_filename=trip_file,
                official_zone_lookup_filename=zone_file,
                data_processed_dir=self.data_processed_dir / "official"
                if self.data_processed_dir.name != "official"
                else self.data_processed_dir,
                data_curated_dir=self.data_curated_dir / "official"
                if self.data_curated_dir.name != "official"
                else self.data_curated_dir,
                output_csv_dir=self.output_csv_dir / "official"
                if self.output_csv_dir.name != "official"
                else self.output_csv_dir,
                output_json_dir=self.output_json_dir / "official"
                if self.output_json_dir.name != "official"
                else self.output_json_dir,
                output_reports_dir=self.output_reports_dir / "official"
                if self.output_reports_dir.name != "official"
                else self.output_reports_dir,
            )

        return replace(
            self,
            source_mode=mode,  # type: ignore[arg-type]
            official_trip_filename=trip_file,
            official_zone_lookup_filename=zone_file,
        )

    @property
    def processed_paths(self) -> dict[str, Path]:
        """Output directories for the processed layer."""
        return {
            "cleaned_trips": self.data_processed_dir / "cleaned_trips",
            "enriched_trips": self.data_processed_dir / "enriched_trips",
            "quarantine": self.data_processed_dir / "quarantine",
            "duplicates": self.data_processed_dir / "duplicates",
        }

    @property
    def curated_paths(self) -> dict[str, Path]:
        """Output directories for the curated analytical layer."""
        return {
            "pickup_zone_demand": self.data_curated_dir / "pickup_zone_demand",
            "hourly_demand": self.data_curated_dir / "hourly_demand",
            "weekday_demand": self.data_curated_dir / "weekday_demand",
            "popular_routes": self.data_curated_dir / "popular_routes",
            "borough_metrics": self.data_curated_dir / "borough_metrics",
            "payment_type_summary": self.data_curated_dir / "payment_type_summary",
            "zone_rankings": self.data_curated_dir / "zone_rankings",
        }

    def get_source_config(self, mode: SourceMode | str | None = None) -> SourceConfig:
        """Resolve trip and zone lookup paths/formats for the chosen source mode."""
        selected = mode if mode is not None else self.source_mode
        if selected == "synthetic_clean":
            return SourceConfig(
                mode="synthetic_clean",
                trip_path=self.data_raw_dir / "synthetic_yellow_tripdata_clean.csv",
                trip_format="csv",
                zone_lookup_path=self.data_raw_dir / "taxi_zone_lookup_synthetic.csv",
                zone_lookup_format="csv",
            )
        if selected == "synthetic_quality":
            return SourceConfig(
                mode="synthetic_quality",
                trip_path=(
                    self.data_raw_dir
                    / "synthetic_yellow_tripdata_raw_with_quality_issues.csv"
                ),
                trip_format="csv",
                zone_lookup_path=self.data_raw_dir / "taxi_zone_lookup_synthetic.csv",
                zone_lookup_format="csv",
            )
        if selected == "official":
            return SourceConfig(
                mode="official",
                trip_path=self.data_raw_dir / self.official_trip_filename,
                trip_format="parquet",
                zone_lookup_path=self.data_raw_dir / self.official_zone_lookup_filename,
                zone_lookup_format="csv",
            )
        raise ValueError(
            f"Unsupported source_mode {selected!r}. "
            f"Expected one of: {', '.join(VALID_SOURCE_MODES)}."
        )


def load_config() -> PipelineConfig:
    """Build a ``PipelineConfig`` with optional ``CITYRIDE_*`` env overrides."""
    raw_mode = os.getenv("CITYRIDE_SOURCE_MODE", "synthetic_clean").strip()
    if raw_mode not in VALID_SOURCE_MODES:
        raise ValueError(
            f"Invalid CITYRIDE_SOURCE_MODE={raw_mode!r}. "
            f"Expected one of: {', '.join(VALID_SOURCE_MODES)}."
        )

    raw_partitions = os.getenv("CITYRIDE_SHUFFLE_PARTITIONS", "4").strip()
    raw_preview = os.getenv("CITYRIDE_PREVIEW_LIMIT", "20").strip()
    raw_min_pax = os.getenv("CITYRIDE_MIN_PASSENGERS", "1").strip()
    raw_max_pax = os.getenv("CITYRIDE_MAX_PASSENGERS", "6").strip()
    raw_ui_enabled = os.getenv("CITYRIDE_SPARK_UI_ENABLED", "true").strip().lower()

    try:
        shuffle_partitions = int(raw_partitions)
    except ValueError as exc:
        raise ValueError(
            f"CITYRIDE_SHUFFLE_PARTITIONS must be an integer, got {raw_partitions!r}."
        ) from exc
    if shuffle_partitions < 1:
        raise ValueError(
            f"CITYRIDE_SHUFFLE_PARTITIONS must be >= 1, got {shuffle_partitions}."
        )

    try:
        preview_limit = int(raw_preview)
    except ValueError as exc:
        raise ValueError(
            f"CITYRIDE_PREVIEW_LIMIT must be an integer, got {raw_preview!r}."
        ) from exc
    if preview_limit < 1:
        raise ValueError(
            f"CITYRIDE_PREVIEW_LIMIT must be >= 1, got {preview_limit}."
        )

    try:
        min_passenger_count = int(raw_min_pax)
        max_passenger_count = int(raw_max_pax)
    except ValueError as exc:
        raise ValueError(
            "CITYRIDE_MIN_PASSENGERS and CITYRIDE_MAX_PASSENGERS must be integers, "
            f"got {raw_min_pax!r} and {raw_max_pax!r}."
        ) from exc
    if min_passenger_count < 0 or max_passenger_count < min_passenger_count:
        raise ValueError(
            "Invalid passenger count range: "
            f"[{min_passenger_count}, {max_passenger_count}]."
        )

    return PipelineConfig(
        source_mode=raw_mode,  # type: ignore[arg-type]
        official_trip_filename=os.getenv(
            "CITYRIDE_OFFICIAL_TRIP_FILE", "yellow_tripdata_2025-01.parquet"
        ).strip(),
        official_zone_lookup_filename=os.getenv(
            "CITYRIDE_OFFICIAL_ZONE_FILE", "taxi_zone_lookup.csv"
        ).strip(),
        spark_master=os.getenv("CITYRIDE_SPARK_MASTER", "local[2]").strip(),
        shuffle_partitions=shuffle_partitions,
        spark_ui_enabled=raw_ui_enabled in {"1", "true", "yes", "on"},
        spark_ui_port=os.getenv("CITYRIDE_SPARK_UI_PORT", "4040").strip(),
        preview_limit=preview_limit,
        min_passenger_count=min_passenger_count,
        max_passenger_count=max_passenger_count,
    )


def format_relative_path(path: Path, root: Path = PROJECT_ROOT) -> str:
    """Display a path relative to the project root when possible."""
    try:
        return path.resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        return path.as_posix()


DEFAULT_CONFIG: PipelineConfig = PipelineConfig()
