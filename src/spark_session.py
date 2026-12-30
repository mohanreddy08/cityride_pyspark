"""SparkSession lifecycle management and local environment diagnostics.

Provides:
- ``check_environment()`` to inspect Python, Java, ``JAVA_HOME``, and PySpark.
- ``create_spark_session()`` / ``spark_session()`` to start and safely stop a
  single local-mode ``SparkSession`` named ``CityRideAnalytics``.
- A runnable CLI check via ``python -m src.spark_session``.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
import logging
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
from typing import Any

from pyspark.sql import SparkSession, functions as F

from src.config import PipelineConfig, load_config

LOGGER = logging.getLogger("cityride.spark")

_JAVA_VERSION_RE = re.compile(r'version\s+"([^"]+)"')


def configure_logging(level: int = logging.INFO) -> None:
    """Configure readable console logging once per process."""
    if not logging.getLogger().handlers:
        logging.basicConfig(
            level=level,
            format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )


def _probe_java_executable(executable: str) -> str:
    """Run ``<executable> -version`` and return the first version line."""
    try:
        result = subprocess.run(
            [executable, "-version"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except FileNotFoundError:
        return "NOT FOUND"
    except OSError as exc:
        return f"ERROR: {exc}"
    except subprocess.TimeoutExpired:
        return "TIMEOUT"

    combined = f"{result.stderr}\n{result.stdout}".strip()
    if not combined:
        return f"EXIT {result.returncode} (no output)"
    return combined.splitlines()[0].strip()


def _extract_java_major(version_line: str) -> int | None:
    """Extract the major JDK version (e.g. 17 or 21) from ``java -version``."""
    match = _JAVA_VERSION_RE.search(version_line)
    if not match:
        return None
    parts = match.group(1).split(".")
    if parts[0] == "1" and len(parts) > 1 and parts[1].isdigit():
        return int(parts[1])
    return int(parts[0]) if parts[0].isdigit() else None


def check_environment() -> dict[str, Any]:
    """Collect Python, Java, environment variable, and PySpark details."""
    import py4j
    import pyspark

    java_on_path = _probe_java_executable("java")
    java_home = os.environ.get("JAVA_HOME")
    java_home_exe = (
        Path(java_home) / "bin" / ("java.exe" if os.name == "nt" else "java")
        if java_home
        else None
    )
    java_home_version = (
        _probe_java_executable(str(java_home_exe))
        if java_home_exe and java_home_exe.exists()
        else ("MISSING EXECUTABLE" if java_home else "UNSET")
    )

    warnings: list[str] = []
    if sys.version_info[:2] != (3, 12):
        warnings.append(
            f"Python {sys.version_info.major}.{sys.version_info.minor} detected "
            "(proposed baseline is Python 3.12)."
        )

    path_major = _extract_java_major(java_on_path)
    home_major = _extract_java_major(java_home_version)
    if not java_home:
        warnings.append(
            "JAVA_HOME is unset; PySpark will rely on `java` from PATH."
        )
    elif java_home_version == "MISSING EXECUTABLE":
        warnings.append(
            f"JAVA_HOME={java_home!r} does not contain bin/java."
        )
    elif path_major is not None and home_major is not None and path_major != home_major:
        warnings.append(
            f"JAVA_HOME points to JDK {home_major} ({java_home}), while `java` on "
            f"PATH resolves to JDK {path_major}."
        )

    if home_major is not None and home_major < 17:
        warnings.append(
            f"PySpark 4.x requires Java 17 or 21; JAVA_HOME reports JDK {home_major}."
        )

    return {
        "os": platform.platform(),
        "python_version": platform.python_version(),
        "python_executable": sys.executable,
        "java_on_path": java_on_path,
        "java_home": java_home or "(unset)",
        "java_home_version": java_home_version,
        "spark_home": os.environ.get("SPARK_HOME") or "(unset)",
        "hadoop_home": os.environ.get("HADOOP_HOME") or "(unset)",
        "pyspark_python": os.environ.get("PYSPARK_PYTHON") or "(unset)",
        "pyspark_version": pyspark.__version__,
        "py4j_version": py4j.__version__,
        "warnings": warnings,
    }


def log_environment_report(report: dict[str, Any]) -> None:
    """Log the environment check report cleanly without modifying settings."""
    LOGGER.info("OS                 : %s", report["os"])
    LOGGER.info(
        "Python             : %s (%s)",
        report["python_version"],
        report["python_executable"],
    )
    LOGGER.info("java (on PATH)     : %s", report["java_on_path"])
    LOGGER.info(
        "JAVA_HOME          : %s [%s]",
        report["java_home"],
        report["java_home_version"],
    )
    LOGGER.info("SPARK_HOME         : %s", report["spark_home"])
    LOGGER.info("HADOOP_HOME        : %s", report["hadoop_home"])
    LOGGER.info("PYSPARK_PYTHON     : %s", report["pyspark_python"])
    LOGGER.info("PySpark / Py4J     : %s / %s", report["pyspark_version"], report["py4j_version"])
    for warning in report["warnings"]:
        LOGGER.warning("Environment note   : %s", warning)


def _format_startup_troubleshooting(exc: Exception) -> str:
    """Provide actionable Windows troubleshooting hints on Spark startup error."""
    return (
        f"Failed to start SparkSession: {exc}\n"
        "Troubleshooting checklist (no system settings were changed):\n"
        "  1. Verify Java 17 or Java 21 is available and JAVA_HOME matches it.\n"
        "     PowerShell (current session only):\n"
        '       $env:JAVA_HOME = "C:\\Program Files\\Java\\jdk-21.0.11"\n'
        "  2. Ensure the active Python interpreter matches the Spark worker:\n"
        "       $env:PYSPARK_PYTHON = (Get-Command python).Source\n"
        "  3. Check that local port 4040 (or CITYRIDE_SPARK_UI_PORT) is not blocked.\n"
        "  4. Run `python -m src.spark_session` to inspect full environment details."
    )


def create_spark_session(config: PipelineConfig | None = None) -> SparkSession:
    """Create and configure a local-mode ``SparkSession`` for CITYRIDE."""
    configure_logging()
    cfg = config if config is not None else load_config()

    LOGGER.info(
        "Starting SparkSession app=%r master=%r shuffle_partitions=%d",
        cfg.app_name,
        cfg.spark_master,
        cfg.shuffle_partitions,
    )

    # Process-local only (does NOT modify Windows system environment variables).
    # Without PYSPARK_PYTHON in the process env, PySpark on Windows defaults to
    # `python3`, which can trigger the Microsoft Store stub instead of the
    # active interpreter / virtual environment.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = (
        SparkSession.builder.appName(cfg.app_name)
        .master(cfg.spark_master)
        .config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
        .config("spark.ui.enabled", "true" if cfg.spark_ui_enabled else "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.pyspark.python", os.environ["PYSPARK_PYTHON"])
        .config("spark.pyspark.driver.python", os.environ["PYSPARK_DRIVER_PYTHON"])
    )
    if cfg.spark_ui_enabled and cfg.spark_ui_port:
        builder = builder.config("spark.ui.port", cfg.spark_ui_port)

    try:
        spark = builder.getOrCreate()
    except Exception as exc:
        LOGGER.error("%s", _format_startup_troubleshooting(exc))
        raise

    spark.sparkContext.setLogLevel(cfg.spark_log_level)

    ui_url = spark.sparkContext.uiWebUrl
    if ui_url:
        LOGGER.info(
            "Spark UI URL       : %s (available only while this SparkSession is active)",
            ui_url,
        )
    else:
        LOGGER.info("Spark UI URL       : disabled or unavailable")

    return spark


def stop_spark_session(spark: SparkSession | None) -> None:
    """Safely stop an active ``SparkSession``."""
    if spark is None:
        return
    try:
        LOGGER.info("Stopping SparkSession app=%r", spark.sparkContext.appName)
        spark.stop()
        LOGGER.info("SparkSession stopped (Spark UI is no longer available).")
    except Exception as exc:  # pragma: no cover - defensive cleanup logging
        LOGGER.warning("Error while stopping SparkSession: %s", exc)


@contextmanager
def spark_session(config: PipelineConfig | None = None) -> Iterator[SparkSession]:
    """Context manager guaranteeing ``spark.stop()`` runs in a ``finally`` block."""
    spark: SparkSession | None = None
    try:
        spark = create_spark_session(config)
        yield spark
    finally:
        stop_spark_session(spark)


def run_environment_check(config: PipelineConfig | None = None) -> int:
    """Verify imports, log environment details, and run a minimal Spark check."""
    configure_logging()
    cfg = config if config is not None else load_config()
    report = check_environment()
    log_environment_report(report)

    with spark_session(cfg) as spark:
        LOGGER.info("Spark version      : %s", spark.version)
        LOGGER.info("Spark master       : %s", spark.sparkContext.master)
        LOGGER.info("Shuffle partitions : %s", spark.conf.get("spark.sql.shuffle.partitions"))
        sample_df = spark.createDataFrame(
            [
                ("Manhattan", 2.5, 14.0),
                ("Manhattan", 1.2, 9.5),
                ("Queens", 8.4, 34.0),
                ("Brooklyn", 4.1, 19.5),
            ],
            ["borough", "trip_distance", "total_amount"],
        )
        row_count = sample_df.count()
        summary_df = (
            sample_df.filter(F.col("trip_distance") > 2.0)
            .groupBy("borough")
            .agg(
                F.count("*").alias("trip_count"),
                F.round(F.avg("total_amount"), 2).alias("avg_total_amount"),
            )
            .orderBy("borough")
        )
        LOGGER.info("Smoke DataFrame row count: %d", row_count)
        summary_df.show(cfg.preview_limit, truncate=False)
    return 0


if __name__ == "__main__":
    raise SystemExit(run_environment_check())
