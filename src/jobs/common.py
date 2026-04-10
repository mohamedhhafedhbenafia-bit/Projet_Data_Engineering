from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession


def ensure_java_home() -> None:
    preferred_java_home = Path(r"C:\Program Files\Java\jdk-17")
    if preferred_java_home.exists():
        os.environ["JAVA_HOME"] = str(preferred_java_home)
        current_path = os.environ.get("PATH", "")
        java_bin = str(preferred_java_home / "bin")
        if java_bin not in current_path:
            os.environ["PATH"] = java_bin + os.pathsep + current_path


def ensure_hadoop_home() -> None:
    hadoop_home = (Path.cwd() / "hadoop").resolve()
    winutils = hadoop_home / "bin" / "winutils.exe"
    if winutils.exists():
        os.environ["HADOOP_HOME"] = str(hadoop_home)
        os.environ["hadoop.home.dir"] = str(hadoop_home)
        current_path = os.environ.get("PATH", "")
        hadoop_bin = str((hadoop_home / "bin").resolve())
        if hadoop_bin not in current_path:
            os.environ["PATH"] = hadoop_bin + os.pathsep + current_path


def resolve_path(base_dir: Path, value: str) -> Path:
    path = Path(value)
    return path if path.is_absolute() else (base_dir / path).resolve()


def load_config(config_path: str) -> tuple[dict[str, Any], Path]:
    config_file = Path(config_path).resolve()
    with config_file.open("r", encoding="utf-8") as handle:
        config = yaml.safe_load(handle)
    return config, config_file.parent.parent


def setup_logger(log_dir: str | Path, job_name: str) -> logging.Logger:
    log_dir = Path(log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger(job_name)
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    file_handler = logging.FileHandler(log_dir / f"{job_name}_{timestamp}.txt", encoding="utf-8")
    file_handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(logging.Formatter("%(levelname)s | %(message)s"))

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)
    return logger


def build_spark(app_name: str) -> SparkSession:
    ensure_java_home()
    ensure_hadoop_home()
    warehouse_dir = Path.cwd() / "spark-warehouse"
    warehouse_dir.mkdir(parents=True, exist_ok=True)
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.sql.warehouse.dir", str(warehouse_dir.resolve()))
        .getOrCreate()
    )


def add_common_args(parser: argparse.ArgumentParser) -> argparse.ArgumentParser:
    parser.add_argument("--config", required=True, help="Path to YAML config file.")
    parser.add_argument(
        "--ingestion-date",
        default=datetime.now().strftime("%Y-%m-%d"),
        help="Ingestion date used for year/month/day partitions.",
    )
    return parser
