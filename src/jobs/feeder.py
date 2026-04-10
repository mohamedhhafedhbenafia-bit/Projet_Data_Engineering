from __future__ import annotations

import argparse
import shutil
import zipfile
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

from src.jobs.common import add_common_args, build_spark, load_config, resolve_path, setup_logger


def prepare_source_file(source_path: Path, tmp_dir: Path) -> Path:
    if source_path.suffix.lower() != ".zip":
        return source_path

    extract_dir = tmp_dir / source_path.stem
    extract_dir.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(source_path, "r") as archive:
        first_member = archive.namelist()[0]
        extracted_path = extract_dir / Path(first_member).name
        archive.extract(first_member, path=extract_dir)
        nested_path = extract_dir / first_member
        if nested_path != extracted_path and nested_path.exists():
            shutil.move(str(nested_path), str(extracted_path))
        return extracted_path


def write_partitioned_parquet(df: pd.DataFrame, output_path: Path, partition_cols: list[str]) -> None:
    partition_values = {col: df.iloc[0][col] for col in partition_cols}
    partition_path = output_path
    for col in partition_cols:
        partition_path = partition_path / f"{col}={partition_values[col]}"
    partition_path.mkdir(parents=True, exist_ok=True)
    df.drop(columns=partition_cols, errors="ignore").to_parquet(partition_path / "part-00000.parquet", index=False)


def run_pandas_fallback(config: dict, project_root: Path, args: argparse.Namespace, logger) -> None:
    raw_base = resolve_path(project_root, config["paths"]["raw_base"])
    tmp_dir = resolve_path(project_root, config["paths"]["tmp_dir"])
    tmp_dir.mkdir(parents=True, exist_ok=True)

    for source_name, source_conf in config["sources"].items():
        source_path = resolve_path(project_root, source_conf["path"])
        dataset_name = source_conf["dataset_name"]
        prepared_path = prepare_source_file(source_path, tmp_dir)
        df = pd.read_csv(prepared_path)
        df["dataset_name"] = dataset_name
        df["source_name"] = source_name
        df["source_file"] = source_path.name
        ingestion_date = pd.to_datetime(args.ingestion_date)
        df["ingestion_date"] = ingestion_date.normalize()
        df["ingestion_year"] = ingestion_date.year
        df["ingestion_month"] = ingestion_date.month
        df["ingestion_day"] = ingestion_date.day
        write_partitioned_parquet(df, raw_base / dataset_name, ["ingestion_year", "ingestion_month", "ingestion_day"])
        logger.info("Pandas fallback ingestion complete for %s with %s rows", dataset_name, len(df))


def main() -> None:
    parser = add_common_args(argparse.ArgumentParser(description="Raw ingestion job"))
    args = parser.parse_args()

    config, project_root = load_config(args.config)
    raw_base = resolve_path(project_root, config["paths"]["raw_base"])
    logs_dir = resolve_path(project_root, config["paths"]["logs_dir"])
    tmp_dir = resolve_path(project_root, config["paths"]["tmp_dir"])
    tmp_dir.mkdir(parents=True, exist_ok=True)

    logger = setup_logger(logs_dir, "feeder")
    logger.info("Starting raw ingestion")

    spark = build_spark("denver-delay-feeder")

    try:
        for source_name, source_conf in config["sources"].items():
            source_path = resolve_path(project_root, source_conf["path"])
            dataset_name = source_conf["dataset_name"]
            prepared_path = prepare_source_file(source_path, tmp_dir)
            logger.info("Reading source %s from %s", source_name, prepared_path)

            df = (
                spark.read.option("header", True)
                .option("inferSchema", True)
                .csv(str(prepared_path))
                .withColumn("dataset_name", F.lit(dataset_name))
                .withColumn("source_name", F.lit(source_name))
                .withColumn("source_file", F.lit(source_path.name))
                .withColumn("ingestion_date", F.to_date(F.lit(args.ingestion_date)))
                .withColumn("ingestion_year", F.year("ingestion_date"))
                .withColumn("ingestion_month", F.month("ingestion_date"))
                .withColumn("ingestion_day", F.dayofmonth("ingestion_date"))
            )

            output_path = raw_base / dataset_name
            logger.info("Writing raw dataset %s to %s", dataset_name, output_path)
            (
                df.write.mode("overwrite")
                .partitionBy("ingestion_year", "ingestion_month", "ingestion_day")
                .parquet(str(output_path))
            )
            logger.info("Raw ingestion complete for %s with %s rows", dataset_name, df.count())
    except Exception:
        logger.exception("Spark raw ingestion failed, switching to pandas fallback")
        run_pandas_fallback(config, project_root, args, logger)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
