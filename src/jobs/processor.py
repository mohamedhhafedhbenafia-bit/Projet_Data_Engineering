from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.jobs.common import add_common_args, build_spark, load_config, resolve_path, setup_logger


def read_dataset(base_path: Path, dataset_name: str) -> str:
    return str((base_path / dataset_name).resolve())


def build_validation_errors() -> F.Column:
    rules = [
        F.when(F.col("flight_ts").isNull(), F.lit("invalid_timestamp")),
        F.when(F.col("Origin").isNull(), F.lit("missing_origin")),
        F.when(F.col("Dest").isNull(), F.lit("missing_destination")),
        F.when(F.col("Origin") == F.col("Dest"), F.lit("same_origin_destination")),
        F.when(F.col("DepDelayMinutes") < 0, F.lit("negative_departure_delay")),
        F.when(F.col("CarrierDelay") < 0, F.lit("negative_carrier_delay")),
        F.when(F.col("WeatherDelay") < 0, F.lit("negative_weather_delay")),
        F.when(F.col("NASDelay") < 0, F.lit("negative_nas_delay")),
        F.when(F.col("SecurityDelay") < 0, F.lit("negative_security_delay")),
        F.when(F.col("LateAircraftDelay") < 0, F.lit("negative_late_aircraft_delay")),
        F.when((F.col("Cancelled") == F.lit(True)) & F.col("CancellationReason").isNull(), F.lit("missing_cancellation_reason")),
    ]
    return F.array_remove(F.array(*rules), F.lit(None))


def curate_flights(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("flight_ts", F.to_timestamp("Time"))
        .withColumn("airport_code", F.col("Origin"))
        .withColumn("flight_hour_ts", F.date_trunc("hour", F.col("flight_ts")))
        .withColumn("flight_date", F.to_date("flight_ts"))
        .withColumn("flight_year", F.year("flight_ts"))
        .withColumn("flight_month", F.month("flight_ts"))
        .withColumn("flight_day_of_week", F.date_format("flight_ts", "E"))
        .withColumn("Cancelled", F.col("Cancelled").cast("boolean"))
        .withColumn("Delayed", F.col("Delayed").cast("boolean"))
        .withColumn("DepDelayMinutes", F.coalesce(F.col("DepDelayMinutes").cast("double"), F.lit(0.0)))
        .withColumn("CarrierDelay", F.coalesce(F.col("CarrierDelay").cast("double"), F.lit(0.0)))
        .withColumn("WeatherDelay", F.coalesce(F.col("WeatherDelay").cast("double"), F.lit(0.0)))
        .withColumn("NASDelay", F.coalesce(F.col("NASDelay").cast("double"), F.lit(0.0)))
        .withColumn("SecurityDelay", F.coalesce(F.col("SecurityDelay").cast("double"), F.lit(0.0)))
        .withColumn("LateAircraftDelay", F.coalesce(F.col("LateAircraftDelay").cast("double"), F.lit(0.0)))
        .withColumn("Temperature", F.col("Temperature").cast("double"))
        .withColumn("Visibility", F.col("Visibility").cast("double"))
        .withColumn("Wind_Speed", F.col("Wind_Speed").cast("double"))
        .withColumn("Precipitation", F.col("Precipitation").cast("double"))
        .withColumn("CancellationReason", F.when(F.trim(F.col("CancellationReason")) == "", None).otherwise(F.col("CancellationReason")))
        .withColumn("validation_errors", build_validation_errors())
        .withColumn("is_valid", F.size("validation_errors") == 0)
    )


def curate_weather(df: DataFrame, airport_code: str) -> DataFrame:
    return (
        df.withColumn("weather_ts", F.to_timestamp("date"))
        .withColumn("airport_code", F.lit(airport_code))
        .withColumn("temperature_2m", F.col("temperature_2m").cast("double"))
        .withColumn("cloud_cover", F.col("cloud_cover").cast("double"))
        .withColumn("precipitation_external", F.col("precipitation").cast("double"))
        .select(
            "weather_ts",
            "airport_code",
            "temperature_2m",
            "cloud_cover",
            "precipitation_external",
            "ingestion_date",
            "ingestion_year",
            "ingestion_month",
            "ingestion_day",
        )
    )


def add_window_metrics(df: DataFrame) -> DataFrame:
    month_window = Window.partitionBy("airport_code", "flight_year", "flight_month", "Carrier")
    rank_window = Window.partitionBy("airport_code", "flight_year", "flight_month").orderBy(F.desc("monthly_delay_rate"))

    enriched = (
        df.withColumn("monthly_flights_per_carrier", F.count("*").over(month_window))
        .withColumn("monthly_delayed_flights_per_carrier", F.sum(F.col("Delayed").cast("int")).over(month_window))
        .withColumn(
            "monthly_delay_rate",
            F.round(F.col("monthly_delayed_flights_per_carrier") / F.col("monthly_flights_per_carrier"), 4),
        )
    )
    return enriched.withColumn("carrier_month_rank", F.dense_rank().over(rank_window))


def write_partitioned_parquet(df: pd.DataFrame, output_path: Path, partition_cols: list[str]) -> None:
    partition_values = {col: df.iloc[0][col] for col in partition_cols}
    partition_path = output_path
    for col in partition_cols:
        partition_path = partition_path / f"{col}={partition_values[col]}"
    partition_path.mkdir(parents=True, exist_ok=True)
    df.drop(columns=partition_cols, errors="ignore").to_parquet(partition_path / "part-00000.parquet", index=False)


def run_pandas_fallback(raw_base: Path, silver_base: Path, logger) -> None:
    flights_den = pd.read_parquet(raw_base / "flights_den")
    flights_phx = pd.read_parquet(raw_base / "flights_phx")
    weather_den = pd.read_parquet(raw_base / "weather_den")
    weather_phx = pd.read_parquet(raw_base / "weather_phx")

    flights = pd.concat([flights_den, flights_phx], ignore_index=True)
    flights["flight_ts"] = pd.to_datetime(flights["Time"], errors="coerce")
    flights["airport_code"] = flights["Origin"]
    flights["flight_hour_ts"] = flights["flight_ts"].dt.floor("h").dt.tz_localize("UTC")
    flights["flight_date"] = flights["flight_ts"].dt.date
    flights["flight_year"] = flights["flight_ts"].dt.year
    flights["flight_month"] = flights["flight_ts"].dt.month
    flights["flight_day_of_week"] = flights["flight_ts"].dt.day_name().str[:3]

    numeric_cols = [
        "DepDelayMinutes",
        "CarrierDelay",
        "WeatherDelay",
        "NASDelay",
        "SecurityDelay",
        "LateAircraftDelay",
        "Temperature",
        "Visibility",
        "Wind_Speed",
        "Precipitation",
    ]
    for col in numeric_cols:
        flights[col] = pd.to_numeric(flights[col], errors="coerce")

    delay_cols = ["DepDelayMinutes", "CarrierDelay", "WeatherDelay", "NASDelay", "SecurityDelay", "LateAircraftDelay"]
    flights[delay_cols] = flights[delay_cols].fillna(0)
    flights["CancellationReason"] = flights["CancellationReason"].replace("", np.nan)
    flights["Cancelled"] = flights["Cancelled"].astype(str).str.lower() == "true"
    flights["Delayed"] = flights["Delayed"].astype(str).str.lower() == "true"

    validations = {
        "invalid_timestamp": flights["flight_ts"].isna(),
        "missing_origin": flights["Origin"].isna(),
        "missing_destination": flights["Dest"].isna(),
        "same_origin_destination": flights["Origin"] == flights["Dest"],
        "negative_departure_delay": flights["DepDelayMinutes"] < 0,
        "negative_carrier_delay": flights["CarrierDelay"] < 0,
        "negative_weather_delay": flights["WeatherDelay"] < 0,
        "negative_nas_delay": flights["NASDelay"] < 0,
        "negative_security_delay": flights["SecurityDelay"] < 0,
        "negative_late_aircraft_delay": flights["LateAircraftDelay"] < 0,
        "missing_cancellation_reason": flights["Cancelled"] & flights["CancellationReason"].isna(),
    }
    validation_summary = pd.DataFrame(
        {"validation_error": list(validations.keys()), "error_count": [int(mask.sum()) for mask in validations.values()]}
    )
    invalid_mask = np.column_stack([mask.to_numpy() for mask in validations.values()]).any(axis=1)
    flights["is_valid"] = ~invalid_mask
    valid_flights = flights.loc[flights["is_valid"]].copy()

    weather_den["weather_ts"] = pd.to_datetime(weather_den["date"], errors="coerce")
    weather_den["airport_code"] = "DEN"
    weather_phx["weather_ts"] = pd.to_datetime(weather_phx["date"], errors="coerce")
    weather_phx["airport_code"] = "PHX"
    weather = pd.concat([weather_den, weather_phx], ignore_index=True)
    weather["temperature_2m"] = pd.to_numeric(weather["temperature_2m"], errors="coerce")
    weather["cloud_cover"] = pd.to_numeric(weather["cloud_cover"], errors="coerce")
    weather["precipitation_external"] = pd.to_numeric(weather["precipitation"], errors="coerce")
    weather = weather[["weather_ts", "airport_code", "temperature_2m", "cloud_cover", "precipitation_external"]]

    silver = valid_flights.merge(weather, left_on=["airport_code", "flight_hour_ts"], right_on=["airport_code", "weather_ts"], how="left")
    silver["external_precipitation_flag"] = silver["precipitation_external"].fillna(0).gt(0)
    conditions = [
        silver["WeatherDelay"] > 0,
        silver["CarrierDelay"] > 0,
        silver["NASDelay"] > 0,
        silver["LateAircraftDelay"] > 0,
        silver["SecurityDelay"] > 0,
    ]
    choices = ["Weather", "Carrier", "NAS", "LateAircraft", "Security"]
    silver["dominant_delay_cause"] = np.select(conditions, choices, default="NoSpecificCause")
    monthly = (
        silver.groupby(["airport_code", "flight_year", "flight_month", "Carrier"])["Delayed"]
        .agg(monthly_flights_per_carrier="size", monthly_delayed_flights_per_carrier="sum")
        .reset_index()
    )
    monthly["monthly_delay_rate"] = (
        monthly["monthly_delayed_flights_per_carrier"] / monthly["monthly_flights_per_carrier"]
    ).round(4)
    monthly["carrier_month_rank"] = monthly.groupby(["airport_code", "flight_year", "flight_month"])["monthly_delay_rate"].rank(
        method="dense", ascending=False
    )
    silver = silver.merge(monthly, on=["airport_code", "flight_year", "flight_month", "Carrier"], how="left")

    write_partitioned_parquet(silver, silver_base / "curated_flights", ["ingestion_year", "ingestion_month", "ingestion_day"])
    validation_dir = silver_base / "validation_summary"
    validation_dir.mkdir(parents=True, exist_ok=True)
    validation_summary.to_parquet(validation_dir / "part-00000.parquet", index=False)
    logger.info("Pandas fallback silver processing complete with %s valid rows", len(silver))


def main() -> None:
    parser = add_common_args(argparse.ArgumentParser(description="Silver processing job"))
    args = parser.parse_args()

    config, project_root = load_config(args.config)
    raw_base = resolve_path(project_root, config["paths"]["raw_base"])
    silver_base = resolve_path(project_root, config["paths"]["silver_base"])
    logs_dir = resolve_path(project_root, config["paths"]["logs_dir"])

    logger = setup_logger(logs_dir, "processor")
    logger.info("Starting silver processing")

    spark = build_spark("denver-delay-processor")

    try:
        flights_den = spark.read.parquet(read_dataset(raw_base, "flights_den"))
        flights_phx = spark.read.parquet(read_dataset(raw_base, "flights_phx"))
        weather_den = spark.read.parquet(read_dataset(raw_base, "weather_den"))
        weather_phx = spark.read.parquet(read_dataset(raw_base, "weather_phx"))

        flights = curate_flights(flights_den.unionByName(flights_phx, allowMissingColumns=True)).persist(StorageLevel.MEMORY_AND_DISK)
        logger.info("Curated flights count: %s", flights.count())

        weather = curate_weather(weather_den, "DEN").unionByName(curate_weather(weather_phx, "PHX"), allowMissingColumns=True)

        valid_flights = flights.filter(F.col("is_valid")).persist(StorageLevel.MEMORY_AND_DISK)
        logger.info("Valid flights count: %s", valid_flights.count())

        silver_flights = (
            valid_flights.join(
                weather,
                (valid_flights.airport_code == weather.airport_code) & (valid_flights.flight_hour_ts == weather.weather_ts),
                "left",
            )
            .drop(weather.airport_code)
            .withColumn("external_precipitation_flag", F.coalesce(F.col("precipitation_external"), F.lit(0.0)) > 0)
            .withColumn(
                "dominant_delay_cause",
                F.when(F.col("WeatherDelay") > 0, F.lit("Weather"))
                .when(F.col("CarrierDelay") > 0, F.lit("Carrier"))
                .when(F.col("NASDelay") > 0, F.lit("NAS"))
                .when(F.col("LateAircraftDelay") > 0, F.lit("LateAircraft"))
                .when(F.col("SecurityDelay") > 0, F.lit("Security"))
                .otherwise(F.lit("NoSpecificCause"))
            )
            .transform(add_window_metrics)
        )

        silver_output = silver_base / "curated_flights"
        (
            silver_flights.write.mode("overwrite")
            .partitionBy("ingestion_year", "ingestion_month", "ingestion_day")
            .parquet(str(silver_output))
        )

        validation_summary = (
            flights.select(F.explode_outer("validation_errors").alias("validation_error"))
            .groupBy("validation_error")
            .agg(F.count("*").alias("error_count"))
            .fillna({"validation_error": "valid_rows"})
        )
        validation_summary.write.mode("overwrite").parquet(str((silver_base / "validation_summary").resolve()))
        logger.info("Silver processing complete")
    except Exception:
        logger.exception("Spark silver processing failed, switching to pandas fallback")
        run_pandas_fallback(raw_base, silver_base, logger)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
