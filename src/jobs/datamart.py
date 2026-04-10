from __future__ import annotations

import argparse
import sqlite3

import pandas as pd
from pyspark.sql import functions as F

from src.jobs.common import add_common_args, build_spark, load_config, resolve_path, setup_logger


def run_pandas_fallback(silver_base, db_path, target_airport: str, benchmark_airport: str, logger) -> None:
    silver = pd.read_parquet(silver_base / "curated_flights")
    validation_summary = pd.read_parquet(silver_base / "validation_summary")

    den = silver.loc[silver["airport_code"] == target_airport].copy()
    den["Delayed"] = den["Delayed"].astype(bool)
    den["Cancelled"] = den["Cancelled"].astype(bool)
    silver["Delayed"] = silver["Delayed"].astype(bool)

    daily_overview = (
        den.groupby("flight_date")
        .agg(
            total_flights=("flight_date", "size"),
            delayed_flights=("Delayed", "sum"),
            cancelled_flights=("Cancelled", "sum"),
            avg_departure_delay_minutes=("DepDelayMinutes", "mean"),
        )
        .reset_index()
    )
    delayed_only = den.loc[den["Delayed"]].groupby("flight_date")["DepDelayMinutes"].mean().rename("avg_delay_if_delayed")
    daily_overview = daily_overview.merge(delayed_only, on="flight_date", how="left")
    daily_overview["delay_rate"] = (daily_overview["delayed_flights"] / daily_overview["total_flights"]).round(4)
    daily_overview["avg_departure_delay_minutes"] = daily_overview["avg_departure_delay_minutes"].round(2)
    daily_overview["avg_delay_if_delayed"] = daily_overview["avg_delay_if_delayed"].round(2)

    carrier_monthly = (
        den.groupby(["flight_year", "flight_month", "Carrier"])
        .agg(
            total_flights=("Carrier", "size"),
            delayed_flights=("Delayed", "sum"),
            avg_departure_delay_minutes=("DepDelayMinutes", "mean"),
        )
        .reset_index()
    )
    carrier_monthly["delay_rate"] = (carrier_monthly["delayed_flights"] / carrier_monthly["total_flights"]).round(4)
    carrier_monthly["avg_departure_delay_minutes"] = carrier_monthly["avg_departure_delay_minutes"].round(2)

    cause_breakdown = (
        den.loc[den["Delayed"]]
        .groupby("dominant_delay_cause")
        .agg(
            delayed_flight_count=("dominant_delay_cause", "size"),
            avg_delay_minutes=("DepDelayMinutes", "mean"),
            total_delay_minutes=("DepDelayMinutes", "sum"),
        )
        .reset_index()
        .sort_values("total_delay_minutes", ascending=False)
    )
    cause_breakdown["avg_delay_minutes"] = cause_breakdown["avg_delay_minutes"].round(2)
    cause_breakdown["total_delay_minutes"] = cause_breakdown["total_delay_minutes"].round(2)

    weather_impact = (
        den.loc[den["cloud_cover"].notna()].copy()
    )
    weather_impact["cloud_cover_bucket"] = pd.cut(
        weather_impact["cloud_cover"],
        bins=[-1, 20, 50, 80, 100],
        labels=["0-20", "21-50", "51-80", "81-100"],
    )
    weather_impact = (
        weather_impact.groupby(["cloud_cover_bucket", "external_precipitation_flag"], observed=False)
        .agg(
            total_flights=("cloud_cover_bucket", "size"),
            delayed_flights=("Delayed", "sum"),
            avg_departure_delay_minutes=("DepDelayMinutes", "mean"),
        )
        .reset_index()
    )
    weather_impact["delay_rate"] = (weather_impact["delayed_flights"] / weather_impact["total_flights"]).round(4)
    weather_impact["avg_departure_delay_minutes"] = weather_impact["avg_departure_delay_minutes"].round(2)

    monthly_comparison = (
        silver.loc[silver["airport_code"].isin([target_airport, benchmark_airport])]
        .groupby(["airport_code", "flight_year", "flight_month"])
        .agg(
            total_flights=("airport_code", "size"),
            delayed_flights=("Delayed", "sum"),
            avg_departure_delay_minutes=("DepDelayMinutes", "mean"),
        )
        .reset_index()
    )
    monthly_comparison["delay_rate"] = (monthly_comparison["delayed_flights"] / monthly_comparison["total_flights"]).round(4)
    monthly_comparison["avg_departure_delay_minutes"] = monthly_comparison["avg_departure_delay_minutes"].round(2)

    with sqlite3.connect(db_path) as conn:
        daily_overview.to_sql("mart_den_daily_overview", conn, if_exists="replace", index=False)
        carrier_monthly.to_sql("mart_den_carrier_monthly", conn, if_exists="replace", index=False)
        cause_breakdown.to_sql("mart_den_delay_causes", conn, if_exists="replace", index=False)
        weather_impact.to_sql("mart_den_weather_impact", conn, if_exists="replace", index=False)
        monthly_comparison.to_sql("mart_airport_monthly_comparison", conn, if_exists="replace", index=False)
        validation_summary.to_sql("mart_validation_summary", conn, if_exists="replace", index=False)
    logger.info("Pandas fallback datamarts written to %s", db_path)


def main() -> None:
    parser = add_common_args(argparse.ArgumentParser(description="Datamart builder"))
    args = parser.parse_args()

    config, project_root = load_config(args.config)
    silver_base = resolve_path(project_root, config["paths"]["silver_base"])
    db_path = resolve_path(project_root, config["paths"]["datamart_db"])
    logs_dir = resolve_path(project_root, config["paths"]["logs_dir"])
    target_airport = config["defaults"]["target_airport"]
    benchmark_airport = config["defaults"]["benchmark_airport"]

    logger = setup_logger(logs_dir, "datamart")
    logger.info("Starting datamart creation")

    db_path.parent.mkdir(parents=True, exist_ok=True)
    spark = build_spark("denver-delay-datamart")

    try:
        silver = spark.read.parquet(str((silver_base / "curated_flights").resolve()))
        validation_summary = spark.read.parquet(str((silver_base / "validation_summary").resolve()))

        daily_overview = (
            silver.filter(F.col("airport_code") == target_airport)
            .groupBy("flight_date")
            .agg(
                F.count("*").alias("total_flights"),
                F.sum(F.col("Delayed").cast("int")).alias("delayed_flights"),
                F.sum(F.col("Cancelled").cast("int")).alias("cancelled_flights"),
                F.round(F.avg("DepDelayMinutes"), 2).alias("avg_departure_delay_minutes"),
                F.round(F.avg(F.when(F.col("Delayed"), F.col("DepDelayMinutes"))), 2).alias("avg_delay_if_delayed"),
            )
            .withColumn("delay_rate", F.round(F.col("delayed_flights") / F.col("total_flights"), 4))
            .orderBy("flight_date")
        )

        carrier_monthly = (
            silver.filter(F.col("airport_code") == target_airport)
            .groupBy("flight_year", "flight_month", "Carrier")
            .agg(
                F.count("*").alias("total_flights"),
                F.sum(F.col("Delayed").cast("int")).alias("delayed_flights"),
                F.round(F.avg("DepDelayMinutes"), 2).alias("avg_departure_delay_minutes"),
            )
            .withColumn("delay_rate", F.round(F.col("delayed_flights") / F.col("total_flights"), 4))
            .orderBy(F.desc("delay_rate"), F.desc("total_flights"))
        )

        cause_breakdown = (
            silver.filter((F.col("airport_code") == target_airport) & (F.col("Delayed") == F.lit(True)))
            .groupBy("dominant_delay_cause")
            .agg(
                F.count("*").alias("delayed_flight_count"),
                F.round(F.avg("DepDelayMinutes"), 2).alias("avg_delay_minutes"),
                F.round(F.sum("DepDelayMinutes"), 2).alias("total_delay_minutes"),
            )
            .orderBy(F.desc("total_delay_minutes"))
        )

        weather_impact = (
            silver.filter((F.col("airport_code") == target_airport) & F.col("cloud_cover").isNotNull())
            .withColumn(
                "cloud_cover_bucket",
                F.when(F.col("cloud_cover") <= 20, F.lit("0-20"))
                .when(F.col("cloud_cover") <= 50, F.lit("21-50"))
                .when(F.col("cloud_cover") <= 80, F.lit("51-80"))
                .otherwise(F.lit("81-100")),
            )
            .groupBy("cloud_cover_bucket", "external_precipitation_flag")
            .agg(
                F.count("*").alias("total_flights"),
                F.sum(F.col("Delayed").cast("int")).alias("delayed_flights"),
                F.round(F.avg("DepDelayMinutes"), 2).alias("avg_departure_delay_minutes"),
            )
            .withColumn("delay_rate", F.round(F.col("delayed_flights") / F.col("total_flights"), 4))
            .orderBy("cloud_cover_bucket", "external_precipitation_flag")
        )

        monthly_comparison = (
            silver.filter(F.col("airport_code").isin(target_airport, benchmark_airport))
            .groupBy("airport_code", "flight_year", "flight_month")
            .agg(
                F.count("*").alias("total_flights"),
                F.sum(F.col("Delayed").cast("int")).alias("delayed_flights"),
                F.round(F.avg("DepDelayMinutes"), 2).alias("avg_departure_delay_minutes"),
            )
            .withColumn("delay_rate", F.round(F.col("delayed_flights") / F.col("total_flights"), 4))
            .orderBy("flight_year", "flight_month", "airport_code")
        )

        with sqlite3.connect(db_path) as conn:
            daily_overview.toPandas().to_sql("mart_den_daily_overview", conn, if_exists="replace", index=False)
            carrier_monthly.toPandas().to_sql("mart_den_carrier_monthly", conn, if_exists="replace", index=False)
            cause_breakdown.toPandas().to_sql("mart_den_delay_causes", conn, if_exists="replace", index=False)
            weather_impact.toPandas().to_sql("mart_den_weather_impact", conn, if_exists="replace", index=False)
            monthly_comparison.toPandas().to_sql("mart_airport_monthly_comparison", conn, if_exists="replace", index=False)
            validation_summary.toPandas().to_sql("mart_validation_summary", conn, if_exists="replace", index=False)

        logger.info("Datamarts written to %s", db_path)
    except Exception:
        logger.exception("Spark datamart creation failed, switching to pandas fallback")
        run_pandas_fallback(silver_base, db_path, target_airport, benchmark_airport, logger)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
