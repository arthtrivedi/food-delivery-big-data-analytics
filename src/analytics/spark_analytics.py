"""Run validated, distributed food-delivery analytics from the HDFS raw CSV."""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import avg, col, count, floor, lit, round as spark_round, when
from pyspark.sql.types import BooleanType, DateType, DoubleType, IntegerType, StringType, StructField, StructType

from src.config_loader import configured_path, load_settings, project_path
from src.ingestion.hdfs_ingest import remote_file_path


FIELD_TYPES = {
    "order_id": StringType(), "restaurant_id": IntegerType(), "food_item": StringType(),
    "order_time": DateType(), "delivery_time": DateType(), "delivery_distance": DoubleType(),
    "order_value": DoubleType(), "delivery_method": StringType(), "traffic_condition": StringType(),
    "weather_condition": StringType(), "delivery_delay": DoubleType(), "route_taken": StringType(),
    "customer_id": StringType(), "age": IntegerType(), "gender": StringType(), "location": StringType(),
    "order_history": IntegerType(), "customer_rating": IntegerType(), "preferred_cuisine": StringType(),
    "order_frequency": StringType(), "loyalty_program": StringType(), "food_temperature": StringType(),
    "food_freshness": IntegerType(), "packaging_quality": IntegerType(), "food_condition": StringType(),
    "customer_satisfaction": IntegerType(), "small_route": BooleanType(), "bike_friendly_route": BooleanType(),
    "route_type": StringType(), "route_efficiency": DoubleType(), "traffic_avoidance": StringType(),
}


def expected_schema(columns: list[str]) -> StructType:
    return StructType([StructField(name, FIELD_TYPES[name], nullable=True) for name in columns])


def distance_bucket() -> "Column":
    return (
        when(col("delivery_distance") < 5, lit("<5 km"))
        .when(col("delivery_distance") < 10, lit("5-<10 km"))
        .otherwise(lit("10-15 km"))
    )


def delay_bucket() -> "Column":
    return (
        when(col("delivery_delay") < 0, lit("Early (<0 min)"))
        .when(col("delivery_delay") < 5, lit("0-<5 min"))
        .when(col("delivery_delay") < 10, lit("5-<10 min"))
        .otherwise(lit(">=10 min"))
    )


def read_validated_orders(spark: SparkSession, input_uri: str, columns: list[str]) -> tuple[DataFrame, int, int]:
    header_columns = spark.read.option("header", "true").csv(input_uri).limit(0).columns
    if header_columns != columns:
        raise ValueError(f"HDFS header differs from the verified schema. Found: {header_columns}")
    orders = (
        spark.read.schema(expected_schema(columns)).option("header", "true").option("dateFormat", "yyyy-MM-dd")
        .option("mode", "PERMISSIVE").csv(input_uri)
    )
    source_rows = orders.count()
    valid_orders = orders.dropna(subset=columns).persist(StorageLevel.DISK_ONLY)
    valid_rows = valid_orders.count()
    return valid_orders, source_rows, valid_rows


def build_analytics(spark: SparkSession, orders: DataFrame) -> dict[str, DataFrame]:
    """Return all distributed aggregate result DataFrames without collecting raw data."""
    bucketed = orders.withColumn("distance_bucket", distance_bucket()).withColumn("delay_bucket", delay_bucket())
    bucketed.createOrReplaceTempView("orders")

    traffic = spark.sql("""
        SELECT traffic_condition, COUNT(*) AS order_count,
               ROUND(AVG(delivery_delay), 2) AS average_delivery_delay_minutes
        FROM orders
        GROUP BY traffic_condition
        ORDER BY average_delivery_delay_minutes DESC, traffic_condition
    """)
    weather = spark.sql("""
        SELECT weather_condition, COUNT(*) AS order_count,
               ROUND(AVG(delivery_delay), 2) AS average_delivery_delay_minutes
        FROM orders
        GROUP BY weather_condition
        ORDER BY average_delivery_delay_minutes DESC, weather_condition
    """)
    distance = (
        bucketed.groupBy("distance_bucket").agg(count("*").alias("order_count"), spark_round(avg("delivery_delay"), 2).alias("average_delivery_delay_minutes"))
        .orderBy("distance_bucket")
    )
    satisfaction = (
        bucketed.groupBy("delay_bucket").agg(count("*").alias("order_count"), spark_round(avg("customer_satisfaction"), 2).alias("average_customer_satisfaction"))
        .orderBy("delay_bucket")
    )
    restaurants = (
        bucketed.groupBy("restaurant_id").agg(
            count("*").alias("order_count"), spark_round(avg("delivery_delay"), 2).alias("average_delivery_delay_minutes"),
            spark_round(avg("customer_satisfaction"), 2).alias("average_customer_satisfaction"),
        ).orderBy(col("order_count").desc(), col("average_delivery_delay_minutes").asc())
    )
    locations = (
        bucketed.groupBy("location").agg(count("*").alias("order_count"), spark_round(avg("delivery_delay"), 2).alias("average_delivery_delay_minutes"))
        .orderBy(col("average_delivery_delay_minutes").desc(), "location")
    )
    methods = (
        bucketed.groupBy("delivery_method").agg(
            count("*").alias("order_count"), spark_round(avg("delivery_delay"), 2).alias("average_delivery_delay_minutes"),
            spark_round(avg("customer_satisfaction"), 2).alias("average_customer_satisfaction"),
        ).orderBy("delivery_method")
    )
    combinations = (
        bucketed.groupBy("traffic_condition", "weather_condition", "distance_bucket").agg(
            count("*").alias("order_count"), spark_round(avg("delivery_delay"), 2).alias("average_delivery_delay_minutes")
        ).orderBy(col("average_delivery_delay_minutes").desc(), "traffic_condition", "weather_condition")
    )
    return {
        "delay_by_traffic": traffic, "delay_by_weather": weather, "delay_by_distance": distance,
        "satisfaction_by_delay": satisfaction, "restaurant_performance": restaurants,
        "delay_by_location": locations, "delivery_method_performance": methods,
        "delay_risk_combinations": combinations,
    }


def write_results(frames: dict[str, DataFrame], results_dir: Path, logger: logging.Logger) -> dict[str, int]:
    output_counts: dict[str, int] = {}
    for name, frame in frames.items():
        output_counts[name] = frame.count()
        target = results_dir / name
        frame.coalesce(1).write.mode("overwrite").option("header", "true").csv(str(target))
        logger.info("Saved %s rows to %s", output_counts[name], target)
    return output_counts


def write_execution_report(path: Path, input_uri: str, source_rows: int, valid_rows: int, output_counts: dict[str, int]) -> None:
    output_lines = "\n".join(f"| `{name}` | {count:,} | `results/{name}/` |" for name, count in output_counts.items())
    path.write_text(f"""# Spark Analytics Execution Report

**Timestamp (UTC):** {datetime.now(timezone.utc).isoformat()}  
**Input:** `{input_uri}`

| Validation check | Actual value |
|---|---:|
| Source rows read from HDFS | {source_rows:,} |
| Valid rows used for analytics | {valid_rows:,} |
| Rows excluded for null/type parsing failure | {source_rows - valid_rows:,} |

## Output datasets

| Dataset | Result rows | Directory |
|---|---:|---|
{output_lines}

## Definitions

- Delivery delay is `delivery_delay`, measured in minutes.
- Distance is `delivery_distance`, measured in km and grouped as `<5`, `5-<10`, and `10-15` km.
- Customer satisfaction is `customer_satisfaction` on the verified 1–5 scale.
- All result directories are overwritten on repeat runs to prevent duplicate aggregate outputs.
""", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", default=None, help="Optional project-relative results directory override")
    args = parser.parse_args()
    settings = load_settings()
    os.environ.setdefault("TEMP", settings["spark"]["temp_dir"])
    os.environ.setdefault("TMP", settings["spark"]["temp_dir"])
    # Windows can otherwise choose the Microsoft Store `python` alias for workers.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    results_dir = project_path(args.results_dir) if args.results_dir else configured_path(settings, "results_dir")
    reports_dir = configured_path(settings, "reports_dir")
    logs_dir = configured_path(settings, "logs_dir")
    results_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    logs_dir.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(filename=logs_dir / "spark_analytics.log", level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logger = logging.getLogger(__name__)
    hdfs = settings["hdfs"]
    input_uri = f"{hdfs['base_uri']}{remote_file_path(hdfs['raw_dir'], configured_path(settings, 'raw_dataset').name)}"
    spark = SparkSession.builder.master(settings["spark"]["master"]).appName(settings["spark"]["app_name"]).getOrCreate()
    try:
        orders, source_rows, valid_rows = read_validated_orders(spark, input_uri, settings["schema"]["columns"])
        logger.info("HDFS input=%s source_rows=%s valid_rows=%s", input_uri, source_rows, valid_rows)
        frames = build_analytics(spark, orders)
        output_counts = write_results(frames, results_dir, logger)
        write_execution_report(reports_dir / "spark_analytics_execution_report.md", input_uri, source_rows, valid_rows, output_counts)
        print(f"passed: source_rows={source_rows}, valid_rows={valid_rows}, outputs={len(output_counts)}")
        return 0
    except Exception as exc:
        logger.exception("Spark analytics failed")
        print(f"failed: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
