"""Benchmark comparable full-Spark and sampled-MongoDB aggregate queries.

Spark always reads all 10M HDFS rows. MongoDB intentionally contains the
documented deterministic 1M-row subset, so numerical differences are reported
as sampling differences rather than pass/fail mismatches.
"""

from __future__ import annotations

import csv
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pymongo import MongoClient
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, round as spark_round

from src.analytics.spark_analytics import read_validated_orders
from src.config_loader import PROJECT_ROOT, configured_path, load_settings
from src.ingestion.hdfs_ingest import remote_file_path
from src.mongodb.mongo_analytics import PIPELINES


COMPARISONS = {
    "delay_by_traffic": ("traffic_condition", ["order_count", "average_delivery_delay_minutes"]),
    "delay_by_weather": ("weather_condition", ["order_count", "average_delivery_delay_minutes"]),
    "delivery_method_performance": (
        "delivery_method",
        ["order_count", "average_delivery_delay_minutes", "average_customer_satisfaction"],
    ),
}


def spark_frame(orders, name: str):
    key, metrics = COMPARISONS[name]
    aggregations = [count("*").alias("order_count"), spark_round(avg("delivery_delay"), 2).alias("average_delivery_delay_minutes")]
    if "average_customer_satisfaction" in metrics:
        aggregations.append(spark_round(avg("customer_satisfaction"), 2).alias("average_customer_satisfaction"))
    return orders.groupBy(key).agg(*aggregations).orderBy(key)


def rows_by_key(rows: list[dict], key: str) -> dict[str, dict]:
    return {str(row[key]): row for row in rows}


def comparison_rows(name: str, spark_rows: list[dict], mongo_rows: list[dict]) -> list[dict[str, object]]:
    """Make scope-aware, metric-level comparison rows for a shared aggregate."""
    key, metrics = COMPARISONS[name]
    spark_by_key, mongo_by_key = rows_by_key(spark_rows, key), rows_by_key(mongo_rows, key)
    rows: list[dict[str, object]] = []
    for category in sorted(set(spark_by_key) | set(mongo_by_key)):
        for metric in metrics:
            spark_value = spark_by_key.get(category, {}).get(metric)
            mongo_value = mongo_by_key.get(category, {}).get(metric)
            difference = None if spark_value is None or mongo_value is None else float(mongo_value) - float(spark_value)
            percent_difference = None if difference is None or float(spark_value) == 0 else difference / float(spark_value) * 100
            rows.append({
                "analysis": name, "category": category, "metric": metric,
                "spark_full_10m_value": spark_value, "mongodb_subset_1m_value": mongo_value,
                "mongodb_minus_spark": difference,
                "percent_difference_vs_spark": percent_difference,
                "comparison_note": "MongoDB is a deterministic 1M-row subset; aggregate differences are expected sampling variation.",
            })
    return rows


def write_csv(path: Path, rows: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def markdown_report(path: Path, source_rows: int, mongo_rows: int, load_seconds: float, timings: list[dict[str, object]], comparison_path: Path) -> None:
    table = "\n".join(
        f"| `{item['analysis']}` | {item['spark_seconds']:.3f} | {item['mongodb_seconds']:.3f} |"
        for item in timings
    )
    path.write_text(f"""# Phase 6 Engine Comparison Report

**Timestamp (UTC):** {datetime.now(timezone.utc).isoformat()}  
**Spark source:** full HDFS dataset ({source_rows:,} valid rows)  
**MongoDB source:** deterministic every-tenth-order subset ({mongo_rows:,} documents)

## Scope statement

Spark values use all 10,000,000 validated source records. MongoDB values use only
the approved, evenly distributed 1,000,000-record deterministic subset. Therefore
the metric comparison documents sampling variation; it is not an exact-equivalence test.

## Measured elapsed time

Spark source read and disk persistence: **{load_seconds:.3f} seconds**. Per-analysis
times below measure aggregation execution and result collection after that shared load.
MongoDB times measure the aggregation and result retrieval for its stored subset.

| Shared analysis | Spark full-10M seconds | MongoDB subset-1M seconds |
|---|---:|---:|
{table}

## Output

Metric-level values, absolute differences, and percent differences are in
`{comparison_path.as_posix()}`. Counts naturally differ by approximately 10x because
the MongoDB data scope is one tenth of Spark's scope.
""", encoding="utf-8")


def main() -> int:
    settings = load_settings()
    os.environ.setdefault("TEMP", settings["spark"]["temp_dir"])
    os.environ.setdefault("TMP", settings["spark"]["temp_dir"])
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    hdfs = settings["hdfs"]
    input_uri = f"{hdfs['base_uri']}{remote_file_path(hdfs['raw_dir'], configured_path(settings, 'raw_dataset').name)}"
    output = configured_path(settings, "results_dir") / "engine_comparison.csv"
    report = configured_path(settings, "reports_dir") / "engine_comparison_report.md"
    spark = SparkSession.builder.master(settings["spark"]["master"]).appName("food-delivery-engine-comparison").getOrCreate()
    client = None
    try:
        load_started = time.perf_counter()
        orders, source_rows, valid_rows = read_validated_orders(spark, input_uri, settings["schema"]["columns"])
        orders = orders.persist(StorageLevel.DISK_ONLY)
        orders.count()
        load_seconds = time.perf_counter() - load_started
        client = MongoClient(settings["mongodb"]["uri"], serverSelectionTimeoutMS=5_000)
        collection = client[settings["mongodb"]["database"]][settings["mongodb"]["collection"]]
        mongo_count = collection.count_documents({})
        if mongo_count != 1_000_000:
            raise RuntimeError(f"Expected the documented 1,000,000-document MongoDB subset, found {mongo_count:,}")
        all_comparisons: list[dict[str, object]] = []
        timings: list[dict[str, object]] = []
        for name in COMPARISONS:
            started = time.perf_counter()
            spark_rows = [row.asDict() for row in spark_frame(orders, name).collect()]
            spark_seconds = time.perf_counter() - started
            started = time.perf_counter()
            mongo_rows = list(collection.aggregate(PIPELINES[name], allowDiskUse=True))
            mongo_seconds = time.perf_counter() - started
            all_comparisons.extend(comparison_rows(name, spark_rows, mongo_rows))
            timings.append({"analysis": name, "spark_seconds": spark_seconds, "mongodb_seconds": mongo_seconds})
        write_csv(output, all_comparisons)
        markdown_report(report, valid_rows, mongo_count, load_seconds, timings, output.relative_to(PROJECT_ROOT))
        print(f"passed: comparisons={len(all_comparisons)} source_rows={source_rows} mongo_rows={mongo_count}")
        return 0
    except Exception as exc:
        print(f"failed: {exc}", file=sys.stderr)
        return 1
    finally:
        if client is not None:
            client.close()
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
