"""Run MongoDB aggregations equivalent to selected Spark result definitions."""

from __future__ import annotations

import csv
import sys
from pathlib import Path

from pymongo import MongoClient

from src.config_loader import configured_path, load_settings


PIPELINES = {
    "delay_by_traffic": [{"$group": {"_id": "$traffic_condition", "order_count": {"$sum": 1}, "average_delivery_delay_minutes": {"$avg": "$delivery_delay"}}}, {"$project": {"_id": 0, "traffic_condition": "$_id", "order_count": 1, "average_delivery_delay_minutes": {"$round": ["$average_delivery_delay_minutes", 2]}}}, {"$sort": {"average_delivery_delay_minutes": -1, "traffic_condition": 1}}],
    "delay_by_weather": [{"$group": {"_id": "$weather_condition", "order_count": {"$sum": 1}, "average_delivery_delay_minutes": {"$avg": "$delivery_delay"}}}, {"$project": {"_id": 0, "weather_condition": "$_id", "order_count": 1, "average_delivery_delay_minutes": {"$round": ["$average_delivery_delay_minutes", 2]}}}, {"$sort": {"average_delivery_delay_minutes": -1, "weather_condition": 1}}],
    "delivery_method_performance": [{"$group": {"_id": "$delivery_method", "order_count": {"$sum": 1}, "average_delivery_delay_minutes": {"$avg": "$delivery_delay"}, "average_customer_satisfaction": {"$avg": "$customer_satisfaction"}}}, {"$project": {"_id": 0, "delivery_method": "$_id", "order_count": 1, "average_delivery_delay_minutes": {"$round": ["$average_delivery_delay_minutes", 2]}, "average_customer_satisfaction": {"$round": ["$average_customer_satisfaction", 2]}}}, {"$sort": {"delivery_method": 1}}],
}


def write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        raise ValueError(f"Aggregation returned no rows: {path.stem}")
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def main() -> int:
    settings = load_settings()
    mongo = settings["mongodb"]
    client = None
    try:
        client = MongoClient(mongo["uri"], serverSelectionTimeoutMS=5_000)
        collection = client[mongo["database"]][mongo["collection"]]
        if collection.estimated_document_count() == 0:
            raise RuntimeError("orders collection is empty; run mongo_import first")
        output_dir = configured_path(settings, "results_dir") / "mongodb"
        for name, pipeline in PIPELINES.items():
            rows = list(collection.aggregate(pipeline, allowDiskUse=True))
            write_csv(output_dir / f"{name}.csv", rows)
            print(f"saved {name}: {len(rows)} rows")
        return 0
    except Exception as exc:
        print(f"failed: {exc}", file=sys.stderr)
        return 1
    finally:
        if client is not None:
            client.close()


if __name__ == "__main__":
    raise SystemExit(main())
