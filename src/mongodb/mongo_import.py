"""Storage-aware, resumable MongoDB batch import for food-delivery orders."""

from __future__ import annotations

import argparse
import csv
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

from bson import BSON
from pymongo import ASCENDING, MongoClient, ReplaceOne
from pymongo.errors import PyMongoError

from src.config_loader import configured_path, load_settings, project_path


INTEGER_FIELDS = {"restaurant_id", "age", "order_history", "customer_rating", "food_freshness", "packaging_quality", "customer_satisfaction"}
FLOAT_FIELDS = {"delivery_distance", "order_value", "delivery_delay", "route_efficiency"}
BOOLEAN_FIELDS = {"small_route", "bike_friendly_route"}
DATE_FIELDS = {"order_time", "delivery_time"}
EXPECTED_ROWS = 10_000_000


def convert_row(row: dict[str, str]) -> dict:
    document: dict = {}
    for key, value in row.items():
        if key in INTEGER_FIELDS:
            document[key] = int(value)
        elif key in FLOAT_FIELDS:
            document[key] = float(value)
        elif key in BOOLEAN_FIELDS:
            document[key] = value.strip().lower() == "true"
        elif key in DATE_FIELDS:
            document[key] = datetime.strptime(value, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        else:
            document[key] = value
    document["_id"] = document["order_id"]
    return document


def sample_storage_estimate(csv_path: Path, sample_size: int = 10_000) -> tuple[int, int]:
    total_bytes = 0
    sampled = 0
    with csv_path.open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            total_bytes += len(BSON.encode(convert_row(row)))
            sampled += 1
            if sampled >= sample_size:
                break
    if sampled == 0:
        raise ValueError("Cannot estimate storage from an empty CSV")
    return sampled, round(total_bytes / sampled)


def conservative_required_bytes(avg_bson_bytes: int, expected_rows: int) -> int:
    """Document estimate plus index/WiredTiger headroom; intentionally conservative."""
    return int(avg_bson_bytes * expected_rows * 1.6 + 2 * 1024**3)


def minimum_safe_free_bytes(required_bytes: int) -> int:
    """Keep 15% free-space headroom after the conservative import estimate."""
    return int(required_bytes * 1.15)


def batched(reader: Iterable[dict[str, str]], size: int) -> Iterable[list[dict[str, str]]]:
    batch: list[dict[str, str]] = []
    for row in reader:
        batch.append(row)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


def select_deterministic_subset(row: dict[str, str], every: int | None) -> bool:
    """Select every nth numeric order ID; `every=None` retains all source rows."""
    if every is None:
        return True
    return int(row["order_id"][3:]) % every == 0


def create_indexes(collection) -> list[str]:
    indexes = [
        [("traffic_condition", ASCENDING)], [("weather_condition", ASCENDING)],
        [("location", ASCENDING)], [("restaurant_id", ASCENDING)],
        [("delivery_method", ASCENDING)],
        [("traffic_condition", ASCENDING), ("weather_condition", ASCENDING), ("delivery_distance", ASCENDING)],
    ]
    return [collection.create_index(keys) for keys in indexes]


def write_report(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--estimate-only", action="store_true")
    parser.add_argument("--allow-low-space", action="store_true", help="Permit import despite conservative storage warning")
    parser.add_argument("--sample-size", type=int, default=10_000)
    parser.add_argument("--subset-every", type=int, default=None, help="Import only order IDs divisible by this value")
    parser.add_argument("--report", default="reports/mongodb_import_validation_report.md")
    args = parser.parse_args()
    settings = load_settings()
    mongo_settings = settings["mongodb"]
    if args.subset_every is not None and args.subset_every < 2:
        parser.error("--subset-every must be at least 2")
    expected_rows = EXPECTED_ROWS if args.subset_every is None else EXPECTED_ROWS // args.subset_every
    selection_description = "all source rows" if args.subset_every is None else f"every {args.subset_every}th numeric order_id (order number divisible by {args.subset_every})"
    source = configured_path(settings, "raw_dataset")
    report_path = project_path(args.report)
    client = None
    try:
        sampled, avg_bson = sample_storage_estimate(source, args.sample_size)
        required = conservative_required_bytes(avg_bson, expected_rows)
        minimum_free = minimum_safe_free_bytes(required)
        free = shutil.disk_usage(Path(mongo_settings["data_path"])).free
        client = MongoClient(mongo_settings["uri"], serverSelectionTimeoutMS=5_000)
        client.admin.command("ping")
        database = client[mongo_settings["database"]]
        collection = database[mongo_settings["collection"]]
        existing = collection.estimated_document_count()
        preflight = f"""# MongoDB Import Validation Report

**Timestamp (UTC):** {datetime.now(timezone.utc).isoformat()}  
**MongoDB target:** `{mongo_settings['database']}.{mongo_settings['collection']}`

| Check | Value |
|---|---:|
| CSV source | `{source}` |
| BSON sample documents | {sampled:,} |
| Average BSON document size | {avg_bson:,} bytes |
| Expected source documents | {expected_rows:,} |
| Selection rule | {selection_description} |
| Conservative required storage | {required:,} bytes |
| Minimum free space with 15% safety margin | {minimum_free:,} bytes |
| Free space at MongoDB data path | {free:,} bytes |
| Existing target documents | {existing:,} |
"""
        if args.estimate_only:
            write_report(report_path, preflight + "\n**Status:** estimate-only; no documents or indexes were changed.\n")
            print(f"estimate-only: required={required} free={free} existing={existing}")
            return 0
        if free < minimum_free and not args.allow_low_space:
            raise RuntimeError("Conservative storage estimate exceeds free capacity. Full import was not started; use a representative subset or explicit --allow-low-space approval.")
        processed = upserted = modified = 0
        with source.open(encoding="utf-8", newline="") as handle:
            selected_rows = (row for row in csv.DictReader(handle) if select_deterministic_subset(row, args.subset_every))
            for rows in batched(selected_rows, mongo_settings["batch_size"]):
                operations = [ReplaceOne({"_id": document["order_id"]}, convert_row(document), upsert=True) for document in rows]
                result = collection.bulk_write(operations, ordered=False)
                processed += len(rows)
                upserted += result.upserted_count
                modified += result.modified_count
                if processed % 100_000 == 0:
                    print(f"processed={processed:,} upserted={upserted:,} modified={modified:,}", flush=True)
        index_names = create_indexes(collection)
        final_count = collection.count_documents({})
        status = "passed" if final_count == expected_rows else "failed-count-mismatch"
        write_report(report_path, preflight + f"""
**Status:** {status}

| Import result | Value |
|---|---:|
| Rows processed | {processed:,} |
| New documents upserted | {upserted:,} |
| Existing documents modified | {modified:,} |
| Final document count | {final_count:,} |
| Indexes created/confirmed | {', '.join(index_names)} |

`_id` equals `order_id`; reruns use upserts and cannot add duplicate order documents.
""")
        if status != "passed":
            raise RuntimeError(f"Expected {expected_rows:,} documents but found {final_count:,}")
        print(f"passed: documents={final_count:,} indexes={len(index_names)}")
        return 0
    except (OSError, ValueError, PyMongoError, RuntimeError) as exc:
        write_report(report_path, f"# MongoDB Import Validation Report\n\n**Status:** failed\n\n{exc}\n")
        print(f"failed: {exc}", file=sys.stderr)
        return 1
    finally:
        if client is not None:
            client.close()


if __name__ == "__main__":
    raise SystemExit(main())
