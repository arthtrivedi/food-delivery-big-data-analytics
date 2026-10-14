import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.mongodb.mongo_import import conservative_required_bytes, convert_row, minimum_safe_free_bytes, select_deterministic_subset
from src.mongodb.mongo_analytics import PIPELINES


class MongoDBIntegrationTests(unittest.TestCase):
    def test_source_row_converts_to_typed_stable_document(self) -> None:
        row = {"order_id": "ORD00000001", "restaurant_id": "7", "delivery_distance": "4.25", "small_route": "True", "order_time": "2024-01-01"}
        document = convert_row(row)
        self.assertEqual(document["_id"], "ORD00000001")
        self.assertEqual(document["restaurant_id"], 7)
        self.assertEqual(document["delivery_distance"], 4.25)
        self.assertTrue(document["small_route"])
        self.assertEqual(document["order_time"].year, 2024)

    def test_storage_estimate_includes_headroom(self) -> None:
        required = conservative_required_bytes(500, 10_000_000)
        self.assertGreater(required, 5_000_000_000)
        self.assertGreater(minimum_safe_free_bytes(required), required)

    def test_equivalent_aggregation_pipelines_are_defined(self) -> None:
        self.assertEqual(set(PIPELINES), {"delay_by_traffic", "delay_by_weather", "delivery_method_performance"})

    def test_every_tenth_order_id_subset_is_deterministic(self) -> None:
        self.assertTrue(select_deterministic_subset({"order_id": "ORD00000010"}, 10))
        self.assertFalse(select_deterministic_subset({"order_id": "ORD00000011"}, 10))
