import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.analytics.compare_engines import COMPARISONS, comparison_rows


class EngineComparisonTests(unittest.TestCase):
    def test_shared_analyses_match_mongodb_definitions(self) -> None:
        self.assertEqual(set(COMPARISONS), {"delay_by_traffic", "delay_by_weather", "delivery_method_performance"})

    def test_comparison_is_metric_level_and_scope_aware(self) -> None:
        rows = comparison_rows(
            "delay_by_traffic",
            [{"traffic_condition": "High", "order_count": 100, "average_delivery_delay_minutes": 7.0}],
            [{"traffic_condition": "High", "order_count": 10, "average_delivery_delay_minutes": 7.2}],
        )
        count_row = next(row for row in rows if row["metric"] == "order_count")
        delay_row = next(row for row in rows if row["metric"] == "average_delivery_delay_minutes")
        self.assertEqual(count_row["mongodb_minus_spark"], -90.0)
        self.assertAlmostEqual(delay_row["percent_difference_vs_spark"], 2.857142857)
        self.assertIn("deterministic 1M-row subset", delay_row["comparison_note"])
