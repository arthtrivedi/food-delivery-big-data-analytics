import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))
from pyspark.sql import SparkSession

from src.analytics.spark_analytics import build_analytics, distance_bucket


class SparkAnalyticsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = SparkSession.builder.master("local[2]").appName("spark-analytics-tests").getOrCreate()
        # SQL literals keep this test JVM-native: Windows Python workers are not
        # needed to exercise the DataFrame/Spark SQL analytics implementation.
        cls.orders = cls.spark.sql("""
            SELECT 'ORD00000001' AS order_id, 1 AS restaurant_id, 'Pasta' AS food_item,
                   DATE'2024-01-01' AS order_time, DATE'2024-01-01' AS delivery_time,
                   4.0 AS delivery_distance, 10.0 AS order_value, 'Bike' AS delivery_method,
                   'Low' AS traffic_condition, 'Sunny' AS weather_condition, 1.0 AS delivery_delay,
                   'Route_1' AS route_taken, 'CUST1' AS customer_id, 25 AS age, 'Male' AS gender,
                   'Delhi' AS location, 3 AS order_history, 5 AS customer_rating,
                   'Italian' AS preferred_cuisine, 'Weekly' AS order_frequency, 'Yes' AS loyalty_program,
                   'Hot' AS food_temperature, 5 AS food_freshness, 5 AS packaging_quality,
                   'Good' AS food_condition, 5 AS customer_satisfaction, true AS small_route,
                   true AS bike_friendly_route, 'Mixed' AS route_type, 0.8 AS route_efficiency,
                   'Yes' AS traffic_avoidance
            UNION ALL
            SELECT 'ORD00000002', 1, 'Pasta', DATE'2024-01-01', DATE'2024-01-01',
                   12.0, 20.0, 'Car', 'High', 'Rainy', 11.0, 'Route_2', 'CUST2', 30, 'Female',
                   'Mumbai', 5, 2, 'Italian', 'Monthly', 'No', 'Cold', 2, 2, 'Poor', 2,
                   false, false, 'Car-only', 0.3, 'No'
        """)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_distance_bucket_definitions(self) -> None:
        buckets = {row["order_id"]: row["bucket"] for row in self.orders.withColumn("bucket", distance_bucket()).select("order_id", "bucket").collect()}
        self.assertEqual(buckets["ORD00000001"], "<5 km")
        self.assertEqual(buckets["ORD00000002"], "10-15 km")

    def test_traffic_analysis_uses_distributed_aggregation(self) -> None:
        frames = build_analytics(self.spark, self.orders)
        values = {row["traffic_condition"]: row["average_delivery_delay_minutes"] for row in frames["delay_by_traffic"].collect()}
        self.assertEqual(values, {"High": 11.0, "Low": 1.0})

    def test_restaurant_metrics_include_volume_and_satisfaction(self) -> None:
        row = build_analytics(self.spark, self.orders)["restaurant_performance"].collect()[0]
        self.assertEqual(row["order_count"], 2)
        self.assertEqual(row["average_customer_satisfaction"], 3.5)


if __name__ == "__main__":
    unittest.main()
