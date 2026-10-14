import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, trim, to_date, min, max

spark = SparkSession.builder.master("local[2]").appName("phase1-full-quality-scan").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
print("QUALITY_SCAN_STARTED", flush=True)

df = spark.read.option("header", "true").option("mode", "PERMISSIVE").csv("food_delivery_10M.csv")

categories = {
    "delivery_method": ["Walk", "Bike", "Car"],
    "traffic_condition": ["Low", "Medium", "High"],
    "weather_condition": ["Sunny", "Rainy", "Snowy"],
    "route_taken": ["Route_1", "Route_2", "Route_3", "Route_4", "Route_5"],
    "gender": ["Male", "Female", "Other"],
    "location": ["Ahmedabad", "Kolkata", "Delhi", "Pune", "Jaipur", "Chennai", "Mumbai", "Hyderabad", "Bangalore", "Lucknow"],
    "preferred_cuisine": ["Asian", "Mexican", "American", "Italian", "Mediterranean"],
    "order_frequency": ["Weekly", "Monthly"],
    "loyalty_program": ["Yes", "No"],
    "food_temperature": ["Hot", "Cold", "Warm"],
    "food_condition": ["Fair", "Good", "Poor"],
    "route_type": ["Mixed", "Bike-friendly", "Car-only"],
    "traffic_avoidance": ["Yes", "No"],
    "small_route": ["True", "False"],
    "bike_friendly_route": ["True", "False"],
}
numeric = ["restaurant_id", "delivery_distance", "order_value", "delivery_delay", "age", "order_history", "customer_rating", "food_freshness", "packaging_quality", "customer_satisfaction", "route_efficiency"]

missing = [count(when(col(c).isNull() | (trim(col(c)) == ""), 1)).alias(f"missing__{c}") for c in df.columns]
invalid_numbers = [count(when(col(c).isNotNull() & (trim(col(c)) != "") & (~col(c).rlike(r"^-?\d+(\.\d+)?$")), 1)).alias(f"badnum__{c}") for c in numeric]
invalid_categories = [count(when(col(c).isNotNull() & (trim(col(c)) != "") & (~col(c).isin(values)), 1)).alias(f"badcat__{c}") for c, values in categories.items()]
invalid_dates = [count(when(col(c).isNotNull() & (trim(col(c)) != "") & to_date(col(c), "yyyy-MM-dd").isNull(), 1)).alias(f"baddate__{c}") for c in ["order_time", "delivery_time"]]
bounds = [min(col(c).cast("double")).alias(f"min__{c}") for c in numeric] + [max(col(c).cast("double")).alias(f"max__{c}") for c in numeric]

result = df.agg(count("*").alias("row_count"), *missing, *invalid_numbers, *invalid_categories, *invalid_dates, *bounds).collect()[0].asDict()
print(json.dumps(result, sort_keys=True), flush=True)
spark.stop()
print("QUALITY_SCAN_FINISHED", flush=True)
