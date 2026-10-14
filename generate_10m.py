"""
Synthetic Food Delivery Dataset Generator — 10,000,000 rows
============================================================
Generates data in chunks of 500K rows, writing each chunk to CSV
(append mode) so that the full dataset never needs to be in RAM.

Realistic inter-variable relationships are baked in:
  • Higher traffic  →  higher delivery delay (with noise)
  • Bad weather      →  higher delivery delay
  • Longer distance  →  higher delivery delay
  • Better route_efficiency → lower delay
  • Higher food_freshness + packaging_quality → higher satisfaction
  • Excessive delivery delay → lower satisfaction
"""

import csv
import os
import sys
import time
import random
import math
from datetime import date, timedelta

# ── Reproducibility ──────────────────────────────────────────────
SEED = 42
random.seed(SEED)

# ── Constants ────────────────────────────────────────────────────
TOTAL_ROWS       = 10_000_000
CHUNK_SIZE       = 500_000
OUTPUT_FILE      = "food_delivery_10M.csv"

NUM_CUSTOMERS    = 200_000          # realistic repeat-customer pool
NUM_RESTAURANTS  = 100              # restaurant_id 1..100

FOOD_ITEMS = [
    "Pasta", "Whole cake", "Soup", "Cup cake", "Beef pie",
    "Chicken rice", "Cookie", "CoffeeBoba tea", "Chicken wings",
    "Pizza", "Chicken pie", "Taccos", "Salad", "Fried chicken",
    "Briyani rice", "Dumplings", "Sushi", "Shawarma", "Burger",
    "PastrySmoothie", "Burritos",
]
# Weights roughly matching original distribution (Pasta is most popular)
FOOD_WEIGHTS = [
    1884, 958, 948, 944, 934, 934, 930, 922, 918,
    916, 910, 906, 896, 894, 890, 888, 878, 874, 866, 862, 848,
]

DELIVERY_METHODS  = ["Walk", "Bike", "Car"]
DM_WEIGHTS        = [6830, 6598, 6572]

TRAFFIC_CONDITIONS = ["Low", "Medium", "High"]
TC_WEIGHTS         = [6772, 6700, 6528]

WEATHER_CONDITIONS = ["Sunny", "Rainy", "Snowy"]
WC_WEIGHTS         = [6672, 6600, 6728]

ROUTES             = ["Route_1", "Route_2", "Route_3", "Route_4", "Route_5"]
ROUTE_WEIGHTS      = [4114, 3884, 3892, 3974, 4136]

GENDERS            = ["Male", "Female", "Other"]
GENDER_WEIGHTS     = [6566, 6656, 6778]

LOCATIONS = [
    "Ahmedabad", "Kolkata", "Delhi", "Pune", "Jaipur",
    "Chennai", "Mumbai", "Hyderabad", "Bangalore", "Lucknow",
]
LOC_WEIGHTS = [2051, 2032, 2027, 2026, 2013, 1998, 1980, 1973, 1968, 1932]

CUISINES        = ["Asian", "Mexican", "American", "Italian", "Mediterranean"]
CUISINE_WEIGHTS = [4088, 4024, 3978, 3960, 3950]

ORDER_FREQUENCIES   = ["Weekly", "Monthly"]
OF_WEIGHTS          = [10038, 9962]

LOYALTY_OPTIONS     = ["Yes", "No"]
LOYALTY_WEIGHTS     = [10016, 9984]

FOOD_TEMPS          = ["Hot", "Cold", "Warm"]
FT_WEIGHTS          = [6744, 6656, 6600]

FOOD_CONDITIONS     = ["Fair", "Good", "Poor"]
FC_WEIGHTS          = [6728, 6642, 6630]

ROUTE_TYPES         = ["Mixed", "Bike-friendly", "Car-only"]
RT_WEIGHTS          = [6794, 6608, 6598]

# Date range: 2024-01-01 to 2024-12-12
DATE_START = date(2024, 1, 1)
DATE_END   = date(2024, 12, 12)
DATE_RANGE = (DATE_END - DATE_START).days   # 346

COLUMNS = [
    "order_id", "restaurant_id", "food_item", "order_time", "delivery_time",
    "delivery_distance", "order_value", "delivery_method", "traffic_condition",
    "weather_condition", "delivery_delay", "route_taken", "customer_id",
    "age", "gender", "location", "order_history", "customer_rating",
    "preferred_cuisine", "order_frequency", "loyalty_program",
    "food_temperature", "food_freshness", "packaging_quality",
    "food_condition", "customer_satisfaction", "small_route",
    "bike_friendly_route", "route_type", "route_efficiency",
    "traffic_avoidance",
]


# ── Helper: weighted choice (stdlib) ────────────────────────────
def wchoice(population, weights):
    return random.choices(population, weights=weights, k=1)[0]


# ── Pre-generate customer pool ──────────────────────────────────
print("Pre-generating customer pool …")
t0 = time.time()
customers = []
for i in range(1, NUM_CUSTOMERS + 1):
    cid = f"CUST{i:07d}"
    age = random.randint(18, 60)
    gender = wchoice(GENDERS, GENDER_WEIGHTS)
    location = wchoice(LOCATIONS, LOC_WEIGHTS)
    preferred_cuisine = wchoice(CUISINES, CUISINE_WEIGHTS)
    order_frequency = wchoice(ORDER_FREQUENCIES, OF_WEIGHTS)
    loyalty_program = wchoice(LOYALTY_OPTIONS, LOYALTY_WEIGHTS)
    customers.append((cid, age, gender, location, preferred_cuisine,
                       order_frequency, loyalty_program))
print(f"  {NUM_CUSTOMERS:,} customers ready  ({time.time()-t0:.1f}s)")


# ── Clamp helper ────────────────────────────────────────────────
def clamp(val, lo, hi):
    if val < lo:
        return lo
    if val > hi:
        return hi
    return val


# ── Row generator ───────────────────────────────────────────────
def generate_row(order_num):
    """Return a list of field values for one row."""
    # Order ID
    oid = f"ORD{order_num:08d}"

    # Pick a customer (uniform across pool → natural repeat customers)
    cust = customers[random.randint(0, NUM_CUSTOMERS - 1)]
    cid, age, gender, location, pref_cuisine, order_freq, loyalty = cust

    # Restaurant & food
    restaurant_id = random.randint(1, NUM_RESTAURANTS)
    food_item = wchoice(FOOD_ITEMS, FOOD_WEIGHTS)

    # Date (same-day delivery like the original)
    day_offset = random.randint(0, DATE_RANGE)
    order_date = (DATE_START + timedelta(days=day_offset)).isoformat()

    # Delivery distance  — truncated-normal-like via averaging
    # Original: mean≈8.5, std≈3.8, range [2,15]
    dd = clamp(random.gauss(8.5, 3.8), 2.0, 15.0)
    dd = round(dd, 2)

    # Order value — similar distribution [5, 50]
    ov = clamp(random.gauss(27.3, 13.0), 5.0, 49.99)
    ov = round(ov, 2)

    # Delivery method / traffic / weather
    delivery_method   = wchoice(DELIVERY_METHODS, DM_WEIGHTS)
    traffic_condition = wchoice(TRAFFIC_CONDITIONS, TC_WEIGHTS)
    weather_condition = wchoice(WEATHER_CONDITIONS, WC_WEIGHTS)

    # Route info
    route_taken = wchoice(ROUTES, ROUTE_WEIGHTS)
    route_type  = wchoice(ROUTE_TYPES, RT_WEIGHTS)

    # Route efficiency  — with correlation to traffic_avoidance
    # Original: traffic_avoidance=Yes  → mean≈0.90,  No → mean≈0.40
    # Probability of traffic_avoidance ≈ 19.3%
    if random.random() < 0.193:
        traffic_avoidance = "Yes"
        route_eff = clamp(random.gauss(0.90, 0.07), 0.55, 1.0)
    else:
        traffic_avoidance = "No"
        route_eff = clamp(random.gauss(0.40, 0.20), 0.0, 0.95)

    route_eff = round(route_eff, 16)

    # Boolean route features (~50/50 in original)
    small_route         = random.random() < 0.504
    bike_friendly_route = random.random() < 0.4963

    # ── Delivery delay (with realistic relationships) ────────────
    # Base delay ~ N(5, 5)
    delay = random.gauss(5.0, 5.0)

    # Traffic effect
    if traffic_condition == "High":
        delay += random.gauss(3.0, 1.5)
    elif traffic_condition == "Medium":
        delay += random.gauss(1.0, 1.0)
    # Low → no addition

    # Weather effect
    if weather_condition == "Snowy":
        delay += random.gauss(2.0, 1.0)
    elif weather_condition == "Rainy":
        delay += random.gauss(1.5, 1.0)

    # Distance effect (longer → more delay)
    delay += (dd - 8.5) * random.gauss(0.4, 0.15)

    # Route efficiency effect (better → less delay)
    delay -= route_eff * random.gauss(3.0, 1.0)

    # Traffic avoidance bonus
    if traffic_avoidance == "Yes":
        delay -= random.gauss(1.5, 0.5)

    # Clamp to original range [-10, 20]
    delay = clamp(round(delay, 2), -10.0, 20.0)

    # Order history [1, 50]
    order_history = random.randint(1, 50)

    # ── Food quality metrics ─────────────────────────────────────
    food_temperature = wchoice(FOOD_TEMPS, FT_WEIGHTS)
    food_freshness   = random.randint(1, 5)
    packaging_quality = random.randint(1, 5)
    food_condition   = wchoice(FOOD_CONDITIONS, FC_WEIGHTS)

    # ── Customer satisfaction (with realistic relationships) ─────
    # Base ~ 3.0
    sat = 3.0

    # Food quality lifts satisfaction
    sat += (food_freshness - 3) * random.gauss(0.3, 0.1)
    sat += (packaging_quality - 3) * random.gauss(0.25, 0.1)

    # Food condition
    if food_condition == "Good":
        sat += random.gauss(0.4, 0.15)
    elif food_condition == "Poor":
        sat -= random.gauss(0.4, 0.15)

    # Excessive delay hurts satisfaction
    if delay > 10:
        sat -= random.gauss(0.8, 0.3)
    elif delay > 5:
        sat -= random.gauss(0.3, 0.2)
    elif delay < 0:
        sat += random.gauss(0.3, 0.15)

    sat = clamp(round(sat), 1, 5)

    # ── Customer rating — correlated with satisfaction, with noise
    cr = sat + random.gauss(0, 0.8)
    cr = clamp(round(cr), 1, 5)

    return [
        oid, restaurant_id, food_item, order_date, order_date,
        dd, ov, delivery_method, traffic_condition, weather_condition,
        delay, route_taken, cid, age, gender, location,
        order_history, cr, pref_cuisine, order_freq, loyalty,
        food_temperature, food_freshness, packaging_quality,
        food_condition, sat, small_route, bike_friendly_route,
        route_type, route_eff, traffic_avoidance,
    ]


# ── Main: chunked generation ────────────────────────────────────
def main():
    # Remove previous file if exists
    if os.path.exists(OUTPUT_FILE):
        os.remove(OUTPUT_FILE)

    total_written = 0
    num_chunks = math.ceil(TOTAL_ROWS / CHUNK_SIZE)
    wall_start = time.time()

    for chunk_idx in range(num_chunks):
        chunk_start_order = chunk_idx * CHUNK_SIZE + 1
        rows_this_chunk = min(CHUNK_SIZE, TOTAL_ROWS - total_written)
        chunk_end_order = chunk_start_order + rows_this_chunk

        t1 = time.time()
        rows = []
        for order_num in range(chunk_start_order, chunk_end_order):
            rows.append(generate_row(order_num))

        # Write chunk
        write_header = (chunk_idx == 0)
        with open(OUTPUT_FILE, "a", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            if write_header:
                writer.writerow(COLUMNS)
            writer.writerows(rows)

        total_written += rows_this_chunk
        elapsed = time.time() - t1
        overall = time.time() - wall_start
        pct = total_written / TOTAL_ROWS * 100
        print(f"  Chunk {chunk_idx+1}/{num_chunks}: "
              f"{rows_this_chunk:,} rows in {elapsed:.1f}s  |  "
              f"Total: {total_written:,} ({pct:.1f}%)  |  "
              f"Wall: {overall:.0f}s")
        sys.stdout.flush()

    print(f"\n✓ Generation complete — {total_written:,} rows "
          f"in {time.time()-wall_start:.0f}s")
    print(f"  Output: {os.path.abspath(OUTPUT_FILE)}")

    # ── Verification ─────────────────────────────────────────────
    print("\nVerifying …")
    row_count = 0
    order_ids = set()
    with open(OUTPUT_FILE, "r", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)
        for row in reader:
            row_count += 1
            order_ids.add(row[0])
            if row_count % 2_000_000 == 0:
                print(f"  … verified {row_count:,} rows")

    print(f"\n  Total rows     : {row_count:,}")
    print(f"  Unique order IDs: {len(order_ids):,}")
    print(f"  Duplicates     : {row_count - len(order_ids):,}")
    if row_count == TOTAL_ROWS and len(order_ids) == TOTAL_ROWS:
        print("  ✓ PASS — 10,000,000 rows, all order IDs unique.")
    else:
        print("  ✗ FAIL — row count or uniqueness check did not pass.")


if __name__ == "__main__":
    main()
