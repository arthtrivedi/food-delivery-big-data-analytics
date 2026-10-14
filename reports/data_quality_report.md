# Phase 1 — Dataset Validation Report

**Dataset:** `D:\BDS\INNOVATIVE\food_delivery_10M.csv`  
**File size:** 1,991,698,363 bytes (1.85 GiB)  
**Validation date:** 2026-10-12 (Asia/Kolkata)

## File format and schema

| Check | Result |
|---|---|
| Delimiter | Comma (`,`) |
| Header | Present |
| Column count | 31 |
| Data records | 10,000,000 |
| Physical lines | 10,000,001 (header plus data) |
| Encoding | UTF-8-compatible text; no byte-order-mark result was captured by the constrained inspection runtime |
| Expected generator schema | Matches `generate_10m.py` exactly |

### Columns

`order_id`, `restaurant_id`, `food_item`, `order_time`, `delivery_time`, `delivery_distance`, `order_value`, `delivery_method`, `traffic_condition`, `weather_condition`, `delivery_delay`, `route_taken`, `customer_id`, `age`, `gender`, `location`, `order_history`, `customer_rating`, `preferred_cuisine`, `order_frequency`, `loyalty_program`, `food_temperature`, `food_freshness`, `packaging_quality`, `food_condition`, `customer_satisfaction`, `small_route`, `bike_friendly_route`, `route_type`, `route_efficiency`, `traffic_avoidance`

## Completed full-file validation

A Node.js streaming scan processed every record without loading the CSV into local memory.

| Check | Actual result | Status |
|---|---:|---|
| Data rows | 10,000,000 | Pass |
| Fields per data row | 31 required; 0 width failures | Pass |
| First order ID | `ORD00000001` | Pass |
| Last order ID | `ORD10000000` | Pass |
| Order-ID sequence failures | 0 | Pass |
| Duplicate/missing order IDs | 0 inferred from the complete contiguous sequence | Pass |

The contiguous order-ID test is valid for this generated file because each expected value (`ORD` plus the one-based row number, padded to eight digits) was checked against all 10,000,000 rows. A duplicate would necessarily create a sequence failure.

## Sample records

The first five records were read successfully. The first record begins:

`ORD00000001,26,Salad,2024-11-16,2024-11-16,5.15,28.26,Car,Medium,Rainy,-3.4,...`

The final record begins:

`ORD10000000,24,Chicken wings,2024-02-25,2024-02-25,6.63,20.98,Car,Low,Snowy,6.29,...`

## Completed full-dataset quality scan

A PySpark 3.5.3 job read all 10,000,000 records through 15 local partitions. The reproducible scan source and captured console output are retained as `reports/.phase1_quality_scan.py` and `reports/phase1_quality_scan_output.txt`.

| Check | Actual result | Status |
|---|---:|---|
| Missing values across all 31 columns | 0 | Pass |
| Invalid order or delivery date values | 0 | Pass |
| Invalid categorical values across 15 checked domains | 0 | Pass |
| Non-numeric values in required numeric columns | 0 | Pass |
| Numeric ranges | Match generator bounds | Pass |

Verified numeric bounds include restaurant ID 1–100, delivery distance 2–15, order value 5–49.99, delivery delay -10–20, age 18–60, ratings/satisfaction 1–5, and route efficiency 0–1.

The first decimal-only pattern flagged 234 `route_efficiency` representations. Inspection showed valid scientific-notation values, such as `4.2369171923e-05`; a full-column `double` cast reported 0 failures. These are valid numeric values, not malformed records.

## Independent verification commands

Run from PowerShell in `D:\BDS\INNOVATIVE`:

` cmd.exe /c 'find /v /c "" < "D:\BDS\INNOVATIVE\food_delivery_10M.csv"' `

` Get-Content -LiteralPath .\food_delivery_10M.csv -TotalCount 6 `

` Get-Content -LiteralPath .\food_delivery_10M.csv -Tail 3 `

## Phase 1 outcome

The dataset location, size, 31-column schema, record count, row-width consistency, order-ID integrity, completeness, type validity, category validity, and date validity are verified. Spark and MongoDB local connectivity are verified. HDFS is verified on the Windows host through a successful `hdfs dfs -ls /` result. `/input` contains only an unrelated 38-byte `input.txt`, so the food-delivery CSV is not already in HDFS.
