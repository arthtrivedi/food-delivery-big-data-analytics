# Spark Analytics Execution Report

**Timestamp (UTC):** 2026-10-12T12:39:56.587422+00:00  
**Input:** `hdfs://localhost:9000/food_delivery/raw/food_delivery_10M.csv`

| Validation check | Actual value |
|---|---:|
| Source rows read from HDFS | 10,000,000 |
| Valid rows used for analytics | 10,000,000 |
| Rows excluded for null/type parsing failure | 0 |

## Output datasets

| Dataset | Result rows | Directory |
|---|---:|---|
| `delay_by_traffic` | 3 | `results/delay_by_traffic/` |
| `delay_by_weather` | 3 | `results/delay_by_weather/` |
| `delay_by_distance` | 3 | `results/delay_by_distance/` |
| `satisfaction_by_delay` | 4 | `results/satisfaction_by_delay/` |
| `restaurant_performance` | 100 | `results/restaurant_performance/` |
| `delay_by_location` | 10 | `results/delay_by_location/` |
| `delivery_method_performance` | 3 | `results/delivery_method_performance/` |
| `delay_risk_combinations` | 27 | `results/delay_risk_combinations/` |

## Definitions

- Delivery delay is `delivery_delay`, measured in minutes.
- Distance is `delivery_distance`, measured in km and grouped as `<5`, `5-<10`, and `10-15` km.
- Customer satisfaction is `customer_satisfaction` on the verified 1–5 scale.
- All result directories are overwritten on repeat runs to prevent duplicate aggregate outputs.
