# Spark Analytics Results Summary

**Input:** `hdfs://localhost:9000/food_delivery/raw/food_delivery_10M.csv`  
**Run:** 2026-10-12  
**Population:** 10,000,000 valid orders

## Calculation definitions and business use

| Result dataset | Calculation | Business use |
|---|---|---|
| `delay_by_traffic` | Mean `delivery_delay` grouped by `traffic_condition` | Quantifies congestion-related delivery risk for dispatch planning. |
| `delay_by_weather` | Mean `delivery_delay` grouped by `weather_condition` | Identifies weather conditions where extra delivery allowance may be needed. |
| `delay_by_distance` | Mean delay for `<5`, `5-<10`, and `10-15` km buckets | Shows how delivery distance relates to delay. |
| `satisfaction_by_delay` | Mean `customer_satisfaction` for delay buckets | Shows the observed association between lateness and satisfaction. |
| `restaurant_performance` | Order volume, mean delay, and mean satisfaction per restaurant | Supports balanced evaluation of demand and delivery performance. |
| `delay_by_location` | Order volume and mean delay per location | Identifies locations for operational investigation. |
| `delivery_method_performance` | Volume, mean delay, and mean satisfaction per delivery method | Compares delivery modes on consistent metrics. |
| `delay_risk_combinations` | Mean delay by traffic, weather, and distance bucket | Prioritizes combinations associated with the longest delays. |

## Observed patterns

- High traffic averaged **7.36 minutes** of delay, compared with **4.39 minutes** under low traffic.
- Snowy weather averaged **6.52 minutes**, rainy weather **6.02 minutes**, and sunny weather **4.53 minutes**.
- Deliveries of 10–15 km averaged **7.22 minutes**, versus **3.63 minutes** for trips under 5 km.
- Average satisfaction declines across delay buckets: **3.30** for early deliveries, **3.00** for 0–<5 minutes, **2.70** for 5–<10 minutes, and **2.21** for 10+ minutes.
- The largest observed risk combination was high traffic, snowy weather, and 10–15 km, with an average delay of **9.68 minutes** across **381,310** orders.

These are observational synthetic-data results. They show associations in this dataset and do not establish causal effects.

## Reproducibility

Run `python -m src.analytics.spark_analytics` from the project directory. It reads the HDFS raw input, validates it, and overwrites aggregate result directories so repeated runs do not append duplicate results.
