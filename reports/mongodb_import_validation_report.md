# MongoDB Import Validation Report

**Timestamp (UTC):** 2026-10-12T17:23:18.040568+00:00  
**MongoDB target:** `food_delivery.orders`

| Check | Value |
|---|---:|
| CSV source | `D:\BDS\INNOVATIVE\food_delivery_10M.csv` |
| BSON sample documents | 10,000 |
| Average BSON document size | 757 bytes |
| Expected source documents | 1,000,000 |
| Selection rule | every 10th numeric order_id (order number divisible by 10) |
| Conservative required storage | 3,358,683,648 bytes |
| Minimum free space with 15% safety margin | 3,862,486,195 bytes |
| Free space at MongoDB data path | 14,794,944,512 bytes |
| Existing target documents | 0 |

**Status:** passed

| Import result | Value |
|---|---:|
| Rows processed | 1,000,000 |
| New documents upserted | 1,000,000 |
| Existing documents modified | 0 |
| Final document count | 1,000,000 |
| Indexes created/confirmed | traffic_condition_1, weather_condition_1, location_1, restaurant_id_1, delivery_method_1, traffic_condition_1_weather_condition_1_delivery_distance_1 |

`_id` equals `order_id`; reruns use upserts and cannot add duplicate order documents.
