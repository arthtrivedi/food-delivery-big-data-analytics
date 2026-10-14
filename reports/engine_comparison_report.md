# Phase 6 Engine Comparison Report

**Timestamp (UTC):** 2026-10-12T17:47:11.625219+00:00  
**Spark source:** full HDFS dataset (10,000,000 valid rows)  
**MongoDB source:** deterministic every-tenth-order subset (1,000,000 documents)

## Scope statement

Spark values use all 10,000,000 validated source records. MongoDB values use only
the approved, evenly distributed 1,000,000-record deterministic subset. Therefore
the metric comparison documents sampling variation; it is not an exact-equivalence test.

## Measured elapsed time

Spark source read and disk persistence: **245.404 seconds**. Per-analysis
times below measure aggregation execution and result collection after that shared load.
MongoDB times measure the aggregation and result retrieval for its stored subset.

| Shared analysis | Spark full-10M seconds | MongoDB subset-1M seconds |
|---|---:|---:|
| `delay_by_traffic` | 8.051 | 1.851 |
| `delay_by_weather` | 4.244 | 1.615 |
| `delivery_method_performance` | 6.142 | 2.363 |

## Output

Metric-level values, absolute differences, and percent differences are in
`results/engine_comparison.csv`. Counts naturally differ by approximately 10x because
the MongoDB data scope is one tenth of Spark's scope.
