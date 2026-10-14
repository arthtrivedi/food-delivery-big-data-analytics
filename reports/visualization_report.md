# Phase 7 Visualization Report

**Timestamp (UTC):** 2026-10-12T17:52:51.080325+00:00

Seven reproducible PNG charts were generated from saved aggregate CSV files; the raw
10M-row CSV was not reread. Charts 1-6 use full-dataset Spark aggregates. Chart 7
explicitly compares Spark's full 10M rows with MongoDB's deterministic 1M-row subset.
It is labeled by scope and must not be interpreted as a full-dataset engine comparison.

| Chart | Source |
|---|---|
| `01_delay_by_conditions.png` | Saved aggregate results |
| `02_delay_by_distance.png` | Saved aggregate results |
| `03_satisfaction_by_delay.png` | Saved aggregate results |
| `04_delay_by_location.png` | Saved aggregate results |
| `05_delivery_method_performance.png` | Saved aggregate results |
| `06_delay_risk_heatmap.png` | Saved aggregate results |
| `07_spark_mongodb_delay_comparison.png` | Saved aggregate results |
