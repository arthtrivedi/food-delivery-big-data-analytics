# Final Reproducibility Report

**Timestamp (UTC):** 2026-10-12T18:01:27.626361+00:00

| Verification | Result |
|---|---|
| Local source schema and bytes | passed — 31 columns, 1,991,698,363 bytes |
| HDFS raw source parity | passed — 1,991,698,363 bytes at /food_delivery/raw/food_delivery_10M.csv |
| MongoDB deterministic subset | passed — 1,000,000 documents, 6 secondary indexes |
| Saved Spark, MongoDB, comparison, and chart artifacts | passed — 8 Spark aggregates, 3 MongoDB aggregates, 7 charts |
| Automated unit suite | passed — Ran 24 tests in 28.979s |

## Test suite

passed — Ran 24 tests in 28.979s

All analytics source data remains immutable: Spark uses the complete 10M-row HDFS
CSV, while MongoDB intentionally stores only the documented deterministic 1M-row
subset (order-number divisible by 10).
