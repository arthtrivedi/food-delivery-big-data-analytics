# Final Project Handoff

## Delivered pipeline

1. Validated the 10M-row local source and recorded data quality findings.
2. Ingested one byte-verified raw CSV copy into HDFS.
3. Produced eight distributed Spark aggregate datasets from all 10M HDFS rows.
4. Imported a deterministic, evenly distributed 1M-row MongoDB subset with stable
   `order_id`-based upserts and six indexes.
5. Compared the three shared aggregate definitions with measured timings while
   preserving the 10M-versus-1M scope distinction.
6. Generated seven charts entirely from saved aggregate outputs.

## Essential commands

```powershell
# Activate the verified environment
.\.venv\Scripts\Activate.ps1

# Re-run individual stages when their inputs/services are available
python -m src.analytics.spark_analytics
python -m src.mongodb.mongo_import --subset-every 10
python -m src.mongodb.mongo_analytics
python -m src.analytics.compare_engines
python -m src.visualization.generate_charts
python -m src.reproducibility.final_validation --hdfs-bin C:\hadoop-3.3.6\bin\hdfs.cmd
```

For Spark commands on this Windows host, set `TEMP` and `TMP` to
`C:\Users\Asus\AppData\Local\Temp` first. HDFS must be running and reachable at
`hdfs://localhost:9000`; MongoDB must be running at `mongodb://localhost:27017/`.

## Scope and interpretation

- Spark/HDFS results are full-population 10M-row results.
- MongoDB results are from the deterministic 1M-row subset only.
- The engine comparison is intentionally scope-labeled. Its small mean differences
  are sampling variation, and its roughly 90% count differences are expected.

See `AGENTS.md` for the detailed operational handoff and `reports/` for validation,
analytics, comparison, visualization, and final reproducibility reports.
