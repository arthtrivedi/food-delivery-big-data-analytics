# Food Delivery Analytics and Optimization

This project analyses a verified 10-million-row food-delivery dataset with HDFS, PySpark, MongoDB, and reproducible charts. Work is intentionally delivered in approval-gated phases.

## Current status

- Phase 1: complete — see `reports/environment_report.md` and `reports/data_quality_report.md`.
- Phase 2: complete — project scaffold and configuration are in place.
- Phase 3: complete — raw CSV ingested once into HDFS, byte-size verified, and read by Spark.
- Phase 4: complete — eight validated Spark aggregate datasets generated from HDFS.
- Phase 5: complete — documented 1M-row MongoDB subset imported and queried.
- Phase 6: complete — scope-aware Spark/MongoDB comparison and timing report generated.
- Phase 7: complete — seven charts generated from saved aggregate outputs.
- Phase 8: complete — final service/artifact validation and project handoff generated.

## Layout

| Path | Purpose |
|---|---|
| `config/settings.json` | Central non-secret paths and service settings |
| `src/ingestion/` | HDFS ingestion code (Phase 3) |
| `src/analytics/` | Spark analytics code (Phase 4) |
| `src/mongodb/` | MongoDB import and aggregation code (Phase 5) |
| `src/visualization/` | Chart generation code (Phase 7) |
| `tests/` | Deterministic tests |
| `results/` | Generated aggregates and charts; ignored by Git |
| `reports/` | Validation and project reports |

## Prerequisites

- Hadoop/HDFS running at `hdfs://localhost:9000`.
- The project virtual environment at `.venv`.
- A usable temporary directory for Spark. For this Windows setup, set `TEMP` and `TMP` before Spark commands.
- MongoDB running locally at `mongodb://localhost:27017/` for Phase 5.

## Phase 2 verification

From PowerShell in this folder:

```powershell
.\.venv\Scripts\Activate.ps1
$env:TEMP = "C:\Users\Asus\AppData\Local\Temp"
$env:TMP = "C:\Users\Asus\AppData\Local\Temp"
python -m unittest discover -s tests -v
```

## Phase 3: HDFS ingestion and verification

Run these commands from a Windows PowerShell session where `hdfs dfs -ls /` already succeeds. The ingestion script does not overwrite an existing final file; it stops on a different-size file or an interrupted staging upload.

```powershell
.\.venv\Scripts\Activate.ps1
python -m src.ingestion.hdfs_ingest --hdfs-bin C:\hadoop-3.3.6\bin\hdfs.cmd
python -m src.ingestion.verify_hdfs_spark --full-count
```

If a prior upload was interrupted after the staging copy completed, do not upload again. Inspect the HDFS staging file and use the explicit recovery mode, which verifies its byte size before renaming it:

```powershell
python -m src.ingestion.hdfs_ingest --hdfs-bin C:\hadoop-3.3.6\bin\hdfs.cmd --finalize-staging
```

## Phase 4: Spark analytics

Run the distributed analytics against the HDFS raw file. It validates the schema, records source and valid row counts, overwrites prior aggregate outputs, and writes eight result datasets plus an execution report.

```powershell
$env:TEMP = "C:\Users\Asus\AppData\Local\Temp"
$env:TMP = "C:\Users\Asus\AppData\Local\Temp"
python -m src.analytics.spark_analytics
```

Outputs appear under `results/` and `reports/spark_analytics_execution_report.md`. The metrics cover traffic, weather, distance, satisfaction, restaurants, locations, delivery methods, and risk combinations. Run the tests before executing the full job:

```powershell
python -m unittest discover -s tests -v
```

See `reports/spark_analytics_results_summary.md` for definitions, business interpretation, and the actual observed results from the verified 10M-row run.

## Phase 5: MongoDB import and queries

First perform the storage preflight. It makes no database changes:

```powershell
python -m src.mongodb.mongo_import --estimate-only
```

Only if its conservative storage estimate fits the free space at the configured MongoDB data path, run the resumable batch import and then aggregation queries:

```powershell
python -m src.mongodb.mongo_import
python -m src.mongodb.mongo_analytics
```

Documents use `order_id` as MongoDB `_id`, and `ReplaceOne(..., upsert=True)` prevents duplicates on repeat imports. The importer never deletes documents. It writes `reports/mongodb_import_validation_report.md`; aggregation CSVs are saved under `results/mongodb/`.

The approved MongoDB-only subset uses exactly 1,000,000 source rows: IDs whose numeric component is divisible by 10. Spark outputs remain based on all 10,000,000 HDFS rows.

```powershell
python -m src.mongodb.mongo_import --subset-every 10
python -m src.mongodb.mongo_analytics
```

## Phase 6: Engine comparison and timing

Run the comparison only after Phase 4 and Phase 5 outputs and services are available:

```powershell
$env:TEMP = "C:\Users\Asus\AppData\Local\Temp"
$env:TMP = "C:\Users\Asus\AppData\Local\Temp"
python -m src.analytics.compare_engines
```

This performs the three common aggregate definitions against the full 10M-row HDFS
source in Spark and the deterministic 1M-row MongoDB subset. It records measured
execution time, values, and scope-aware differences in `results/engine_comparison.csv`
and `reports/engine_comparison_report.md`. It deliberately does not claim exact
numeric equivalence between the two data scopes.

## Phase 7: Visualization

Generate charts entirely from the saved aggregate outputs:

```powershell
python -m src.visualization.generate_charts
```

Seven PNG charts are written to `results/charts/`, with their source and scope
documented in `reports/visualization_report.md`. The Spark/MongoDB comparison chart
is explicitly labeled full-10M versus deterministic-1M subset.

## Phase 8: Final reproducibility and handoff

Run the final validator with HDFS and MongoDB running:

```powershell
python -m src.reproducibility.final_validation --hdfs-bin C:\hadoop-3.3.6\bin\hdfs.cmd
```

It validates the local schema, HDFS byte parity, MongoDB's documented subset and
indexes, saved analytics/charts, and the test suite. It writes
`reports/final_reproducibility_report.md` and `reports/final_project_handoff.md`.

Expected HDFS destination: `/food_delivery/raw/food_delivery_10M.csv`. Reports are written to `reports/hdfs_verification_report.md` and `reports/spark_hdfs_read_report.md`.

For a no-HDFS safety check:

```powershell
python -m src.ingestion.hdfs_ingest --dry-run
```

## Planned execution sequence

1. Validate the environment and local CSV (completed).
2. Validate the project configuration and scaffold (completed).
3. Upload and verify one raw CSV copy in HDFS.
4. Run Spark analytics against the HDFS input and save aggregates.
5. Batch-import data to MongoDB and run equivalent aggregation queries.
6. Compare equivalent Spark and MongoDB results using measured timings.
7. Generate charts from saved aggregates.
8. Run the final reproducibility suite and prepare team handoff materials.

Do not run later-phase commands until their implementation has been reviewed and approved.
