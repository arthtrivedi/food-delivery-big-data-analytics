# Project Handoff: Food Delivery Analytics and Optimization

This file records the project state at the end of Phase 5. Read it before changing or rerunning the pipeline.

## Project and environment

- Workspace: `D:\BDS\INNOVATIVE`
- Source dataset: `food_delivery_10M.csv` — 10,000,000 rows, 31 columns, approximately 1.99 GB.
- Always use the local virtual environment:
  ```powershell
  .\.venv\Scripts\python.exe
  ```
- Key installed packages: PySpark 3.5.3 and PyMongo 4.18.3.
- For Spark temporary-directory issues, set `TEMP` and `TMP` to `C:\Users\Asus\AppData\Local\Temp`.
- MongoDB is local and unauthenticated at `mongodb://localhost:27017/`.
- Hadoop is installed at `C:\hadoop-3.3.6`; HDFS is `hdfs://localhost:9000`.
- Start HDFS, when necessary, from an elevated shell with `C:\hadoop-3.3.6\sbin\start-dfs.cmd`; verify using `hdfs dfs -ls /`.

## Important data-scope rule

Spark and HDFS work must use the complete 10M-row dataset.

MongoDB alone uses a documented deterministic 1M-row subset to conserve disk:

- retain an order when the numeric suffix of `order_id` is divisible by 10;
- this is exactly every tenth order ID and is evenly distributed over the source;
- expected MongoDB document count is exactly 1,000,000;
- do not describe MongoDB aggregate values as full-dataset values.

## Completed phases

### Phase 1 — environment and source validation

- Full PySpark quality scan completed on all 10M rows.
- No missing values, invalid categorical values, invalid dates, or invalid numeric values were found.
- `route_efficiency` has 234 scientific-notation values; these are valid numeric values.
- Reports: `reports/environment_report.md`, `reports/data_quality_report.md`.

### Phase 2 — project structure and configuration

- Configuration: `config/settings.json`.
- Loader: `src/config_loader.py`; it resolves project-relative paths and rejects traversal.
- Schema matches the 31 source fields.
- Supporting project layout, tests, README, requirements, and ignore rules were created.

### Phase 3 — HDFS ingestion

- Raw source copied and verified in HDFS at:
  `hdfs://localhost:9000/food_delivery/raw/food_delivery_10M.csv`
- The HDFS byte count matches the local file: 1,991,698,363 bytes.
- PySpark successfully read all 10M HDFS rows.
- Main implementation: `src/ingestion/hdfs_ingest.py`.
- Windows-specific details already handled there: invoke Hadoop `.cmd` via `cmd.exe /d /c`; avoid relying on HDFS `-test`; escape HDFS `-stat %b` as `%%%%b` through batch expansion.

### Phase 4 — complete Spark analytics

- Implementation: `src/analytics/spark_analytics.py`.
- Uses an explicit schema, reads full data from HDFS, validates/drop-null rows, and writes eight CSV result groups.
- Outputs are directly under `results/` (for example, `results/delay_by_traffic/`).
- All 10M rows were valid; no exclusions.
- Key full-data findings:
  - High traffic: 7.36-minute average delay; low traffic: 4.39.
  - Snowy weather: 6.52; sunny: 4.53.
  - 10–15 km deliveries: 7.22; under 5 km: 3.63.
  - Highest delay-risk combination (high traffic, snowy, long distance): 9.68 minutes across 381,310 orders.
- Reports: `reports/spark_analytics_execution_report.md`, `reports/spark_analytics_results_summary.md`.

### Phase 5 — MongoDB subset storage and analytics

- Importer: `src/mongodb/mongo_import.py`.
- Analytics: `src/mongodb/mongo_analytics.py`.
- Run/import command:
  ```powershell
  .\.venv\Scripts\python.exe -m src.mongodb.mongo_import --subset-every 10
  ```
- Estimate-only preflight:
  ```powershell
  .\.venv\Scripts\python.exe -m src.mongodb.mongo_import --subset-every 10 --estimate-only
  ```
- Documents are stored in `food_delivery.orders`; `_id` equals `order_id` and bulk upserts make reruns idempotent.
- Six indexes are confirmed: traffic, weather, location, restaurant, delivery method, and a traffic/weather/distance compound index.
- Completed import facts: 1,000,000 selected/inserted documents; 757-byte average sampled BSON size; 3.36 GB conservative storage estimate; 14.79 GB free at the MongoDB data path at import time.
- MongoDB results command:
  ```powershell
  .\.venv\Scripts\python.exe -m src.mongodb.mongo_analytics
  ```
- MongoDB outputs: `results/mongodb/`.
- MongoDB subset results:
  - High traffic: 7.37-minute average delay.
  - Snowy weather: 6.52.
  - Bike, car, and walk: about 5.67–5.70 minutes.
- Validation report: `reports/mongodb_import_validation_report.md`.

## Verification commands

Use the venv for every command:

```powershell
.\.venv\Scripts\python.exe -m unittest tests.test_mongodb_integration -v
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

MongoDB integration tests currently cover typed conversion, deterministic every-tenth selection, storage headroom calculation, and aggregate pipeline definitions. They passed 4/4 at the Phase 5 handoff.

## Next work

### Phase 6 — engine comparison and timings

- Implementation: `src/analytics/compare_engines.py`.
- It benchmarks the three equivalent aggregate definitions after a shared full-data Spark load and against the 1M MongoDB subset: traffic, weather, and delivery-method performance.
- It produces `results/engine_comparison.csv` and `reports/engine_comparison_report.md`.
- Every output row identifies Spark's full-10M value and MongoDB's deterministic-1M value, so numerical differences are correctly presented as sampling variation rather than failures.
- Completed live benchmark: shared Spark source load/persistence took 245.404 seconds. Spark vs MongoDB aggregation timings were traffic 8.051 vs 1.851 seconds, weather 4.244 vs 1.615 seconds, and delivery method 6.142 vs 2.363 seconds.
- The largest observed average-delay difference was 0.03 minutes (Car delivery method); counts are about 90% lower in MongoDB as expected from its one-tenth scope.

### Phase 7 — visualization

- Implementation: `src/visualization/generate_charts.py`.
- Seven validated PNGs are in `results/charts/`; the generator reads saved aggregate CSVs only and does not rescan raw data.
- The set covers delay by traffic/weather, distance, satisfaction, location, delivery method, a traffic/weather/distance risk heatmap, and the explicitly scope-labeled Spark/MongoDB delay comparison.
- Report: `reports/visualization_report.md`.

### Phase 8 — final reproducibility and handoff

- Implementation: `src/reproducibility/final_validation.py`.
- Live final validation passed on 2026-10-12: local 31-column source (1,991,698,363 bytes), byte-identical HDFS copy, 1,000,000 MongoDB documents with six secondary indexes, eight Spark aggregates, three MongoDB aggregates, seven charts, and 24 automated tests in 28.999 seconds.
- Final reports: `reports/final_reproducibility_report.md` and `reports/final_project_handoff.md`.
- In this environment invoke the validator with `--hdfs-bin C:\hadoop-3.3.6\bin\hdfs.cmd`; the agent shell may not inherit `hdfs` in PATH.

## Safety notes

- Do not delete or overwrite the raw CSV, HDFS source, or existing result/report directories without explicit user approval.
- The working tree may not have Git available in PATH; do not assume Git commands will work.
- The workspace can be under a read-only agent sandbox. Escalated project write access may be required to run scripts that write reports/results or to modify files.
- All planned phases are complete. Preserve the established full-10M Spark/HDFS versus deterministic-1M MongoDB scope distinction in any future changes.
