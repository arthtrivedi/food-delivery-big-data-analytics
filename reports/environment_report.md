# Phase 1 — Environment Report

**Project directory:** `D:\BDS\INNOVATIVE`  
**Validation date:** 2026-10-12 (Asia/Kolkata)  
**Scope:** Read-only inspection. No source dataset, Hadoop configuration, or MongoDB configuration was changed.

## Project inventory

| Item | Observed value |
|---|---|
| Primary dataset | `D:\BDS\INNOVATIVE\food_delivery_10M.csv` |
| Dataset size | 1,991,698,363 bytes (1.85 GiB) |
| Archive copy | `food_delivery_10M.zip`, 478,298,887 bytes |
| Small dataset | `food_delivery_dataset.csv`, 3,922,579 bytes |
| Generator source | `generate_10m.py` |
| Existing project structure | Dataset, generator, ZIP, and `.venv` only; no Git executable was available to verify repository state |

## Software verification

| Component | Version / state | Verification result |
|---|---|---|
| Java | OpenJDK/Temurin 8, `1.8.0_492` | `java -version` succeeded |
| Python virtual environment | Python `3.12.1` | `.venv\Scripts\python.exe --version` succeeded |
| PySpark | `3.5.3` | Imported successfully; `pip list` shows `py4j 0.10.9.7` and `pyspark 3.5.3` |
| Spark local session | Working | With `TEMP` and `TMP` set to `C:\Users\Asus\AppData\Local\Temp`, Spark `3.5.3` ran `range(5).count()` and returned `5` |
| Hadoop | `3.3.6` | `hadoop version` succeeded |
| HDFS configured address | `hdfs://localhost:9000` | `hdfs getconf -confKey fs.defaultFS` succeeded |
| HDFS availability | Working on the Windows host | User-host verification on 2026-10-12: port `127.0.0.1:9000` was listening and `hdfs dfs -ls /` listed seven directories. The agent's isolated execution environment could not reach that host loopback endpoint, so its earlier connection-refused result is not treated as an HDFS failure. |
| MongoDB server binary | `8.2.3` | `mongod --version` succeeded |
| MongoDB shell | Not found | Neither `mongosh` nor legacy `mongo` is on PATH |
| MongoDB service/listener | Working | A TCP connection to `127.0.0.1:27017` succeeded |

## Storage capacity

| Drive | Free space |
|---|---:|
| C: | 15.24 GiB |
| D: | 30.84 GiB |
| E: | 38.67 GiB |

The raw CSV is 1.85 GiB. Do not start a full MongoDB import until its data directory and free space are confirmed. BSON documents and indexes need materially more disk than this CSV; reserve at least 6 GiB for a cautious first full-import attempt, plus room for Spark temporary files and outputs. This is a planning estimate, not a measured MongoDB storage result.

## Findings requiring resolution before dependent phases

1. **No existing HDFS copy of the food-delivery dataset was found.** Host-side verification of `/input` found only the unrelated 38-byte `/input/input.txt`. Phase 3 should upload the local CSV once to its dedicated `/food_delivery/raw/` path and verify it.
2. **Spark requires a usable temporary-directory setting in this execution context.** It works when `TEMP` and `TMP` are set to `C:\Users\Asus\AppData\Local\Temp`; use that setting for project commands.
3. **MongoDB is reachable locally.** It can be used with Python at `mongodb://localhost:27017/`; no authentication or security setting was changed.
4. Hadoop emitted a log4j warning because it could not write `C:\hadoop-3.3.6\logs\SecurityAuth-Asus.audit`; its version/configuration commands still succeeded.

## Independent verification commands

Run from PowerShell in `D:\BDS\INNOVATIVE`:

` .\.venv\Scripts\python.exe -m pip list `

` .\.venv\Scripts\python.exe -c "import pyspark; print(pyspark.__version__)" `

` hadoop version `

` hdfs getconf -confKey fs.defaultFS `

` hdfs dfs -ls / `

` mongod --version `

For Spark after fixing the temporary-directory issue:

` .\.venv\Scripts\python.exe -c "from pyspark.sql import SparkSession; s=SparkSession.builder.master('local[1]').appName('check').getOrCreate(); print(s.range(5).count()); s.stop()" `
