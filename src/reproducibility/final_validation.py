"""Validate the persisted Phase 1-7 deliverables and write final handoff reports."""

from __future__ import annotations

import argparse
import csv
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

from pymongo import MongoClient

from src.config_loader import configured_path, load_settings
from src.ingestion.hdfs_ingest import HdfsClient, remote_file_path


SPARK_ANALYSES = (
    "delay_by_traffic", "delay_by_weather", "delay_by_distance", "satisfaction_by_delay",
    "restaurant_performance", "delay_by_location", "delivery_method_performance", "delay_risk_combinations",
)
MONGO_ANALYSES = ("delay_by_traffic.csv", "delay_by_weather.csv", "delivery_method_performance.csv")
CHARTS = (
    "01_delay_by_conditions.png", "02_delay_by_distance.png", "03_satisfaction_by_delay.png",
    "04_delay_by_location.png", "05_delivery_method_performance.png", "06_delay_risk_heatmap.png",
    "07_spark_mongodb_delay_comparison.png",
)


def single_spark_csv(results_dir: Path, analysis: str) -> Path:
    matches = list((results_dir / analysis).glob("part-*.csv"))
    if len(matches) != 1:
        raise ValueError(f"{analysis}: expected one part CSV, found {len(matches)}")
    return matches[0]


def validate_artifacts(results_dir: Path) -> dict[str, str]:
    details: dict[str, str] = {}
    for analysis in SPARK_ANALYSES:
        path = single_spark_csv(results_dir, analysis)
        with path.open(encoding="utf-8", newline="") as handle:
            if not csv.DictReader(handle).fieldnames:
                raise ValueError(f"{analysis}: CSV has no header")
        details[analysis] = path.name
    for name in MONGO_ANALYSES:
        path = results_dir / "mongodb" / name
        if not path.is_file() or path.stat().st_size == 0:
            raise FileNotFoundError(f"Missing MongoDB aggregate: {path}")
    comparison = results_dir / "engine_comparison.csv"
    with comparison.open(encoding="utf-8", newline="") as handle:
        comparison_rows = list(csv.DictReader(handle))
    if len(comparison_rows) != 21:
        raise ValueError(f"Expected 21 engine comparison rows, found {len(comparison_rows)}")
    for name in CHARTS:
        path = results_dir / "charts" / name
        if not path.is_file() or path.stat().st_size < 1_000:
            raise FileNotFoundError(f"Missing or too-small chart: {path}")
    return details


def run_tests(project_root: Path) -> tuple[int, str]:
    completed = subprocess.run(
        [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
        cwd=project_root, capture_output=True, text=True, check=False,
    )
    return completed.returncode, f"{completed.stdout}\n{completed.stderr}".strip()


def write_final_report(path: Path, checks: list[tuple[str, str]], test_status: str) -> None:
    rows = "\n".join(f"| {name} | {status} |" for name, status in checks)
    path.write_text(f"""# Final Reproducibility Report

**Timestamp (UTC):** {datetime.now(timezone.utc).isoformat()}

| Verification | Result |
|---|---|
{rows}

## Test suite

{test_status}

All analytics source data remains immutable: Spark uses the complete 10M-row HDFS
CSV, while MongoDB intentionally stores only the documented deterministic 1M-row
subset (order-number divisible by 10).
""", encoding="utf-8")


def write_handoff(path: Path) -> None:
    path.write_text("""# Final Project Handoff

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
.\\.venv\\Scripts\\Activate.ps1

# Re-run individual stages when their inputs/services are available
python -m src.analytics.spark_analytics
python -m src.mongodb.mongo_import --subset-every 10
python -m src.mongodb.mongo_analytics
python -m src.analytics.compare_engines
python -m src.visualization.generate_charts
python -m src.reproducibility.final_validation --hdfs-bin C:\\hadoop-3.3.6\\bin\\hdfs.cmd
```

For Spark commands on this Windows host, set `TEMP` and `TMP` to
`C:\\Users\\Asus\\AppData\\Local\\Temp` first. HDFS must be running and reachable at
`hdfs://localhost:9000`; MongoDB must be running at `mongodb://localhost:27017/`.

## Scope and interpretation

- Spark/HDFS results are full-population 10M-row results.
- MongoDB results are from the deterministic 1M-row subset only.
- The engine comparison is intentionally scope-labeled. Its small mean differences
  are sampling variation, and its roughly 90% count differences are expected.

See `AGENTS.md` for the detailed operational handoff and `reports/` for validation,
analytics, comparison, visualization, and final reproducibility reports.
""", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hdfs-bin", default="hdfs", help="HDFS executable (default: hdfs on PATH)")
    parser.add_argument("--skip-tests", action="store_true", help="Skip unit suite; service/artifact checks still run")
    args = parser.parse_args()
    settings = load_settings()
    project_root = configured_path(settings, "raw_dataset").parent
    results_dir = configured_path(settings, "results_dir")
    reports_dir = configured_path(settings, "reports_dir")
    checks: list[tuple[str, str]] = []
    try:
        raw = configured_path(settings, "raw_dataset")
        with raw.open(encoding="utf-8", newline="") as handle:
            fields = next(csv.reader(handle))
        if fields != settings["schema"]["columns"]:
            raise ValueError("Local source header differs from the configured 31-column schema")
        local_size = raw.stat().st_size
        checks.append(("Local source schema and bytes", f"passed — 31 columns, {local_size:,} bytes"))

        remote = remote_file_path(settings["hdfs"]["raw_dir"], raw.name)
        hdfs_size = HdfsClient(args.hdfs_bin).size_bytes(remote)
        if hdfs_size != local_size:
            raise ValueError(f"HDFS byte mismatch: local={local_size}, HDFS={hdfs_size}")
        checks.append(("HDFS raw source parity", f"passed — {hdfs_size:,} bytes at {remote}"))

        client = MongoClient(settings["mongodb"]["uri"], serverSelectionTimeoutMS=5_000)
        try:
            collection = client[settings["mongodb"]["database"]][settings["mongodb"]["collection"]]
            document_count = collection.count_documents({})
            index_count = len(list(collection.list_indexes())) - 1  # excludes implicit _id index
        finally:
            client.close()
        if document_count != 1_000_000 or index_count < 6:
            raise ValueError(f"MongoDB expected 1,000,000 docs and >=6 secondary indexes; found {document_count:,} docs and {index_count} indexes")
        checks.append(("MongoDB deterministic subset", f"passed — {document_count:,} documents, {index_count} secondary indexes"))

        artifacts = validate_artifacts(results_dir)
        checks.append(("Saved Spark, MongoDB, comparison, and chart artifacts", f"passed — {len(artifacts)} Spark aggregates, 3 MongoDB aggregates, 7 charts"))
        if args.skip_tests:
            test_status = "Skipped by --skip-tests."
        else:
            code, output = run_tests(project_root)
            if code != 0:
                raise RuntimeError(f"Unit suite failed (exit {code}):\n{output[-4_000:]}")
            passed_line = next((line.strip() for line in output.splitlines() if line.strip().startswith("Ran ")), "Unit suite passed")
            test_status = f"passed — {passed_line}"
        checks.append(("Automated unit suite", test_status))
        reports_dir.mkdir(parents=True, exist_ok=True)
        write_final_report(reports_dir / "final_reproducibility_report.md", checks, test_status)
        write_handoff(reports_dir / "final_project_handoff.md")
        print("passed: final reproducibility checks completed")
        return 0
    except Exception as exc:
        reports_dir.mkdir(parents=True, exist_ok=True)
        checks.append(("Final validation", f"failed — {exc}"))
        write_final_report(reports_dir / "final_reproducibility_report.md", checks, "not completed")
        print(f"failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
