"""Verify that Spark can read the raw CSV from HDFS."""

from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timezone

from src.config_loader import configured_path, load_settings, project_path
from src.ingestion.hdfs_ingest import remote_file_path


def write_report(path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--full-count", action="store_true", help="Count every HDFS record after confirming schema")
    parser.add_argument("--report", default="reports/spark_hdfs_read_report.md", help="Project-relative report path")
    args = parser.parse_args()
    settings = load_settings()
    os.environ.setdefault("TEMP", settings["spark"]["temp_dir"])
    os.environ.setdefault("TMP", settings["spark"]["temp_dir"])
    hdfs = settings["hdfs"]
    remote_path = remote_file_path(hdfs["raw_dir"], configured_path(settings, "raw_dataset").name)
    input_uri = f"{hdfs['base_uri']}{remote_path}"
    report_path = project_path(args.report)
    spark = None
    try:
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.master(settings["spark"]["master"]).appName("hdfs-spark-read-verification").getOrCreate()
        frame = spark.read.option("header", "true").option("mode", "FAILFAST").csv(input_uri)
        columns_match = frame.columns == settings["schema"]["columns"]
        sample_rows = frame.limit(1).count()
        if not columns_match or sample_rows != 1:
            raise RuntimeError(f"Unexpected HDFS schema or unreadable input: columns_match={columns_match}, sample_rows={sample_rows}")
        total_rows = frame.count() if args.full_count else "not requested"
        text = f"""# Spark HDFS Read Verification Report

**Timestamp (UTC):** {datetime.now(timezone.utc).isoformat()}  
**Status:** passed

| Check | Value |
|---|---|
| HDFS input | `{input_uri}` |
| Schema matches verified 31-column schema | {columns_match} |
| Sample rows read | {sample_rows} |
| Full row count | {total_rows} |
"""
        write_report(report_path, text)
        print(f"passed: schema verified; full row count: {total_rows}")
        return 0
    except Exception as exc:
        write_report(report_path, f"# Spark HDFS Read Verification Report\n\n**Status:** failed\n\n{exc}\n")
        print(f"failed: {exc}", file=sys.stderr)
        return 1
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
