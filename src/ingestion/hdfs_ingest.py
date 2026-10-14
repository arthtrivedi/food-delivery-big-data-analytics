"""Safely ingest the verified raw CSV into HDFS exactly once."""

from __future__ import annotations

import argparse
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

from src.config_loader import configured_path, load_settings, project_path


FAILURE_MARKERS = ("connection refused", "call from", "exception", "error:")


class HdfsCommandError(RuntimeError):
    """Raised when an HDFS command cannot be trusted as successful."""


def remote_file_path(raw_dir: str, filename: str) -> str:
    return f"{raw_dir.rstrip('/')}/{filename}"


def staging_file_path(remote_path: str) -> str:
    return f"{remote_path}.uploading"


def has_failure_output(output: str) -> bool:
    return any(marker in output.lower() for marker in FAILURE_MARKERS)


class HdfsClient:
    def __init__(self, executable: str = "hdfs") -> None:
        self.executable = executable

    def command(self, *arguments: str) -> list[str]:
        executable_path = Path(self.executable)
        if executable_path.suffix.lower() in {".cmd", ".bat"}:
            # cmd.exe and Hadoop's batch launcher each expand `%...%` once.
            # HDFS stat format strings therefore need four percent signs per literal `%`.
            escaped_arguments = [argument.replace("%", "%%%%") for argument in arguments]
            return ["cmd.exe", "/d", "/c", self.executable, *escaped_arguments]
        return [self.executable, *arguments]

    def run(self, *arguments: str, allow_nonzero: bool = False) -> subprocess.CompletedProcess[str]:
        command = self.command(*arguments)
        completed = subprocess.run(command, capture_output=True, text=True, check=False)
        combined = f"{completed.stdout}\n{completed.stderr}".strip()
        if (completed.returncode != 0 and not allow_nonzero) or has_failure_output(combined):
            raise HdfsCommandError(f"HDFS command failed: {' '.join(command)}\n{combined}")
        return completed

    def exists(self, remote_path: str) -> bool:
        # `hdfs dfs -test` on this Windows launcher reports zero for a missing file.
        # `-ls` provides an explicit, parseable missing-path diagnostic instead.
        command = self.command("dfs", "-ls", remote_path)
        completed = subprocess.run(command, capture_output=True, text=True, check=False)
        combined = f"{completed.stdout}\n{completed.stderr}".strip()
        if "no such file or directory" in combined.lower() or "not found" in combined.lower():
            return False
        if completed.returncode != 0 or has_failure_output(combined):
            raise HdfsCommandError(f"Could not test HDFS path: {remote_path}")
        return True

    def verify_connection(self) -> None:
        """Fail early when the Windows HDFS wrapper masks `-test` failures."""
        self.run("dfs", "-ls", "/")

    def size_bytes(self, remote_path: str) -> int:
        completed = self.run("dfs", "-stat", "%b", remote_path)
        try:
            return int(completed.stdout.strip())
        except ValueError as exc:
            raise HdfsCommandError(f"Could not parse byte size for {remote_path}: {completed.stdout!r}") from exc


def report_text(status: str, local_file: Path, remote_path: str, local_size: int, remote_size: int | None, detail: str) -> str:
    timestamp = datetime.now(timezone.utc).isoformat()
    remote_size_text = "not available" if remote_size is None else f"{remote_size:,} bytes"
    return f"""# HDFS Ingestion Verification Report

**Timestamp (UTC):** {timestamp}  
**Status:** {status}

| Check | Value |
|---|---|
| Local source | `{local_file}` |
| Local byte size | {local_size:,} bytes |
| HDFS destination | `{remote_path}` |
| HDFS byte size | {remote_size_text} |

## Detail

{detail}

## Safety behavior

- Existing final HDFS files are never overwritten by default.
- Uploads first use `{staging_file_path(remote_path)}` and are renamed only after byte-size verification.
- If an interrupted staging file exists, the script stops for manual review rather than deleting it.
"""


def write_report(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def ingest(settings: dict, client: HdfsClient, dry_run: bool = False, finalize_staging: bool = False) -> tuple[str, str]:
    local_file = configured_path(settings, "raw_dataset")
    if not local_file.is_file():
        raise FileNotFoundError(f"Configured dataset does not exist: {local_file}")

    local_size = local_file.stat().st_size
    hdfs = settings["hdfs"]
    remote_path = remote_file_path(hdfs["raw_dir"], local_file.name)
    staging_path = staging_file_path(remote_path)

    if dry_run:
        return "dry-run", f"Would create {hdfs['raw_dir']} and {hdfs['processed_dir']} then upload {local_file.name} to {remote_path}."

    client.verify_connection()
    client.run("dfs", "-mkdir", "-p", hdfs["raw_dir"], hdfs["processed_dir"])
    if client.exists(remote_path):
        remote_size = client.size_bytes(remote_path)
        if remote_size == local_size:
            return "skipped-existing-match", "Final HDFS file already exists and its byte size matches the local source."
        raise HdfsCommandError(
            f"Final HDFS file already exists with a different size ({remote_size} versus {local_size}). "
            "It was not overwritten. Inspect it and choose an explicit recovery action."
        )
    if client.exists(staging_path):
        if finalize_staging:
            staged_size = client.size_bytes(staging_path)
            if staged_size != local_size:
                raise HdfsCommandError(
                    f"Existing staging file size mismatch ({staged_size} versus {local_size}). It was not renamed."
                )
            client.run("dfs", "-mv", staging_path, remote_path)
            final_size = client.size_bytes(remote_path)
            if final_size != local_size:
                raise HdfsCommandError(f"Final HDFS size mismatch after recovery ({final_size} versus {local_size}).")
            return "finalized-existing-staging", "Existing staging file matched the local source and was safely renamed to the final path."
        raise HdfsCommandError(
            f"Staging file already exists: {staging_path}. It may be a partial prior upload and was not deleted. "
            "Re-run with --finalize-staging only after reviewing it."
        )

    client.run("dfs", "-copyFromLocal", str(local_file), staging_path)
    staged_size = client.size_bytes(staging_path)
    if staged_size != local_size:
        raise HdfsCommandError(
            f"Staging file size mismatch ({staged_size} versus {local_size}). It was not renamed to the final path."
        )
    client.run("dfs", "-mv", staging_path, remote_path)
    final_size = client.size_bytes(remote_path)
    if final_size != local_size:
        raise HdfsCommandError(f"Final HDFS size mismatch ({final_size} versus {local_size}).")
    return "uploaded-and-verified", "Upload completed through a staging path and final HDFS byte size matches the local source."


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hdfs-bin", default="hdfs", help="HDFS executable path or command name")
    parser.add_argument("--dry-run", action="store_true", help="Validate local settings without contacting HDFS")
    parser.add_argument("--finalize-staging", action="store_true", help="Verify and rename an existing staging file; never uploads again")
    parser.add_argument("--report", default="reports/hdfs_verification_report.md", help="Project-relative report path")
    args = parser.parse_args()

    settings = load_settings()
    local_file = configured_path(settings, "raw_dataset")
    remote_path = remote_file_path(settings["hdfs"]["raw_dir"], local_file.name)
    local_size = local_file.stat().st_size if local_file.exists() else 0
    report_path = project_path(args.report)
    try:
        client = HdfsClient(args.hdfs_bin)
        status, detail = ingest(settings, client, dry_run=args.dry_run, finalize_staging=args.finalize_staging)
        remote_size = None if args.dry_run else client.size_bytes(remote_path)
        write_report(report_path, report_text(status, local_file, remote_path, local_size, remote_size, detail))
        print(f"{status}: {detail}")
        print(f"Report: {report_path}")
        return 0
    except Exception as exc:
        write_report(report_path, report_text("failed", local_file, remote_path, local_size, None, str(exc)))
        print(f"failed: {exc}", file=sys.stderr)
        print(f"Report: {report_path}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
