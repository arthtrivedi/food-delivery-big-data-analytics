import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.ingestion.hdfs_ingest import HdfsClient, HdfsCommandError, has_failure_output, remote_file_path, staging_file_path


class HdfsIngestionTests(unittest.TestCase):
    def test_remote_path_has_one_separator(self) -> None:
        self.assertEqual(remote_file_path("/food_delivery/raw/", "orders.csv"), "/food_delivery/raw/orders.csv")

    def test_staging_path_is_distinct(self) -> None:
        final = "/food_delivery/raw/orders.csv"
        self.assertEqual(staging_file_path(final), "/food_delivery/raw/orders.csv.uploading")
        self.assertNotEqual(final, staging_file_path(final))

    def test_connection_failure_output_is_detected(self) -> None:
        self.assertTrue(has_failure_output("Call From host to localhost:9000 failed on connection exception"))

    def test_clean_output_is_not_failure(self) -> None:
        self.assertFalse(has_failure_output("Found 7 items"))

    def test_connection_preflight_rejects_failure_output(self) -> None:
        class FailedConnectionClient(HdfsClient):
            def run(self, *arguments, allow_nonzero=False):
                raise HdfsCommandError("HDFS command failed: connection refused")

        with self.assertRaises(HdfsCommandError):
            FailedConnectionClient().verify_connection()

    def test_windows_cmd_launcher_is_wrapped(self) -> None:
        client = HdfsClient(r"C:\hadoop-3.3.6\bin\hdfs.cmd")
        self.assertEqual(client.command("dfs", "-ls", "/")[:3], ["cmd.exe", "/d", "/c"])

    def test_windows_cmd_escapes_hdfs_stat_percent(self) -> None:
        client = HdfsClient(r"C:\hadoop-3.3.6\bin\hdfs.cmd")
        self.assertIn("%%%%b", client.command("dfs", "-stat", "%b", "/orders.csv"))


if __name__ == "__main__":
    unittest.main()
