import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.config_loader import configured_path, load_settings, project_path  # noqa: E402


class ConfigurationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.settings = load_settings()

    def test_raw_dataset_resolves_inside_project(self) -> None:
        dataset = configured_path(self.settings, "raw_dataset")
        self.assertEqual(dataset, PROJECT_ROOT / "food_delivery_10M.csv")
        self.assertTrue(dataset.is_file())

    def test_verified_schema_has_31_columns(self) -> None:
        self.assertEqual(len(self.settings["schema"]["columns"]), 31)
        self.assertEqual(self.settings["schema"]["columns"][0], "order_id")

    def test_hdfs_paths_are_separate(self) -> None:
        hdfs = self.settings["hdfs"]
        self.assertEqual(hdfs["base_uri"], "hdfs://localhost:9000")
        self.assertNotEqual(hdfs["raw_dir"], hdfs["processed_dir"])

    def test_path_traversal_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            project_path("../outside-project")


if __name__ == "__main__":
    unittest.main()
