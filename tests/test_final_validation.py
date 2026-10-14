import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.reproducibility.final_validation import CHARTS, SPARK_ANALYSES, validate_artifacts


class FinalValidationTests(unittest.TestCase):
    def test_expected_phase_artifact_inventory_is_complete(self) -> None:
        self.assertEqual(len(SPARK_ANALYSES), 8)
        self.assertEqual(len(CHARTS), 7)

    def test_artifact_validation_rejects_missing_results(self) -> None:
        with self.assertRaises(ValueError):
            validate_artifacts(PROJECT_ROOT / "tests" / "missing-results")
