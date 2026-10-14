import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.visualization.generate_charts import PALETTE, spark_csv


class VisualizationTests(unittest.TestCase):
    def test_condition_palette_has_all_shared_categories(self) -> None:
        self.assertTrue({"High", "Medium", "Low", "Snowy", "Rainy", "Sunny"}.issubset(PALETTE))

    def test_spark_csv_requires_exactly_one_part_file(self) -> None:
        temporary = PROJECT_ROOT / "tests" / "_chart_fixture"
        analysis = temporary / "metric"
        analysis.mkdir(parents=True, exist_ok=True)
        try:
            expected = analysis / "part-00000.csv"
            expected.write_text("x\n1\n", encoding="utf-8")
            self.assertEqual(spark_csv(temporary, "metric"), expected)
        finally:
            expected.unlink(missing_ok=True)
            analysis.rmdir()
            temporary.rmdir()
