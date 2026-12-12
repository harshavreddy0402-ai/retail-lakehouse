import os
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from pipeline import build_session, run_pipeline

ROOT = Path(__file__).resolve().parent
FORMAT = os.environ.get("LAKEHOUSE_TEST_FORMAT", "parquet")


class PipelineTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = build_session(FORMAT)
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.tmp = tempfile.TemporaryDirectory()
        cls.output = cls.tmp.name + "/warehouse"
        cls.metrics = run_pipeline(cls.spark, str(ROOT), cls.output, FORMAT)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.tmp.cleanup()

    def read(self, table):
        return self.spark.read.format(FORMAT).load(f"{self.output}/{table}")

    def test_quality_metrics(self):
        self.assertEqual(self.metrics, {
            "input_records": 15,
            "valid_events": 10,
            "rejected_records": 5,
            "silver_order_lines": 7,
            "superseded_valid_events": 3,
        })
        errors = {error for r in self.read("silver/quarantine").collect() for error in r.errors}
        self.assertTrue({"INVALID_QUANTITY", "INVALID_PRICE", "INVALID_STATUS",
                         "INVALID_TIMESTAMP", "MALFORMED_JSON"} <= errors)

    def test_corrected_and_deduplicated_lines(self):
        lines = {r.order_line_id: r for r in self.read("silver/orders").collect()}
        self.assertEqual(len(lines), 7)
        self.assertEqual(lines["L002"].quantity, 2)
        self.assertEqual(lines["L004"].status, "RETURNED")
        self.assertNotIn("L006", lines)
        self.assertNotIn("L007", lines)

    def test_gold_sales(self):
        gold = self.read("gold/daily_sales").collect()
        sales = {(str(r.order_date), r.region): r.sales_amount for r in gold}
        self.assertEqual(sales, {
            ("2026-12-10", "TX"): Decimal("210.00"),
            ("2026-12-10", "CA"): Decimal("75.00"),
            ("2026-12-10", "NY"): Decimal("0.00"),
            ("2026-12-11", "TX"): Decimal("100.00"),
            ("2026-12-11", "CA"): Decimal("240.00"),
        })
        self.assertEqual(sum(sales.values()), Decimal("625.00"))

    def test_replay_is_idempotent(self):
        before = sorted(tuple(r) for r in self.read("gold/daily_sales").collect())
        second_metrics = run_pipeline(self.spark, str(ROOT), self.output, FORMAT)
        after = sorted(tuple(r) for r in self.read("gold/daily_sales").collect())
        self.assertEqual(self.metrics, second_metrics)
        self.assertEqual(before, after)


if __name__ == "__main__":
    unittest.main()
