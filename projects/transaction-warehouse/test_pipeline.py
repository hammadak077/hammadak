import csv
import sqlite3
import tempfile
import unittest
from pathlib import Path

from generate_data import generate
from pipeline import FIELDS, run


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.raw = self.root / "raw"
        self.db = self.root / "warehouse.db"
        generate(self.raw, count=100)

    def tearDown(self):
        self.temp.cleanup()

    def test_reconciliation_and_idempotency(self):
        result = run(self.raw, self.db)
        self.assertEqual(result["input"], 104)
        self.assertEqual(result["loaded"], 100)
        self.assertEqual(result["rejected"], 3)
        self.assertEqual(result["duplicates"], 1)
        again = run(self.raw, self.db)
        self.assertEqual(again["files_skipped"], 2)
        self.assertEqual(again["warehouse_rows"], 100)

    def test_constraints_and_revenue(self):
        run(self.raw, self.db)
        with sqlite3.connect(self.db) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM fact_transaction WHERE revenue_cents != quantity * unit_price_cents").fetchone()[0], 0)
            self.assertEqual(conn.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM ingestion_manifest WHERE input_rows != loaded_rows + rejected_rows + duplicate_rows").fetchone()[0], 0)

    def test_incremental_new_batch_and_conflict(self):
        run(self.raw, self.db)
        with (self.raw / "batch_01.csv").open(newline="", encoding="utf-8") as file:
            row = next(csv.DictReader(file))
        with (self.raw / "batch_03.csv").open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerow(dict(row, transaction_id="NEW1"))
            writer.writerow(dict(row, transaction_id="NEW2", category="Other"))
        result = run(self.raw, self.db)
        self.assertEqual((result["loaded"], result["rejected"], result["warehouse_rows"]), (1, 1, 101))


if __name__ == "__main__":
    unittest.main()
