import tempfile
import unittest
from pathlib import Path

import pandas as pd
from generate_data import generate
from pipeline import run


class MedallionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.raw = self.root / "raw"
        self.output = self.root / "lakehouse"
        generate(self.raw, count=100)

    def tearDown(self):
        self.temp.cleanup()

    def test_layer_reconciliation(self):
        result = run(self.raw, self.output)
        self.assertEqual((result["bronze_rows"], result["silver_rows"], result["quarantined_rows"]), (105, 100, 5))
        self.assertEqual(result["quality_reasons"]["duplicate_event_id"], 1)
        silver = pd.read_parquet(self.output / "silver" / "telemetry")
        self.assertEqual(silver["event_id"].nunique(), 100)
        gold = pd.read_parquet(self.output / "gold" / "daily_site.parquet")
        self.assertEqual(int(gold["event_count"].sum()), len(silver))
        self.assertAlmostEqual(float(gold["energy_kwh"].sum()), float(silver["energy_kwh"].sum()), places=3)

    def test_deterministic_rerun(self):
        first = run(self.raw, self.output)
        second = run(self.raw, self.output)
        self.assertEqual(first, second)

    def test_protect_unmanaged_output(self):
        self.output.mkdir()
        (self.output / "important.txt").write_text("keep")
        with self.assertRaises(ValueError):
            run(self.raw, self.output)
        self.assertTrue((self.output / "important.txt").exists())


if __name__ == "__main__":
    unittest.main()
