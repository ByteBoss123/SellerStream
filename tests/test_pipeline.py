import sqlite3
import tempfile
import unittest
from pathlib import Path

from sellerstream.generate_data import generate
from sellerstream.pipeline import run


class PipelineTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        generate("2026-08-24", 1)
        generate("2026-08-25", 101, seller_change=True)

    def test_incremental_idempotent_load_and_scd2(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "test.db"
            first = run("2026-08-24", db)
            run("2026-08-24", db)
            second = run("2026-08-25", db)
            with sqlite3.connect(db) as conn:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM fact_order").fetchone()[0], 200)
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM dim_seller WHERE seller_id='S004'").fetchone()[0], 2)
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM dim_seller WHERE seller_id='S004' AND is_current=1").fetchone()[0], 1)
            self.assertEqual(first["rejected_rows"], 1)
            self.assertEqual(second["rejected_rows"], 1)


if __name__ == "__main__":
    unittest.main()
