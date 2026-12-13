import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from retail import warehouse as w
from retail.stream import order, samples


def batch(events, start=0):
    return [(0, i, e if isinstance(e, bytes) else json.dumps(e).encode())
            for i, e in enumerate(events, start)]


class SalesTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.enterContext(patch.object(w, "ROOT", self.root))
        self.enterContext(patch.dict(os.environ, S3_BUCKET=""))

    def test_demo_and_export(self):
        self.assertEqual(w.land(batch(samples())), 6)
        self.assertEqual(w.transform(), {"accepted": 3, "duplicate": 1, "rejected": 2})
        self.assertEqual(w.aggregate(), 2)
        self.assertEqual(w.check(), dict(received=6, orders=3, revenue_paise=250000,
                                        duplicates=1, rejected=2))
        self.assertEqual(Path(w.publish()).read_text().splitlines(), [
            "day_utc,city,orders,revenue_inr", "2026-04-15,Bengaluru,1,750.50",
            "2026-04-15,Chennai,2,1749.50"])

    def test_same_offsets_and_resend_at_new_offsets(self):
        w.land(batch(samples()))
        self.assertEqual(w.land(batch(samples())), 0)
        w.transform()
        w.land(batch(samples(), 6))
        w.transform()
        w.aggregate()
        self.assertEqual(w.check(), dict(received=12, orders=3, revenue_paise=250000,
                                        duplicates=5, rejected=4))

    def test_conflicting_ids_are_quarantined(self):
        w.land(batch([order("a", "Pune", 100), order("a", "Pune", 200)]))
        self.assertEqual(w.transform()["rejected"], 1)
        w.aggregate()
        self.assertEqual(w.check()["revenue_paise"], 100)
        with w.database() as db:
            self.assertEqual(db.execute("SELECT reason FROM quarantine").fetchone()[0],
                             "conflicting order_id")

    def test_invalid_contract(self):
        valid = order("a", "Pune", 100)
        for changes in [{"amount_paise": True}, {"amount_paise": 1.5}, {"city": "=A1"},
                        {"version": 2}, {"ordered_at": "2026-01-01"}, {"order_id": ""}]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                w.decode(json.dumps(valid | changes).encode())
        for invalid in [None, b"[]", b"\xff"]:
            with self.assertRaises(ValueError):
                w.decode(invalid)

    def test_late_arrival_and_utc_boundary(self):
        w.land(batch([order("b", "chennai", 50)]))
        w.transform()
        w.aggregate()
        w.land(batch([order("a", "CHENNAI", 10, "2026-04-15T01:00:00+05:30")], 1))
        w.transform()
        w.aggregate()
        with w.database() as db:
            self.assertEqual(db.execute("SELECT * FROM gold ORDER BY 1").fetchall(),
                             [("2026-04-14", "Chennai", 1, 10), ("2026-04-15", "Chennai", 1, 50)])

    def test_recovery_after_landing_and_bad_summary(self):
        w.land(batch(samples()))
        with self.assertRaises(RuntimeError):
            w.check()
        w.transform()
        w.aggregate()
        with w.database() as db:
            db.execute("UPDATE gold SET revenue_paise=0")
        with self.assertRaises(RuntimeError):
            w.check()
        w.aggregate()
        self.assertEqual(w.check()["orders"], 3)

    def test_s3_only_receives_summary(self):
        w.land(batch(samples()))
        w.transform()
        w.aggregate()
        client = Mock()
        with patch.dict(os.environ, S3_BUCKET="example-bucket"):
            self.assertEqual(w.publish(client), "s3://example-bucket/retail/gold/daily_sales.csv")
        client.put_object.assert_called_once_with(
            Bucket="example-bucket", Key="retail/gold/daily_sales.csv",
            Body=(self.root / "daily_sales.csv").read_bytes(), ContentType="text/csv")

    def test_empty_batch(self):
        self.assertEqual(w.aggregate(), 0)
        self.assertEqual(w.check()["orders"], 0)
