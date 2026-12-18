import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from retail import firebase_import as bridge, warehouse


class ImportTests(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(warehouse, "ROOT", Path(root)))
        self.session = Mock()
        self.producer = Mock()
        self.doc = {
            "name": "projects/demo/databases/(default)/documents/guestOrders/"
                    "7dc1fce3-151d-4e54-8b11-c3a06db25340",
            "fields": {"city": {"stringValue": "Chennai"}, "sku": {"stringValue": "field"},
                       "quantity": {"integerValue": "2"},
                       "placedAt": {"timestampValue": "2026-12-18T04:56:21.775Z"}},
        }
        self.session.post.return_value.json.return_value = [{"document": self.doc}]

    def test_preserves_guest_sale(self):
        event = bridge.event_for(self.doc)
        self.assertEqual("Guest", event["customer"])
        self.assertEqual(29800, event["amount_paise"])
        self.assertEqual("2026-12-18T04:56:21.775Z", event["ordered_at"])

    def test_broker_failure_retries_then_resumes_after_id(self):
        self.producer.send.return_value.get.side_effect = [TimeoutError(), Mock()]
        with self.assertRaises(TimeoutError):
            bridge.forward(self.session, "demo", self.producer)
        self.assertEqual(1, bridge.forward(self.session, "demo", self.producer))
        self.assertNotIn("startAt", self.session.post.call_args.kwargs["json"]["structuredQuery"])
        self.session.post.return_value.json.return_value = [{"readTime": "now"}]
        self.assertEqual(0, bridge.forward(self.session, "demo", self.producer))
        cursor = self.session.post.call_args.kwargs["json"]["structuredQuery"]["startAt"]
        self.assertEqual({"before": False, "values": [
            self.doc["fields"]["placedAt"], {"referenceValue": self.doc["name"]}]}, cursor)
        self.assertEqual(2, self.producer.send.call_count)

    def test_invalid_quantity(self):
        self.doc["fields"]["quantity"]["integerValue"] = "11"
        with self.assertRaises(ValueError):
            bridge.event_for(self.doc)
