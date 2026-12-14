import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from retail import sheets, shop, warehouse


class ShopTests(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(warehouse, "ROOT", Path(root)))
        self.event = shop.reserve("example-1", "Asha", "field", 2, "Chennai")

    def test_retry_reuses_event_and_rejects_changed_cart(self):
        self.assertEqual(self.event, shop.reserve("example-1", "Asha", "field", 2, "Chennai"))
        self.assertEqual(29800, self.event["amount_paise"])
        with self.assertRaises(shop.CheckoutConflict):
            shop.reserve("example-1", "Asha", "studio", 2, "Chennai")

    def test_repeated_delivery_writes_one_spreadsheet_row(self):
        with shop.db() as conn:
            for offset in (8, 9):
                shop.record(conn, json.dumps(self.event).encode(), 2, offset)
            shop.record(conn, b"bad json", 0, 10)
        sheet = Mock(destination="test-sheet/1")
        sheet.write.side_effect = [TimeoutError(), None]
        with self.assertRaises(TimeoutError):
            sheets.flush(sheet)
        sheets.flush(sheet)
        sheets.flush(sheet)
        self.assertEqual(sheet.write.call_count, 2)
        self.assertEqual(*sheet.write.call_args_list)
        sheet.write.assert_called_with(2, [["example-1", "Asha", "Field Notes", 2, "Chennai",
                                          298.0, "PLACED", self.event["ordered_at"], 2, 8]])

    def test_sheet_grows_before_range_write_and_uses_raw_values(self):
        sheet = object.__new__(sheets.GoogleSheet)
        sheet.sheet_id, sheet.rows = 42, 1000
        sheet.batch, sheet.request = Mock(), Mock()
        sheet.write(1001, [["example-1"]])
        sheet.batch.assert_called_once_with({"appendDimension": dict(sheetId=42, dimension="ROWS", length=1)})
        sheet.request.assert_called_once_with("PUT", sheet.range_path("A1001:J1001"),
                                             params={"valueInputOption":"RAW"}, json={"values":[["example-1"]]})

    def test_checks_line_details_and_detects_changed_checkout(self):
        bad = self.event | {"quantity": 1}
        with self.assertRaises(ValueError):
            warehouse.decode(json.dumps(bad).encode())
        events = [self.event, self.event, self.event | {"customer": "Mira"}]
        warehouse.land([(0, n, json.dumps(e).encode()) for n, e in enumerate(events)])
        self.assertEqual(warehouse.transform(), {"accepted":1, "duplicate":1, "rejected":1})
        warehouse.aggregate()
        self.assertEqual(warehouse.check()["revenue_paise"], 29800)
