"""Mirror the live register to a dedicated Google Sheets tab at stable row numbers."""
import os
from urllib.parse import quote

from retail import shop

TAB = "Paperlane Orders"


class GoogleSheet:
    def __init__(self, spreadsheet_id):
        from google.auth.transport.requests import AuthorizedSession
        from google.oauth2.service_account import Credentials

        creds = Credentials.from_service_account_file(
            os.environ["GOOGLE_APPLICATION_CREDENTIALS"],
            scopes=["https://www.googleapis.com/auth/spreadsheets"])
        self.session = AuthorizedSession(creds)
        self.url = "https://sheets.googleapis.com/v4/spreadsheets/" + quote(spreadsheet_id, safe="")
        meta = self.request("GET", "", params={"fields": "sheets(properties(sheetId,title,gridProperties(rowCount)))"})
        tab = next((s["properties"] for s in meta["sheets"] if s["properties"]["title"] == TAB), None)
        if tab is None:
            result = self.batch({"addSheet": {"properties": {"title": TAB}}})
            tab = result["replies"][0]["addSheet"]["properties"]
        self.sheet_id = tab["sheetId"]
        self.rows = tab["gridProperties"]["rowCount"]
        self.destination = f"{spreadsheet_id}/{self.sheet_id}"
        header = self.request("GET", self.range_path("A1:J1")).get("values", [])
        if header and header != [shop.HEADERS]:
            raise ValueError(f"Use a dedicated {TAB} tab with the documented header.")
        if not header:
            self.write(1, [shop.HEADERS])

    def request(self, method, path, **kwargs):
        response = self.session.request(method, self.url + path, timeout=12, **kwargs)
        response.raise_for_status()
        return response.json()

    def batch(self, operation):
        return self.request("POST", ":batchUpdate", json={"requests": [operation]})

    def range_path(self, cells):
        return "/values/" + quote(f"'{TAB}'!{cells}", safe="")

    def write(self, start, rows):
        end = start + len(rows) - 1
        if end > self.rows:
            self.batch({"appendDimension": {"sheetId": self.sheet_id, "dimension": "ROWS",
                                            "length": end - self.rows}})
            self.rows = end
        self.request("PUT", self.range_path(f"A{start}:J{end}"),
                     params={"valueInputOption": "RAW"}, json={"values": rows})


def flush(sheet):
    with shop.db() as conn:
        checkpoint = conn.execute("SELECT last_id FROM sheet_progress WHERE destination=?",
                                  (sheet.destination,)).fetchone()
        rows = conn.execute("SELECT * FROM orders WHERE id>? ORDER BY id LIMIT 200",
                            (checkpoint[0] if checkpoint else 0,)).fetchall()
    if not rows:
        return
    # IDs use SQLite INTEGER PRIMARY KEY and rows are never deleted by the application.
    sheet.write(rows[0]["id"] + 1, [shop.sheet_values(row) for row in rows])
    with shop.db() as conn:
        conn.execute("""INSERT INTO sheet_progress VALUES(?,?) ON CONFLICT(destination)
                        DO UPDATE SET last_id=max(last_id,excluded.last_id)""",
                     (sheet.destination, rows[-1]["id"]))
