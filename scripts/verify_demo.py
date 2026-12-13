"""Integration assertions for a fresh Docker Compose project."""
import sys
from retail.warehouse import ROOT, check

batches = int(sys.argv[1])
expected = dict(received=6*batches, orders=3, revenue_paise=250000,
                duplicates=4*batches-3, rejected=2*batches)
actual = check()
if actual != expected:
    raise SystemExit(f"Expected {expected}, got {actual}")
csv = (ROOT / "daily_sales.csv").read_text(encoding="utf-8")
if csv.splitlines() != ["day_utc,city,orders,revenue_inr", "2026-04-15,Bengaluru,1,750.50",
                        "2026-04-15,Chennai,2,1749.50"]:
    raise SystemExit(f"Unexpected CSV: {csv}")
print("Verified:", actual)
