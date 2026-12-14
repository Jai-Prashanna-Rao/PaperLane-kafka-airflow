"""CI exercise. Only run in a fresh demo lab after the two synthetic batches."""
import json
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from retail import warehouse

KEY = "01505050-2222-4333-8444-555555555555"
BASE = "http://storefront:8000"


def fetch(path, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    request = Request(BASE + path, data=data, headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=20) as response:
        return json.load(response)


def checkout():
    deadline = time.monotonic() + 90
    while True:
        try:
            fetch("/api/catalog")
            break
        except URLError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)
    cart = dict(checkout_id=KEY, customer="Asha", sku="field", quantity=2, city="Chennai")
    first = fetch("/order", cart)
    retry = fetch("/order", cart)
    assert first["partition"] == retry["partition"] and retry["offset"] > first["offset"]
    try:
        fetch("/order", cart | {"quantity": 3})
    except HTTPError as exc:
        assert exc.code == 409
    else:
        raise AssertionError("Checkout accepted a changed cart with the same ID")
    for _ in range(45):
        matches = [row for row in fetch("/api/orders") if row["order_id"] == KEY]
        if matches:
            assert len(matches) == 1 and matches[0]["amount_paise"] == 29800
            assert matches[0]["partition_id"] == first["partition"]
            assert matches[0]["kafka_offset"] == first["offset"]
            print("Verified website order, Kafka coordinates and live register.")
            return
        time.sleep(1)
    raise AssertionError("Order did not appear in the register")


if __name__ == "__main__":
    if sys.argv[1:] == ["--warehouse"]:
        assert warehouse.check() == dict(received=14, orders=4, revenue_paise=279800,
                                         duplicates=6, rejected=4)
        print("Verified Airflow reconciled both website deliveries to one sale.")
    else:
        checkout()
