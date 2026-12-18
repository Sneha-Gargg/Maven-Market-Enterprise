"""Pure validation and replay-safe fixture helpers; no external connections."""
import json
import math
from pathlib import Path


def validate_test_destination(catalog, database, orders, inventory):
    expected = ("maven_test", "maven_market_test", "online-orders-test", "inventory-events-test")
    if (catalog, database, orders, inventory) != expected:
        raise ValueError("Fixture initialization is restricted to the configured TEST destinations")


def load_snapshot_documents(directory):
    latest = {}
    for path in sorted(Path(directory).glob("*.jsonl")):
        with path.open(encoding="utf-8") as handle:
            for line in handle:
                if not line.strip():
                    continue
                document = json.loads(line)
                if not document.get("_id"):
                    raise ValueError("Snapshot document is missing its stable Mongo _id")
                key = str(document["_id"])
                if key not in latest or str(document.get("updated_at") or "") >= str(latest[key].get("updated_at") or ""):
                    latest[key] = document
    if not latest:
        raise ValueError("No TEST snapshot documents found")
    return list(latest.values())


def build_fixture_events(customers, products, event_time):
    customer = next(d for d in customers if d.get("customer_id") is not None)
    product = next(d for d in products if d.get("product_id") is not None
                   and math.isfinite(float((d.get("pricing") or {}).get("retail_price") or 0))
                   and float((d.get("pricing") or {}).get("retail_price") or 0) > 0)
    product_id = int(product["product_id"])
    order = {
        "event_id": "TEST-KAFKA-ORDER-0001", "event_type": "order_created",
        "order_id": "TEST-ORDER-0001", "customer_id": str(customer["customer_id"]),
        "store_id": 1, "channel": "web", "payment": {"method": "CARD"},
        "shipping": {"method": "STANDARD", "city": "Seattle", "state": "WA", "country": "USA"},
        "items": [{"product_id": str(product_id), "qty": 1,
                   "unit_price": float(product["pricing"]["retail_price"])}],
        "event_time": event_time,
    }
    inventory = {
        "event_id": "TEST-KAFKA-INVENTORY-0001", "event_type": "STOCK_REPLENISHED",
        "product_id": product_id, "store_id": 1, "qty_delta": 10, "event_time": event_time,
    }
    return order, inventory
