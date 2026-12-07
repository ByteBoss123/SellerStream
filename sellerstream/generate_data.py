from __future__ import annotations

import json
import random
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, sort_keys=True) + "\n")


def generate(batch_date: str, order_start: int, seller_change: bool = False) -> None:
    rng = random.Random(batch_date)
    batch = ROOT / "data" / "landing" / f"batch_date={batch_date}"
    sellers = [
        {"seller_id": f"S{i:03d}", "seller_name": f"Seller {i}",
         "segment": "enterprise" if i % 4 == 0 else "growth",
         "region": "west" if i % 2 == 0 else "east", "updated_at": batch_date}
        for i in range(1, 21)
    ]
    if seller_change:
        sellers[3]["segment"] = "strategic"
    products = [
        {"product_id": f"P{i:03d}", "category": f"category_{i % 5}",
         "unit_price": round(10 + i * 1.75, 2), "updated_at": batch_date}
        for i in range(1, 51)
    ]
    orders, items = [], []
    for offset in range(100):
        order_id = f"O{order_start + offset:06d}"
        seller_id = f"S{rng.randint(1, 20):03d}"
        orders.append({"order_id": order_id, "seller_id": seller_id,
                       "order_date": batch_date, "status": "completed"})
        for line in range(1, rng.randint(2, 5)):
            product_id = f"P{rng.randint(1, 50):03d}"
            quantity = rng.randint(1, 4)
            price = next(p["unit_price"] for p in products if p["product_id"] == product_id)
            items.append({"order_id": order_id, "line_number": line,
                          "product_id": product_id, "quantity": quantity,
                          "unit_price": price})
    # Deliberately invalid row demonstrates quarantine behavior.
    items.append({"order_id": orders[0]["order_id"], "line_number": 99,
                  "product_id": "P001", "quantity": 0, "unit_price": 10.0})
    for name, rows in (("sellers", sellers), ("products", products),
                       ("orders", orders), ("order_items", items)):
        write_jsonl(batch / f"{name}.jsonl", rows)


def main() -> None:
    generate("2026-08-24", 1)
    generate("2026-08-25", 101, seller_change=True)
    print("Generated two deterministic daily batches.")


if __name__ == "__main__":
    main()
