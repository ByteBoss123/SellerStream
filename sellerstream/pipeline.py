from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DB_PATH = ROOT / "warehouse" / "sellerstream.db"

SCHEMA = """
PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS dim_seller (
 seller_sk INTEGER PRIMARY KEY AUTOINCREMENT, seller_id TEXT NOT NULL,
 seller_name TEXT NOT NULL, segment TEXT NOT NULL, region TEXT NOT NULL,
 attr_hash TEXT NOT NULL, effective_from TEXT NOT NULL,
 effective_to TEXT, is_current INTEGER NOT NULL,
 UNIQUE(seller_id, effective_from));
CREATE TABLE IF NOT EXISTS dim_product (
 product_id TEXT PRIMARY KEY, category TEXT NOT NULL,
 unit_price REAL NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS fact_order (
 order_id TEXT PRIMARY KEY, seller_id TEXT NOT NULL,
 order_date TEXT NOT NULL, status TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS fact_order_item (
 order_id TEXT NOT NULL, line_number INTEGER NOT NULL,
 product_id TEXT NOT NULL, quantity INTEGER NOT NULL, unit_price REAL NOT NULL,
 PRIMARY KEY(order_id, line_number));
CREATE TABLE IF NOT EXISTS pipeline_audit (
 run_id TEXT PRIMARY KEY, batch_date TEXT NOT NULL, status TEXT NOT NULL,
 source_rows INTEGER NOT NULL, accepted_rows INTEGER NOT NULL,
 rejected_rows INTEGER NOT NULL, duration_ms INTEGER NOT NULL,
 started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
CREATE VIEW IF NOT EXISTS seller_kpi AS
SELECT o.seller_id, COUNT(DISTINCT o.order_id) AS orders,
       SUM(i.quantity) AS units,
       ROUND(SUM(i.quantity * i.unit_price), 2) AS revenue,
       ROUND(SUM(i.quantity * i.unit_price) / COUNT(DISTINCT o.order_id), 2) AS avg_order_value
FROM fact_order o JOIN fact_order_item i ON o.order_id = i.order_id
GROUP BY o.seller_id;
"""


def read_jsonl(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]


def valid_item(row: dict, order_ids: set[str], product_ids: set[str]) -> tuple[bool, str]:
    if row.get("order_id") not in order_ids:
        return False, "unknown_order"
    if row.get("product_id") not in product_ids:
        return False, "unknown_product"
    if not isinstance(row.get("quantity"), int) or row["quantity"] <= 0:
        return False, "invalid_quantity"
    if not isinstance(row.get("unit_price"), (int, float)) or row["unit_price"] < 0:
        return False, "invalid_price"
    return True, ""


def attr_hash(row: dict) -> str:
    value = "|".join(str(row[k]) for k in ("seller_name", "segment", "region"))
    return hashlib.sha256(value.encode()).hexdigest()


def run(batch_date: str, db_path: Path = DB_PATH) -> dict:
    started = time.perf_counter()
    run_id = str(uuid.uuid4())
    batch = ROOT / "data" / "landing" / f"batch_date={batch_date}"
    required = ["sellers", "products", "orders", "order_items"]
    data = {name: read_jsonl(batch / f"{name}.jsonl") for name in required}
    source_rows = sum(map(len, data.values()))
    order_ids = {row["order_id"] for row in data["orders"]}
    product_ids = {row["product_id"] for row in data["products"]}
    accepted, rejected = [], []
    for row in data["order_items"]:
        ok, reason = valid_item(row, order_ids, product_ids)
        (accepted if ok else rejected).append(row if ok else {**row, "reason": reason})

    db_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path) as conn:
        conn.executescript(SCHEMA)
        for seller in data["sellers"]:
            digest = attr_hash(seller)
            current = conn.execute(
                "SELECT seller_sk, attr_hash FROM dim_seller WHERE seller_id=? AND is_current=1",
                (seller["seller_id"],)).fetchone()
            if current and current[1] != digest:
                conn.execute("UPDATE dim_seller SET effective_to=?, is_current=0 WHERE seller_sk=?",
                             (batch_date, current[0]))
            if not current or current[1] != digest:
                conn.execute("""INSERT INTO dim_seller
                    (seller_id,seller_name,segment,region,attr_hash,effective_from,is_current)
                    VALUES (?,?,?,?,?,?,1)""",
                    (seller["seller_id"], seller["seller_name"], seller["segment"],
                     seller["region"], digest, batch_date))
        conn.executemany("""INSERT INTO dim_product VALUES (?,?,?,?)
            ON CONFLICT(product_id) DO UPDATE SET category=excluded.category,
            unit_price=excluded.unit_price, updated_at=excluded.updated_at""",
            [(p["product_id"], p["category"], p["unit_price"], p["updated_at"])
             for p in data["products"]])
        conn.executemany("""INSERT INTO fact_order VALUES (?,?,?,?)
            ON CONFLICT(order_id) DO UPDATE SET seller_id=excluded.seller_id,
            order_date=excluded.order_date,status=excluded.status""",
            [(o["order_id"], o["seller_id"], o["order_date"], o["status"])
             for o in data["orders"]])
        conn.executemany("""INSERT INTO fact_order_item VALUES (?,?,?,?,?)
            ON CONFLICT(order_id,line_number) DO UPDATE SET
            product_id=excluded.product_id,quantity=excluded.quantity,unit_price=excluded.unit_price""",
            [(i["order_id"], i["line_number"], i["product_id"], i["quantity"], i["unit_price"])
             for i in accepted])
        duration = int((time.perf_counter() - started) * 1000)
        conn.execute("INSERT INTO pipeline_audit VALUES (?,?,?,?,?,?,?,CURRENT_TIMESTAMP)",
                     (run_id, batch_date, "success", source_rows,
                      source_rows - len(rejected), len(rejected), duration))

    quarantine = ROOT / "quarantine" / f"batch_date={batch_date}" / "order_items.jsonl"
    quarantine.parent.mkdir(parents=True, exist_ok=True)
    with quarantine.open("w", encoding="utf-8") as handle:
        for row in rejected:
            handle.write(json.dumps(row, sort_keys=True) + "\n")
    return {"run_id": run_id, "batch_date": batch_date, "source_rows": source_rows,
            "accepted_rows": source_rows - len(rejected), "rejected_rows": len(rejected),
            "duration_ms": duration}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-date", required=True)
    args = parser.parse_args()
    print(json.dumps(run(args.batch_date), indent=2))


if __name__ == "__main__":
    main()
