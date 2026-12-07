# SellerStream

SellerStream is a production-style incremental sales data pipeline built for a
data-engineering portfolio. It ingests seller, product, order, and order-item
batches; validates and quarantines bad records; maintains an SCD Type 2 seller
dimension; loads an analytics fact table idempotently; and records operational
metrics for every run.

## Why this project exists

The project demonstrates the engineering concerns that batch notebooks usually
miss: incremental watermarks, rerun safety, late changes, dimensional modeling,
data-quality gates, quarantine, auditability, and orchestration.

## Architecture

1. JSONL source batches emulate daily objects arriving in a data lake.
2. Python validation separates accepted and quarantined records.
3. SQLite provides a zero-cost local warehouse; the SQL design is portable to
   PostgreSQL or Redshift.
4. Seller attributes are historized with SCD Type 2 logic.
5. Orders and order items are loaded with natural-key upserts.
6. A KPI view exposes seller revenue, orders, units, and average order value.
7. Audit tables record row counts, rejected rows, status, and duration.

## Quick start

Requires Python 3.11+ and no third-party runtime dependencies.

```bash
python -m sellerstream.generate_data
python -m sellerstream.pipeline --batch-date 2026-08-24
python -m sellerstream.pipeline --batch-date 2026-08-25
python -m sellerstream.report
python -m unittest discover -s tests -v
```

Rerun either batch to verify idempotency. The database is created at
`warehouse/sellerstream.db`; rejected records are written under `quarantine/`.

## Airflow

`airflow/dags/sellerstream_daily.py` provides a daily DAG with generation,
loading, and reporting tasks, retries, and task dependencies. Set the project
root using the `SELLERSTREAM_ROOT` environment variable when deploying the DAG.

## Data model

- `dim_seller`: SCD Type 2 history for seller segment and region
- `dim_product`: current product attributes
- `fact_order`: one row per order
- `fact_order_item`: one row per order line
- `pipeline_audit`: operational run metrics
- `seller_kpi`: self-service analytical view

## Interview discussion points

- Watermarks and immutable batch paths prevent accidental cross-batch reads.
- Natural-key upserts make retries safe.
- Attribute hashes avoid unnecessary SCD versions.
- Validation quarantines bad rows without silently discarding them.
- A transaction prevents partially loaded warehouse states.
- In production, replace SQLite with Redshift, JSONL with Parquet on S3, and
  local scheduling with managed Airflow; preserve the same control flow.

## Verified local run

Data is synthetic: `generate_data.py` writes two seeded daily batches (20 sellers, 50 products), with one
deliberately invalid row per batch and one seller attribute change on the second day. Running the quick
start above on Python 3.13 produced:

| Check | Result |
|---|---|
| Batch 2026-08-24 | 429 source rows, 428 accepted, 1 quarantined |
| Batch 2026-08-25 | 418 source rows, 417 accepted, 1 quarantined |
| Warehouse after both batches | 200 orders, 505 order lines, 50 products, 21 seller versions (one seller historized) |
| Rerunning 2026-08-25 twice | Row counts unchanged (200 / 505 / 21) |
| Unit tests | 1 test, passing |

## Honest scope

This is a local portfolio implementation, not a deployed production service.
All performance and row-count claims should come from actual runs recorded in
`pipeline_audit`.
