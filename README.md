# SellerStream

**The problem.** A marketplace sends its analytics team a new batch of seller, product, order and order-line
files every day. Three things go wrong with a simple daily load. When a failed job is retried, the same orders
get loaded twice and revenue is overstated. When a seller moves to a new segment, overwriting the seller row
credits that seller's past revenue to the new segment, so segment reports change after the fact. And a bad row,
such as a zero-quantity line, either breaks the load or disappears without anyone knowing.

**What this builds.** An incremental pipeline that can be rerun safely for any batch date. It validates every
order line and writes the bad ones to a quarantine file instead of dropping them. Seller changes are kept as SCD
Type 2 history (each version has an effective-from and effective-to date), so an order can be matched to the
segment in effect on its order date; the bundled `seller_kpi` view reports by seller only and does not do that
join yet. Facts are upserted on natural keys so reruns change nothing, each batch's warehouse load commits as one
transaction, and every run is logged to an audit table.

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

- Each run reads only its own `batch_date=YYYY-MM-DD` landing folder, so one batch never picks up another's files. (There is no stored watermark yet; that would be the next step for detecting missed dates.)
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
