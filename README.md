# ChronosLedger

An event-driven lakehouse on AWS that reconciles e-commerce orders against late, duplicated and corrupted payment
updates, tracks delivery SLAs, and serves the result through serverless SQL.

Built for the NIT Calicut Hackathon, Cloud & Data Engineering track. No AI/ML is used in the pipeline.

```mermaid
flowchart LR
    U[make_batches.py<br/>batch 1 and 2] -->|PUT| B[(S3 bronze/)]
    B -->|ObjectCreated| Q[[SQS ingest queue]]
    Q -->|batch trigger| L[Lambda processor]
    Q -.->|3 failed attempts| D[[Dead-letter queue]]
    L -->|poison file or message| D
    L <-->|single-writer lease| K[(DynamoDB)]
    L -->|bad rows + error_reason| X[(S3 quarantine/)]
    L -->|dedupe, Parquet by month| S[(S3 silver/)]
    S -->|rebuild touched months| G[(S3 gold/)]
    G --> A[Athena + Glue catalog]
    S --> A
    X --> A
    L -->|JSON logs + metrics| C[CloudWatch]
    D --> C
```

## Quick start (no cloud account)

Needs Python 3.10 or newer.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt

python scripts/make_sample_data.py                    # synthetic data in the Olist layout
python scripts/make_batches.py --source data/sample
python scripts/run_local.py                           # the full demo on local disk
pytest -q
```

## Get the data

Download the [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) and put these files in
`data/raw/`. The folder is git-ignored: do not commit the dataset.

- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_customers_dataset.csv`

Then build the batches with `python scripts/make_batches.py`.

| | Contents |
|---|---|
| Batch 1 | all orders, items and customers + 90% of payments |
| Batch 2 | the 10% delayed payments + 5% replayed rows of every table + 1% orphan payments + 2% invalid rows |

`data/batches/manifest.json` records how many rows of each kind were injected.

## Deploy to AWS

Needs an AWS account and credentials configured with `aws configure` (or SSO). No keys go in the code.

```bash
python scripts/deploy.py --region ap-southeast-2
python scripts/demo.py all --region ap-southeast-2
python scripts/teardown.py --region ap-southeast-2        # deletes everything, asks first
```

[docs/DEMO.md](docs/DEMO.md) is the step-by-step script for the panel.

## Data model

| Location | Content | Partitioning |
|---|---|---|
| `bronze/batch_id=NNNN/<table>.csv` | files exactly as received | batch |
| `quarantine/` | rejected rows: `error_reason`, source file, row number, original record | table, batch |
| `silver/` | `orders`, `order_items`, `order_payments`, `customers` (typed, deduplicated Parquet) | purchase year, month |
| `gold/fact_order_reconciliation` | one row per `order_id` | purchase year, month |
| `gold/agg_state_monthly_kpis` | KPIs per state and month | purchase year, month |
| `audit/` | rows read, ingested and quarantined per file | batch |

Reconciliation rules, evaluated in this order:

| Status | Condition |
|---|---|
| `ORPHAN_PAYMENT` | payment without a matching order |
| `UNPAID_PENDING` | order exists, `paid_total = 0` |
| `MATCHED` | `abs(expected_total - paid_total) <= 0.01` |
| `AMOUNT_MISMATCH` | difference above 0.01 |

## Design decisions

**Idempotency.** Every write overwrites a deterministic key, and rows are deduplicated by natural key. Replaying a
batch produces byte-identical silver and gold files. When two versions of a row exist the higher `batch_id` wins, so
replaying an old batch cannot undo a newer update.

**Files can arrive in any order.** S3 events are unordered. Items, payments and customers are partitioned by the month
of their order. If the order is not known yet they wait in `purchase_year=0/purchase_month=0` and move when it arrives.
Orphan payments stay there.

**Incremental gold.** Only months touched by the incoming files are rebuilt. That is how an `UNPAID_PENDING` order
becomes `MATCHED` without a full reload.

**One writer at a time.** Partitions are read, merged and overwritten, so concurrent Lambdas could lose rows. A
DynamoDB lease serialises them, and it expires by itself if a function dies.

**Two ways into the DLQ.** A file that can never succeed goes there at once with an `error_reason`. Anything that may
be transient is retried by SQS and moved by its redrive policy after three attempts.

**Exact money.** Totals are summed and compared in whole cents, so the 0.01 tolerance is not affected by floating point.

**Partition projection.** Athena derives partition paths from the table definition. New months are queryable at once,
with no crawler.

### Interpretations of the brief

- An order with no items and no payments fits both `MATCHED` and `UNPAID_PENDING`. It is `UNPAID_PENDING`: nothing was paid.
- Mismatch rate = `AMOUNT_MISMATCH` orders / all orders. Late-delivery rate = late orders / delivered orders.
- Orphan payments have no month or state. In the KPI table they appear as state `UNKNOWN` in month 0/0 with
  `total_orders = 0`, so paid totals agree with the fact table.
- Olist itself has a few zero-value payments. The `payment_value <= 0` rule quarantines them, so batch 1 may show a few
  rejected rows too.

### Known limits

- Each invocation reads all order keys to locate partitions, and merges in memory. That suits this dataset. For many
  millions of orders, move silver to Iceberg with `MERGE`.
- The catalog covers purchase years 2015 to 2035 and batch ids 0001 to 0200.

## Security and cost

- The Lambda role lists exact actions on exact prefixes. It cannot write to `bronze/`. Separate uploader and analyst
  policies are created for people and upstream services.
- All buckets block public access and are encrypted. The lake bucket rejects plain HTTP. Queues are encrypted.
- `bronze/` moves to Glacier after 30 days and expires after 365. Query results and old object versions expire after 7.
- Athena queries are capped at 1 GiB scanned.
- Nothing runs while idle. Run the teardown script after the demo to avoid storage charges.

## Observability

The processor prints one JSON line per file and per run. CloudWatch extracts `RowsIngested`, `RowsQuarantined`,
`BatchDurationMs`, `FilesProcessed` and `FilesDeadLettered` (namespace `ChronosLedger`). An alarm fires when the DLQ is
not empty. Pass `--alarm-email you@example.com` to `deploy.py` to be notified.

## Repository

```
infra/      CloudFormation templates: all AWS resources
src/        pipeline code, shared by the Lambda and the local runner
scripts/    batch splitter, deploy, demo, teardown, local runner
sql/        Athena queries
tests/      unit, end-to-end and infrastructure tests
```
