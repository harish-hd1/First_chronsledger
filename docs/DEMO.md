# Panel demo script

Add `--region ap-southeast-2` to every command unless it is your default AWS region.

## Before the panel

```bash
python scripts/make_batches.py      # needs the Olist files in data/raw
python scripts/deploy.py
```

Rehearse once with `python scripts/demo.py all`. Then run `teardown.py` and `deploy.py` again, so the panel sees
batch 1 land in an empty lake.

Keep these AWS console tabs open: S3 lake bucket, SQS, Lambda logs, Athena (workgroup `chronosledger`).

## 1. Infrastructure and security

- Open `infra/template.yaml`. Show `IngestQueue` with its `RedrivePolicy`, `ProcessorRole`, and the bucket's
  `LifecycleConfiguration`.
- Point out that the role has no wildcard actions and cannot write to `bronze/`.
- `pytest -q tests/test_infra.py` checks for IAM wildcards and for credentials in the code.

## 2. Batch 1 to batch 2 state transition

```bash
python scripts/demo.py batch1
python scripts/demo.py batch2
```

Say: "About 10% of payments have not arrived, so those orders are `UNPAID_PENDING`. Batch 2 brings them, and only the
affected months are recomputed." Compare the two status tables.

Batch 2 also prints the quarantine summary: rejected rows by table and `error_reason`.

To show a rejected row in full, run this in Athena:

```sql
SELECT error_reason, source_row_number, raw_record FROM quarantine LIMIT 10
```

## 3. Idempotency

```bash
python scripts/demo.py replay
```

Row count, GMV and paid total are printed before and after. They must be identical, and the script says PASS or FAIL.

## 4. Dead-letter queue

```bash
python scripts/demo.py poison
```

Sends one corrupt file and one corrupt message. Both appear in the DLQ with a reason, and gold is unchanged. In the
console: SQS, `chronosledger-dlq`, *Send and receive messages*, *Poll for messages*.

## 5. Partition pruning

```bash
python scripts/demo.py pruning
```

Prints bytes scanned for all months and for 2017-11. The same two queries are saved in Athena as `06 Full scan` and
`07 Single month (pruned)`; the console shows *Data scanned* for each.

## 6. Analytics and observability

```bash
python scripts/demo.py analytics
```

Then open CloudWatch, Metrics, `ChronosLedger`, or run this in Logs Insights on `/aws/lambda/chronosledger-processor`:

```
fields @timestamp, event, table, rows_ingested, rows_quarantined, BatchDurationMs
| filter event in ["file_processed", "batch_processed", "dead_lettered"]
| sort @timestamp desc
```

## After the panel

```bash
python scripts/teardown.py
```

## Likely questions

| Question | Short answer |
|---|---|
| Why SQS between S3 and Lambda? | It buffers bursts, retries failures, and isolates bad messages in a DLQ. |
| What if payments arrive before the order? | They wait in partition 0/0 as `ORPHAN_PAYMENT` and are re-homed when the order lands. |
| What if two Lambdas run together? | A DynamoDB lease lets one write at a time. The other waits, or is retried by SQS. |
| What if Lambda dies halfway? | The message returns to the queue. Every write is an overwrite, so the retry converges. |
| Why not a Cartesian join problem? | Items and payments are each aggregated to one row per order before joining. |
| Why not Iceberg? | Month-sized partitions are small enough to rewrite. Iceberg `MERGE` is the next step at larger scale. |

## If the live demo fails

`python scripts/run_local.py` runs the same pipeline code and the same checks offline in under a minute.
