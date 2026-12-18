-- Idempotency proof: this row must be identical before and after a replay.
SELECT COUNT(*)                        AS fact_rows,
       COUNT(DISTINCT order_id)        AS distinct_orders,
       ROUND(SUM(expected_total), 2)   AS gmv,
       ROUND(SUM(paid_total), 2)       AS paid
FROM fact_order_reconciliation
