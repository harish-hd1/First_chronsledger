-- Partition pruning, part 1: every month.
SELECT reconciliation_status, COUNT(*) AS orders, ROUND(SUM(paid_total), 2) AS paid_total
FROM fact_order_reconciliation
GROUP BY reconciliation_status
ORDER BY reconciliation_status
