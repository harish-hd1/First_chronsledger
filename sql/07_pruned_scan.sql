-- Partition pruning, part 2: the same query for one month. Compare bytes scanned.
SELECT reconciliation_status, COUNT(*) AS orders, ROUND(SUM(paid_total), 2) AS paid_total
FROM fact_order_reconciliation
WHERE purchase_year = 2017 AND purchase_month = 11
GROUP BY reconciliation_status
ORDER BY reconciliation_status
