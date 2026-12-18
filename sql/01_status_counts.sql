-- Reconciliation status of every order. Run after batch 1 and again after batch 2.
SELECT reconciliation_status,
       COUNT(*)                        AS orders,
       ROUND(SUM(expected_total), 2)   AS expected_total,
       ROUND(SUM(paid_total), 2)       AS paid_total
FROM fact_order_reconciliation
GROUP BY reconciliation_status
ORDER BY reconciliation_status
