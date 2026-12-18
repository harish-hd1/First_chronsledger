-- Best-selling states of one month.
SELECT customer_state, total_orders, total_expected, total_paid,
       unique_customers, mismatch_rate_pct, late_delivery_rate_pct
FROM agg_state_monthly_kpis
WHERE purchase_year = 2017 AND purchase_month = 11
ORDER BY total_expected DESC
LIMIT 10
