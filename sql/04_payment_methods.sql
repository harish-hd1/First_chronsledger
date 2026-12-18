-- Payment-method breakdown, straight from silver.
SELECT payment_type,
       COUNT(*)                       AS transactions,
       ROUND(SUM(payment_value), 2)   AS total_payment_value
FROM order_payments
GROUP BY payment_type
ORDER BY total_payment_value DESC
