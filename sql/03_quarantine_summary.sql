-- Rejected rows by batch, table and reason.
SELECT batch_id, table_name, error_reason, COUNT(*) AS rejected_rows
FROM quarantine
GROUP BY batch_id, table_name, error_reason
ORDER BY batch_id, table_name, error_reason
