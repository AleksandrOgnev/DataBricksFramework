-- Daily order facts for the refresh window only. :window_start is bound by the
-- framework (run date minus target.refresh.lookback_days).
SELECT
  order_id,
  customer_id,
  order_date,
  CAST(amount AS DECIMAL(18, 2)) AS amount
FROM silver_orders
WHERE order_date >= :window_start
