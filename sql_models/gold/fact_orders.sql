SELECT
  customer_id,
  order_id,
  CAST(amount AS DECIMAL(18, 2)) AS amount
FROM silver_orders
