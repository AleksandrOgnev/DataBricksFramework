SELECT
  order_date,
  CAST(SUM(CAST(amount AS DECIMAL(18, 2))) AS DECIMAL(18, 2)) AS revenue,
  COUNT(*) AS order_count
FROM silver_orders
GROUP BY order_date
