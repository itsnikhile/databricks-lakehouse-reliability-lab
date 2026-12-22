-- Gold table, liquid clustering, views, and dashboard queries.
-- Liquid clustering keys match common filters: order_date and region.
-- Benchmark claims require repeated runs and saved query history evidence.

CREATE OR REPLACE TABLE nikhil_lab.gold.daily_order_metrics
USING DELTA
CLUSTER BY (order_date, region)
AS
SELECT
  CAST(order_ts AS DATE) AS order_date,
  region,
  channel,
  product_category,
  COUNT(*) AS orders,
  SUM(CASE WHEN order_status = 'delivered' THEN 1 ELSE 0 END) AS delivered_orders,
  SUM(CASE WHEN order_status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled_orders,
  SUM(CASE WHEN order_status = 'refunded' THEN 1 ELSE 0 END) AS refunded_orders,
  ROUND(SUM(gross_amount), 2) AS gross_revenue,
  ROUND(SUM(net_amount), 2) AS net_revenue,
  ROUND(SUM(CASE WHEN order_status = 'delivered' THEN net_amount ELSE 0 END), 2)
    AS recognized_net_revenue
FROM nikhil_lab.silver.orders_current
GROUP BY CAST(order_ts AS DATE), region, channel, product_category;

OPTIMIZE nikhil_lab.gold.daily_order_metrics;
DESCRIBE DETAIL nikhil_lab.gold.daily_order_metrics;

CREATE OR REPLACE VIEW nikhil_lab.gold.vw_daily_recognized_revenue AS
SELECT order_date,
       ROUND(SUM(recognized_net_revenue), 2) AS recognized_net_revenue,
       SUM(orders) AS orders,
       SUM(refunded_orders) AS refunded_orders
FROM nikhil_lab.gold.daily_order_metrics
GROUP BY order_date;

CREATE OR REPLACE VIEW nikhil_lab.gold.vw_recognized_revenue_by_region AS
SELECT region, ROUND(SUM(recognized_net_revenue), 2) AS recognized_net_revenue
FROM nikhil_lab.gold.daily_order_metrics
GROUP BY region;

-- Dashboard queries.
SELECT * FROM nikhil_lab.gold.vw_daily_recognized_revenue ORDER BY order_date;
SELECT * FROM nikhil_lab.gold.vw_recognized_revenue_by_region
ORDER BY recognized_net_revenue DESC;

SELECT channel,
       SUM(orders) AS orders,
       ROUND(100.0 * SUM(refunded_orders) / SUM(orders), 4) AS refund_rate_pct
FROM nikhil_lab.gold.daily_order_metrics
GROUP BY channel
ORDER BY channel;
