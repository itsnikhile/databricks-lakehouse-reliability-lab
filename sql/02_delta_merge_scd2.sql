-- Delta MERGE with stale update guardrail.
-- Run only after notebooks 00 and 01, and after reviewing notebook 02.
-- Equal updated_at values are rejected by the matched condition, which makes
-- replaying the same update batch idempotent.

MERGE INTO nikhil_lab.silver.orders_current AS target
USING nikhil_lab.silver.accepted_order_updates AS source
ON target.order_id = source.order_id
WHEN MATCHED AND source.updated_at > target.updated_at THEN UPDATE SET
  customer_id = source.customer_id,
  region = source.region,
  channel = source.channel,
  product_category = source.product_category,
  quantity = source.quantity,
  unit_price = source.unit_price,
  discount_pct = source.discount_pct,
  gross_amount = ROUND(source.quantity * source.unit_price, 2),
  net_amount = ROUND(source.quantity * source.unit_price * (1 - source.discount_pct), 2),
  order_status = source.order_status,
  updated_at = source.updated_at,
  promo_code = source.promo_code,
  version = target.version + 1
WHEN NOT MATCHED THEN INSERT (
  order_id, customer_id, order_ts, region, channel, product_category,
  quantity, unit_price, discount_pct, gross_amount, net_amount,
  order_status, updated_at, promo_code, version
) VALUES (
  source.order_id, source.customer_id, source.order_ts, source.region,
  source.channel, source.product_category, source.quantity,
  source.unit_price, source.discount_pct,
  ROUND(source.quantity * source.unit_price, 2),
  ROUND(source.quantity * source.unit_price * (1 - source.discount_pct), 2),
  source.order_status, source.updated_at, source.promo_code, 1
);

-- SCD Type 2 interval checks.
SELECT COUNT(*) AS history_rows,
       SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_rows
FROM nikhil_lab.silver.orders_history_scd2;

SELECT order_id, COUNT(*) AS current_versions
FROM nikhil_lab.silver.orders_history_scd2
WHERE is_current
GROUP BY order_id
HAVING COUNT(*) > 1;
