# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Delta MERGE, stale guardrail, and SCD Type 2
# MAGIC
# MAGIC Status: run in Databricks Free Edition on 2026-12-21.
# MAGIC The MERGE accepts an update only when source.updated_at is newer than
# MAGIC target.updated_at. Equal timestamps are rejected, so replaying the same
# MAGIC update file is idempotent.

# COMMAND ----------

try:
    CATALOG = dbutils.widgets.get("catalog") or "nikhil_lab"
except Exception:
    CATALOG = "nikhil_lab"
SILVER = f"{CATALOG}.silver"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create current state from deduped silver orders
# MAGIC
# MAGIC This reset is intentional for the lab. In a real pipeline, protect this
# MAGIC step with an environment check and a backfill parameter.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.orders_current
USING DELTA
AS
SELECT
  order_id,
  customer_id,
  order_ts,
  region,
  channel,
  product_category,
  quantity,
  unit_price,
  discount_pct,
  ROUND(quantity * unit_price, 2) AS gross_amount,
  ROUND(quantity * unit_price * (1 - discount_pct), 2) AS net_amount,
  order_status,
  updated_at,
  promo_code,
  1 AS version
FROM {SILVER}.orders_valid_deduped
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Capture accepted updates before MERGE
# MAGIC
# MAGIC The accepted event log makes SCD2 rebuilds deterministic and gives an
# MAGIC audit trail for every update that changed current state.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.accepted_order_updates
USING DELTA
AS
WITH sequenced_updates AS (
  SELECT
    u.*,
    c.updated_at AS current_updated_at,
    MAX(u.updated_at) OVER (
      PARTITION BY u.order_id
      ORDER BY u.updated_at, u.event_seq
      ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
    ) AS previous_update_at
  FROM {SILVER}.order_updates_valid u
  LEFT JOIN {SILVER}.orders_current c
    ON u.order_id = c.order_id
)
SELECT
  order_id, customer_id, order_ts, region, channel, product_category,
  quantity, unit_price, discount_pct, order_status, updated_at,
  source_file, ingested_at, event_seq, promo_code
FROM sequenced_updates
WHERE updated_at > COALESCE(current_updated_at, TIMESTAMP '1900-01-01')
  AND updated_at > COALESCE(previous_update_at, TIMESTAMP '1900-01-01')
""")

# Delta MERGE needs one source row per target key. The accepted log keeps
# every accepted event for SCD2, while this view keeps the latest accepted
# event per order plus the accepted count for version increments.
spark.sql(f"""
CREATE OR REPLACE VIEW {SILVER}.latest_accepted_order_updates AS
WITH ranked AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY order_id
      ORDER BY updated_at DESC, event_seq DESC
    ) AS row_num,
    COUNT(*) OVER (PARTITION BY order_id) AS accepted_count
  FROM {SILVER}.accepted_order_updates
)
SELECT * FROM ranked WHERE row_num = 1
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## MERGE into current state

# COMMAND ----------

spark.sql(f"""
MERGE INTO {SILVER}.orders_current AS target
USING {SILVER}.latest_accepted_order_updates AS source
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
  version = target.version + source.accepted_count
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
  source.order_status, source.updated_at, source.promo_code, source.accepted_count
)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rebuild SCD Type 2 history from initial state plus accepted updates
# MAGIC
# MAGIC Rebuild is a lab choice for clarity. At larger scale, use incremental
# MAGIC history maintenance or Auto CDC with sequence and SCD Type 2 settings,
# MAGIC then prove the same interval checks.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.orders_history_scd2
USING DELTA
AS
WITH events AS (
  SELECT order_id, order_status, updated_at, event_seq,
         ROUND(quantity * unit_price * (1 - discount_pct), 2) AS net_amount
  FROM {SILVER}.orders_valid_deduped
  UNION ALL
  SELECT order_id, order_status, updated_at, event_seq,
         ROUND(quantity * unit_price * (1 - discount_pct), 2) AS net_amount
  FROM {SILVER}.accepted_order_updates
),
versioned AS (
  SELECT
    order_id,
    ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at, event_seq) AS version,
    order_status,
    net_amount,
    updated_at AS valid_from,
    LEAD(updated_at) OVER (PARTITION BY order_id ORDER BY updated_at, event_seq) AS valid_to
  FROM events
)
SELECT
  order_id,
  version,
  order_status,
  net_amount,
  valid_from,
  valid_to,
  valid_to IS NULL AS is_current
FROM versioned
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Printed checks, including replay rejection

# COMMAND ----------

display(spark.sql(f"""
SELECT 'orders_current' AS check_name, COUNT(*) AS rows FROM {SILVER}.orders_current
UNION ALL SELECT 'accepted_order_updates', COUNT(*) FROM {SILVER}.accepted_order_updates
UNION ALL SELECT 'orders_history_scd2', COUNT(*) FROM {SILVER}.orders_history_scd2
UNION ALL SELECT 'scd2_current_rows', COUNT(*) FROM {SILVER}.orders_history_scd2 WHERE is_current
UNION ALL SELECT 'duplicate_current_order_ids', COUNT(*) FROM (
  SELECT order_id FROM {SILVER}.orders_current GROUP BY order_id HAVING COUNT(*) > 1
)
UNION ALL SELECT 'scd2_interval_overlaps', COUNT(*) FROM (
  SELECT a.order_id
  FROM {SILVER}.orders_history_scd2 a
  JOIN {SILVER}.orders_history_scd2 b
    ON a.order_id = b.order_id
   AND a.valid_from < b.valid_from
   AND (a.valid_to IS NULL OR a.valid_to > b.valid_from)
)
"""))

display(spark.sql(f"""
SELECT COUNT(*) AS replay_updates_that_would_be_rejected
FROM {SILVER}.order_updates_valid u
JOIN {SILVER}.orders_current c ON u.order_id = c.order_id
WHERE u.updated_at <= c.updated_at
"""))

display(spark.sql(f"""
SELECT order_status, COUNT(*) AS orders, ROUND(SUM(net_amount), 2) AS net_amount
FROM {SILVER}.orders_current
GROUP BY order_status
ORDER BY order_status
"""))
