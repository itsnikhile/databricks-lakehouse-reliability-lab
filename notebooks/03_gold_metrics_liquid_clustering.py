# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Gold metrics and liquid clustering benchmark protocol
# MAGIC
# MAGIC Status: run in Databricks Free Edition on 2026-12-21.
# MAGIC Recognized revenue means delivered orders only. The benchmark protocol
# MAGIC records query shape, elapsed time, and table detail. Small Free Edition
# MAGIC data can prove the method, not a production performance claim.

# COMMAND ----------

import time

try:
    CATALOG = dbutils.widgets.get("catalog") or "nikhil_lab"
except Exception:
    CATALOG = "nikhil_lab"
SILVER = f"{CATALOG}.silver"
GOLD = f"{CATALOG}.gold"

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.daily_order_metrics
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
FROM {SILVER}.orders_current
GROUP BY CAST(order_ts AS DATE), region, channel, product_category
""")

spark.sql(f"OPTIMIZE {GOLD}.daily_order_metrics")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reconciliation checks

# COMMAND ----------

display(spark.sql(f"""
WITH silver AS (
  SELECT ROUND(SUM(net_amount), 2) AS recognized
  FROM {SILVER}.orders_current
  WHERE order_status = 'delivered'
),
gold AS (
  SELECT ROUND(SUM(recognized_net_revenue), 2) AS recognized
  FROM {GOLD}.daily_order_metrics
)
SELECT
  silver.recognized AS silver_recognized_net_revenue,
  gold.recognized AS gold_recognized_net_revenue,
  ROUND(silver.recognized - gold.recognized, 2) AS reconciliation_diff
FROM silver CROSS JOIN gold
"""))

display(spark.sql(f"""
SELECT 'daily_order_metrics' AS check_name, COUNT(*) AS rows
FROM {GOLD}.daily_order_metrics
"""))

display(spark.sql(f"DESCRIBE DETAIL {GOLD}.daily_order_metrics"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Benchmark protocol
# MAGIC
# MAGIC Run each query three times, save the median elapsed time from the query
# MAGIC history, and record files and bytes read when the workspace exposes them.
# MAGIC Do not publish a speedup claim from one warm run.

# COMMAND ----------

benchmark_queries = {
    "region_date_filter": f"""
        SELECT region, ROUND(SUM(recognized_net_revenue), 2) AS revenue
        FROM {GOLD}.daily_order_metrics
        WHERE order_date >= DATE '2026-11-01' AND region = 'East'
        GROUP BY region
    """,
    "category_rollup": f"""
        SELECT product_category, ROUND(SUM(recognized_net_revenue), 2) AS revenue
        FROM {GOLD}.daily_order_metrics
        GROUP BY product_category
        ORDER BY revenue DESC
    """,
    "channel_refund_rate": f"""
        SELECT channel,
               ROUND(100.0 * SUM(refunded_orders) / SUM(orders), 4) AS refund_rate_pct
        FROM {GOLD}.daily_order_metrics
        GROUP BY channel
        ORDER BY channel
    """,
}

for name, query in benchmark_queries.items():
    started = time.perf_counter()
    rows = spark.sql(query).collect()
    elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
    print(name, "elapsed_ms", elapsed_ms, "rows", len(rows))
    for row in rows:
        print(row.asDict())
