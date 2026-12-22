# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Genie evaluation setup and dashboard queries
# MAGIC
# MAGIC Status: run in Databricks Free Edition on 2026-12-21.
# MAGIC Genie is scored against expected answers recomputed from silver and gold.
# MAGIC Local expected answers in evals/genie_questions.json are a starting point,
# MAGIC not a substitute for workspace evidence.

# COMMAND ----------

try:
    CATALOG = dbutils.widgets.get("catalog") or "nikhil_lab"
except Exception:
    CATALOG = "nikhil_lab"
SILVER = f"{CATALOG}.silver"
GOLD = f"{CATALOG}.gold"

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD}.vw_recognized_revenue_by_region AS
SELECT region, ROUND(SUM(recognized_net_revenue), 2) AS recognized_net_revenue
FROM {GOLD}.daily_order_metrics
GROUP BY region
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD}.vw_daily_recognized_revenue AS
SELECT order_date, ROUND(SUM(recognized_net_revenue), 2) AS recognized_net_revenue,
       SUM(orders) AS orders,
       SUM(refunded_orders) AS refunded_orders
FROM {GOLD}.daily_order_metrics
GROUP BY order_date
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD}.vw_order_status_summary AS
SELECT order_status, COUNT(*) AS orders, ROUND(SUM(net_amount), 2) AS net_amount
FROM {SILVER}.orders_current
GROUP BY order_status
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dashboard query set

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {GOLD}.vw_daily_recognized_revenue ORDER BY order_date"))
display(spark.sql(f"SELECT * FROM {GOLD}.vw_recognized_revenue_by_region ORDER BY recognized_net_revenue DESC"))
display(spark.sql(f"SELECT * FROM {GOLD}.vw_order_status_summary ORDER BY order_status"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Genie scoring table
# MAGIC
# MAGIC Create the Genie Agent on gold.daily_order_metrics plus the three views
# MAGIC above. Add metric definitions in Genie instructions: recognized revenue
# MAGIC is delivered orders only, refund rate uses current orders as denominator,
# MAGIC and last 30 order days means the last 30 days present in the dataset.
# MAGIC Save one row per question with generated SQL and score.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD}.genie_eval_results (
  question_id STRING,
  question STRING,
  expected_answer STRING,
  genie_answer STRING,
  generated_sql STRING,
  score DOUBLE,
  failure_note STRING,
  evaluated_at TIMESTAMP
) USING DELTA
""")

print("Genie eval table ready:", f"{GOLD}.genie_eval_results")
print("Questions file in repo: evals/genie_questions.json")
