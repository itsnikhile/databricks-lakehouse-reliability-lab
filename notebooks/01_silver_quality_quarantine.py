# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Silver quality gate and quarantine
# MAGIC
# MAGIC Status: run in Databricks Free Edition on 2026-12-21.
# MAGIC Bad rows are kept with reason codes. Valid rows are deduped by order id,
# MAGIC keeping the newest updated_at and event sequence.

# COMMAND ----------

from pyspark.sql import Window, functions as F

try:
    CATALOG = dbutils.widgets.get("catalog") or "nikhil_lab"
except Exception:
    CATALOG = "nikhil_lab"
BRONZE = f"{CATALOG}.bronze"
SILVER = f"{CATALOG}.silver"

# COMMAND ----------

def add_reasons(df):
    return df.withColumn(
        "quarantine_reasons",
        F.array_compact(
            F.array(
                F.when(F.col("order_id").isNull(), F.lit("missing_order_id")),
                F.when(F.col("customer_id").isNull(), F.lit("missing_customer_id")),
                F.when(F.col("quantity") <= 0, F.lit("non_positive_quantity")),
                F.when(F.col("unit_price") <= 0, F.lit("non_positive_unit_price")),
                F.when(
                    (F.col("discount_pct") < 0) | (F.col("discount_pct") > 0.60),
                    F.lit("discount_out_of_range"),
                ),
                F.when(
                    ~F.col("region").isin("East", "Central", "South", "West"),
                    F.lit("invalid_region"),
                ),
                F.when(
                    ~F.col("channel").isin("web", "mobile", "store"),
                    F.lit("invalid_channel"),
                ),
                F.when(
                    ~F.col("product_category").isin(
                        "electronics", "home", "fitness", "beauty", "grocery"
                    ),
                    F.lit("invalid_product_category"),
                ),
                F.when(
                    ~F.col("order_status").isin(
                        "placed", "shipped", "delivered", "cancelled", "refunded"
                    ),
                    F.lit("invalid_order_status"),
                ),
            )
        ),
    )


orders = add_reasons(spark.table(f"{BRONZE}.orders_raw")).withColumn(
    "source_layer", F.lit("bronze_orders")
)
updates = add_reasons(spark.table(f"{BRONZE}.order_updates_raw")).withColumn(
    "source_layer", F.lit("bronze_updates")
)

quarantine = orders.filter(F.size("quarantine_reasons") > 0).unionByName(
    updates.filter(F.size("quarantine_reasons") > 0)
)
quarantine.write.mode("overwrite").format("delta").saveAsTable(
    f"{SILVER}.orders_quarantine"
)

valid_orders = orders.filter(F.size("quarantine_reasons") == 0).drop(
    "quarantine_reasons", "source_layer"
)
valid_updates = updates.filter(F.size("quarantine_reasons") == 0).drop(
    "quarantine_reasons", "source_layer"
)
valid_updates.write.mode("overwrite").format("delta").saveAsTable(
    f"{SILVER}.order_updates_valid"
)

window = Window.partitionBy("order_id").orderBy(
    F.col("updated_at").desc(), F.col("event_seq").desc()
)
deduped = (
    valid_orders.withColumn("row_num", F.row_number().over(window))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)
deduped.write.mode("overwrite").format("delta").saveAsTable(
    f"{SILVER}.orders_valid_deduped"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Printed checks

# COMMAND ----------

display(spark.sql(f"""
SELECT 'bronze_orders' AS check_name, COUNT(*) AS rows FROM {BRONZE}.orders_raw
UNION ALL SELECT 'valid_orders_before_dedupe', COUNT(*) FROM {BRONZE}.orders_raw
  WHERE order_id IS NOT NULL AND customer_id IS NOT NULL AND quantity > 0
    AND region IN ('East','Central','South','West') AND discount_pct <= 0.60
UNION ALL SELECT 'orders_valid_deduped', COUNT(*) FROM {SILVER}.orders_valid_deduped
UNION ALL SELECT 'orders_quarantine', COUNT(*) FROM {SILVER}.orders_quarantine
UNION ALL SELECT 'order_updates_valid', COUNT(*) FROM {SILVER}.order_updates_valid
"""))

display(spark.sql(f"""
SELECT reason, COUNT(*) AS rows
FROM {SILVER}.orders_quarantine
LATERAL VIEW explode(quarantine_reasons) AS reason
GROUP BY reason
ORDER BY rows DESC, reason
"""))
