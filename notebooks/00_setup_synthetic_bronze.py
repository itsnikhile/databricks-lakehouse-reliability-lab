# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup synthetic bronze data
# MAGIC
# MAGIC Status: run in Databricks Free Edition on 2026-12-21.
# MAGIC Target: `nikhil_lab.bronze` on Databricks Free Edition, serverless friendly.
# MAGIC Data is synthetic and deterministic by design. Rerunning replaces only the
# MAGIC two lab bronze tables named below.

# COMMAND ----------

from pyspark.sql import functions as F

try:
    CATALOG = dbutils.widgets.get("catalog") or "nikhil_lab"
except Exception:
    CATALOG = "nikhil_lab"
BRONZE = f"{CATALOG}.bronze"
BASE_ORDERS = 12000

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.bronze")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.gold")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.pipeline")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate clean base orders
# MAGIC
# MAGIC Hash based fields keep the data stable across reruns without relying on
# MAGIC a large Python loop on the driver.

# COMMAND ----------

def hash_mod(column, modulo, salt):
    return F.pmod(F.hash(column, F.lit(salt)), F.lit(modulo))


def base_orders(start_id, count, source_file):
    df = spark.range(start_id, start_id + count).withColumnRenamed("id", "n")
    regions = F.array(F.lit("East"), F.lit("Central"), F.lit("South"), F.lit("West"))
    channels = F.array(F.lit("web"), F.lit("mobile"), F.lit("store"))
    categories = F.array(
        F.lit("electronics"), F.lit("home"), F.lit("fitness"),
        F.lit("beauty"), F.lit("grocery"),
    )
    statuses = F.array(
        F.lit("placed"), F.lit("shipped"), F.lit("delivered"),
        F.lit("delivered"), F.lit("cancelled"), F.lit("refunded"),
    )
    order_day = F.date_add(F.lit("2026-09-01"), hash_mod(F.col("n"), 90, 11))
    return df.select(
        F.format_string("ORD-%06d", F.col("n")).alias("order_id"),
        F.format_string("CUST-%05d", hash_mod(F.col("n"), 3500, 12) + 1).alias("customer_id"),
        F.to_timestamp(F.concat(order_day.cast("string"), F.lit(" 12:00:00"))).alias("order_ts"),
        F.element_at(regions, hash_mod(F.col("n"), 4, 13) + 1).alias("region"),
        F.element_at(channels, hash_mod(F.col("n"), 3, 14) + 1).alias("channel"),
        F.element_at(categories, hash_mod(F.col("n"), 5, 15) + 1).alias("product_category"),
        (hash_mod(F.col("n"), 5, 16) + 1).cast("int").alias("quantity"),
        F.round(9.99 + hash_mod(F.col("n"), 49000, 17) / 100.0, 2).alias("unit_price"),
        (hash_mod(F.col("n"), 5, 18) * 0.05).alias("discount_pct"),
        F.element_at(statuses, hash_mod(F.col("n"), 6, 19) + 1).alias("order_status"),
        F.to_timestamp(F.concat(order_day.cast("string"), F.lit(" 23:59:00"))).alias("updated_at"),
        F.lit(source_file).alias("source_file"),
        F.to_timestamp(F.concat(F.date_add(order_day, 1).cast("string"), F.lit(" 06:00:00"))).alias("ingested_at"),
        F.col("n").alias("event_seq"),
        F.when(F.col("n") % 17 == 0, F.lit("FALL10")).alias("promo_code"),
    )


clean = base_orders(1, BASE_ORDERS, "orders_2026_09_01_to_2026_11_29.json")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add intentional defects
# MAGIC
# MAGIC Counts match the local proof design: 300 exact duplicates, 180 null
# MAGIC customers, 120 negative quantities, 90 invalid regions, 60 invalid
# MAGIC discounts, and 40 missing order ids.

# COMMAND ----------

duplicates = clean.limit(300).withColumn("ingested_at", F.lit("2026-12-01 06:00:00").cast("timestamp"))
null_customers = base_orders(20001, 180, "orders_defects.json").withColumn("customer_id", F.lit(None).cast("string"))
negative_qty = base_orders(21001, 120, "orders_defects.json").withColumn("quantity", -F.col("quantity"))
invalid_region = base_orders(22001, 90, "orders_defects.json").withColumn("region", F.lit("Northwest"))
invalid_discount = base_orders(23001, 60, "orders_defects.json").withColumn("discount_pct", F.lit(0.85))
missing_id = base_orders(24001, 40, "orders_defects.json").withColumn("order_id", F.lit(None).cast("string"))

orders_raw = (
    clean.unionByName(duplicates)
    .unionByName(null_customers)
    .unionByName(negative_qty)
    .unionByName(invalid_region)
    .unionByName(invalid_discount)
    .unionByName(missing_id)
)

orders_raw.write.mode("overwrite").format("delta").saveAsTable(f"{BRONZE}.orders_raw")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate update events
# MAGIC
# MAGIC 1,800 updates: normal status changes, 250 stale replays, 100 new orders,
# MAGIC and 80 exact duplicate update rows.

# COMMAND ----------

normal_updates = base_orders(1, 1370, "order_updates_2026_12.json").select(
    "order_id", "customer_id", "order_ts", "region", "channel", "product_category",
    "quantity", "unit_price", "discount_pct",
    F.when(F.col("event_seq") % 8 == 0, F.lit("refunded"))
    .when(F.col("event_seq") % 13 == 0, F.lit("cancelled"))
    .otherwise(F.lit("delivered")).alias("order_status"),
    F.lit("2026-12-05 12:00:00").cast("timestamp").alias("updated_at"),
    "source_file",
    F.lit("2026-12-06 06:00:00").cast("timestamp").alias("ingested_at"),
    (F.col("event_seq") + 30000).alias("event_seq"),
    F.when(F.col("event_seq") % 23 == 0, F.lit("LOYAL5")).alias("promo_code"),
)
stale_updates = base_orders(2001, 250, "order_updates_stale_replay.json").withColumn(
    "order_status", F.lit("placed")
).withColumn("updated_at", F.lit("2026-08-15 12:00:00").cast("timestamp"))
new_orders = base_orders(900001, 100, "order_updates_2026_12.json").withColumn(
    "order_status", F.lit("placed")
).withColumn("updated_at", F.lit("2026-12-05 12:00:00").cast("timestamp"))
duplicate_updates = normal_updates.limit(80)

updates_raw = (
    normal_updates.unionByName(stale_updates)
    .unionByName(new_orders)
    .unionByName(duplicate_updates)
)
updates_raw.write.mode("overwrite").format("delta").saveAsTable(f"{BRONZE}.order_updates_raw")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Printed checks
# MAGIC
# MAGIC Save this output. It is the first Databricks evidence for the README and
# MAGIC any future LinkedIn post.

# COMMAND ----------

display(spark.sql(f"""
SELECT 'orders_raw' AS table_name, COUNT(*) AS rows FROM {BRONZE}.orders_raw
UNION ALL
SELECT 'order_updates_raw', COUNT(*) FROM {BRONZE}.order_updates_raw
"""))

display(spark.sql(f"""
SELECT
  SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) AS missing_order_id,
  SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS missing_customer_id,
  SUM(CASE WHEN quantity <= 0 THEN 1 ELSE 0 END) AS non_positive_quantity,
  SUM(CASE WHEN region NOT IN ('East','Central','South','West') THEN 1 ELSE 0 END) AS invalid_region,
  SUM(CASE WHEN discount_pct > 0.60 THEN 1 ELSE 0 END) AS discount_out_of_range
FROM {BRONZE}.orders_raw
"""))
