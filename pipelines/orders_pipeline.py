"""Lakeflow Declarative Pipeline source for the reliability lab.

Status: source ready for review, not deployed or run yet.
The pipeline mirrors notebook logic: bronze tables are inputs, silver keeps
valid deduped orders, quarantine keeps bad rows with reasons, and gold is a
materialized view for trusted metrics.

Quarantine pattern: expectations count violations on the valid stream, while
a separate dataset writes rows that fail the same rules. Dropping bad rows
without a quarantine table would hide the evidence this project is built on.
"""

from pyspark import pipelines as dp
from pyspark.sql import Window, functions as F

CATALOG = "nikhil_lab"

QUALITY_RULES = {
    "valid_order_id": "order_id IS NOT NULL",
    "valid_customer_id": "customer_id IS NOT NULL",
    "positive_quantity": "quantity > 0",
    "positive_unit_price": "unit_price > 0",
    "discount_in_range": "discount_pct >= 0 AND discount_pct <= 0.60",
    "valid_region": "region IN ('East', 'Central', 'South', 'West')",
    "valid_channel": "channel IN ('web', 'mobile', 'store')",
    "valid_category": (
        "product_category IN ('electronics', 'home', 'fitness', 'beauty', 'grocery')"
    ),
    "valid_status": (
        "order_status IN ('placed', 'shipped', 'delivered', 'cancelled', 'refunded')"
    ),
}


def with_reasons(df):
    return df.withColumn(
        "quarantine_reasons",
        F.array_compact(
            F.array(
                F.when(F.col("order_id").isNull(), F.lit("missing_order_id")),
                F.when(F.col("customer_id").isNull(), F.lit("missing_customer_id")),
                F.when(F.col("quantity") <= 0, F.lit("non_positive_quantity")),
                F.when(F.col("discount_pct") > 0.60, F.lit("discount_out_of_range")),
                F.when(
                    ~F.col("region").isin("East", "Central", "South", "West"),
                    F.lit("invalid_region"),
                ),
            )
        ),
    )


@dp.table(name=f"{CATALOG}.pipeline.orders_quarantine", comment="Bad bronze order rows with reason codes.")
def orders_quarantine():
    bronze = spark.read.table(f"{CATALOG}.bronze.orders_raw")
    return with_reasons(bronze).filter(F.size("quarantine_reasons") > 0)


@dp.table(name=f"{CATALOG}.pipeline.orders_valid_deduped", comment="Valid bronze orders deduped by order id.")
@dp.expect_all(QUALITY_RULES)
def orders_valid_deduped():
    bronze = spark.read.table(f"{CATALOG}.bronze.orders_raw")
    valid = with_reasons(bronze).filter(F.size("quarantine_reasons") == 0)
    window = Window.partitionBy("order_id").orderBy(
        F.col("updated_at").desc(), F.col("event_seq").desc()
    )
    return (
        valid.withColumn("row_num", F.row_number().over(window))
        .filter(F.col("row_num") == 1)
        .drop("row_num", "quarantine_reasons")
    )


@dp.materialized_view(
    name=f"{CATALOG}.pipeline.daily_order_metrics",
    comment="Gold daily metrics. Recognized revenue is delivered orders only.",
)
def daily_order_metrics():
    current = spark.read.table(f"{CATALOG}.silver.orders_current")
    return (
        current.groupBy(
            F.to_date("order_ts").alias("order_date"),
            "region",
            "channel",
            "product_category",
        )
        .agg(
            F.count("*").alias("orders"),
            F.sum(F.when(F.col("order_status") == "delivered", 1).otherwise(0)).alias(
                "delivered_orders"
            ),
            F.sum(F.when(F.col("order_status") == "refunded", 1).otherwise(0)).alias(
                "refunded_orders"
            ),
            F.round(F.sum("gross_amount"), 2).alias("gross_revenue"),
            F.round(F.sum("net_amount"), 2).alias("net_revenue"),
            F.round(
                F.sum(
                    F.when(F.col("order_status") == "delivered", F.col("net_amount"))
                    .otherwise(0)
                ),
                2,
            ).alias("recognized_net_revenue"),
        )
    )
