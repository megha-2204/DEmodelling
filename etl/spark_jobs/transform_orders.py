"""
transform_orders.py

Spark batch job: Bronze -> Silver for orders, order_items, and customers.

Responsibilities:
  - Enforce schema / cast types
  - Deduplicate on natural key (order_id / order_item_id / customer_id),
    keeping the latest record by ingestion timestamp
  - Basic validation: order_total should reconcile with sum of line items
  - Mask PII (email, phone) before data leaves Silver
  - Idempotent MERGE-style write (overwrite partition by run date)

Run:
    spark-submit transform_orders.py --input-dir data --output-dir silver --run-date 2026-07-08
"""

import argparse
import hashlib

from pyspark.sql import SparkSession, functions as F, Window


def mask(col):
    return F.sha2(F.coalesce(col.cast("string"), F.lit("")), 256)


def main(input_dir: str, output_dir: str, run_date: str):
    spark = (
        SparkSession.builder.appName("ecommerce-transform-orders").getOrCreate()
    )

    # ---------- Load Bronze (CSV in this local simulation; Parquet in prod) ----------
    customers = spark.read.option("header", True).csv(f"{input_dir}/customers.csv")
    orders = spark.read.option("header", True).csv(f"{input_dir}/orders.csv")
    order_items = spark.read.option("header", True).csv(f"{input_dir}/order_items.csv")

    # ---------- Customers: dedupe + PII masking ----------
    w_cust = Window.partitionBy("customer_id").orderBy(F.col("signup_date").desc())
    customers_silver = (
        customers
        .withColumn("rn", F.row_number().over(w_cust))
        .filter("rn = 1")
        .drop("rn")
        .withColumn("email_hash", mask(F.col("email")))
        .withColumn("phone_hash", mask(F.col("phone")))
        .drop("email", "phone")
    )

    # ---------- Orders: dedupe, type cast ----------
    w_ord = Window.partitionBy("order_id").orderBy(F.col("order_date").desc())
    orders_silver = (
        orders
        .withColumn("rn", F.row_number().over(w_ord))
        .filter("rn = 1")
        .drop("rn")
        .withColumn("order_total", F.col("order_total").cast("decimal(12,2)"))
        .withColumn("discount_total", F.col("discount_total").cast("decimal(12,2)"))
        .withColumn("shipping_fee", F.col("shipping_fee").cast("decimal(10,2)"))
        .withColumn("order_date", F.to_timestamp("order_date"))
        .filter(F.col("order_id").isNotNull() & F.col("customer_id").isNotNull())
    )

    # ---------- Order items: dedupe, type cast ----------
    items_silver = (
        order_items
        .dropDuplicates(["order_item_id"])
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("unit_price", F.col("unit_price").cast("decimal(10,2)"))
        .withColumn("discount", F.col("discount").cast("decimal(10,2)"))
        .withColumn("line_total", F.col("line_total").cast("decimal(12,2)"))
    )

    # ---------- Validation: order_total should reconcile with items ----------
    recon = (
        items_silver.groupBy("order_id")
        .agg(F.sum("line_total").alias("computed_total"))
        .join(orders_silver.select("order_id", "order_total", "shipping_fee"), "order_id")
        .withColumn(
            "diff",
            F.abs(F.col("order_total") - F.col("computed_total") - F.col("shipping_fee")),
        )
    )
    bad_orders = recon.filter(F.col("diff") > 1.0)
    bad_count = bad_orders.count()
    if bad_count > 0:
        print(f"[WARN] {bad_count} orders failed total reconciliation — flagging, not dropping")
        bad_orders.write.mode("overwrite").option("header", True).csv(
            f"{output_dir}/_quarantine/order_total_mismatch/run_date={run_date}"
        )

    # ---------- Derived flag: is_first_order ----------
    w_first = Window.partitionBy("customer_id").orderBy("order_date")
    orders_silver = orders_silver.withColumn(
        "order_rank", F.row_number().over(w_first)
    ).withColumn("is_first_order", F.col("order_rank") == 1).drop("order_rank")

    # ---------- Write Silver (partitioned, overwrite-by-partition = idempotent) ----------
    customers_silver.write.mode("overwrite").option("header", True).csv(
        f"{output_dir}/customers/run_date={run_date}"
    )
    orders_silver.write.mode("overwrite").option("header", True).csv(
        f"{output_dir}/orders/run_date={run_date}"
    )
    items_silver.write.mode("overwrite").option("header", True).csv(
        f"{output_dir}/order_items/run_date={run_date}"
    )

    print(f"[done] silver written for run_date={run_date} "
          f"(customers={customers_silver.count()}, orders={orders_silver.count()}, "
          f"items={items_silver.count()})")

    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-dir", default="data")
    parser.add_argument("--output-dir", default="silver")
    parser.add_argument("--run-date", required=False, default="latest")
    args = parser.parse_args()
    main(args.input_dir, args.output_dir, args.run_date)
