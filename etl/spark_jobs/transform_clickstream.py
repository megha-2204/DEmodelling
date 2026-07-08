"""
transform_clickstream.py

Batch fallback/backfill job for clickstream events (the primary path is the
streaming job in streaming/clickstream_consumer_spark.py — this script
covers reprocessing a day's worth of raw events from Bronze, e.g. after a
schema fix).

Responsibilities:
  - Deduplicate on event_id (Kafka at-least-once delivery can double-deliver)
  - Drop events with null/invalid event_ts or unknown event_type
  - Sessionize: assign session_id gaps > 30 min as a new session (if not
    already provided by the client SDK)
  - Write to Silver, partitioned by event date

Run:
    spark-submit transform_clickstream.py --input-dir data --output-dir silver --run-date 2026-07-08
"""

import argparse

from pyspark.sql import SparkSession, functions as F, Window

VALID_EVENT_TYPES = {
    "page_view", "search", "add_to_cart", "wishlist_add", "checkout_step", "product_view"
}


def main(input_dir: str, output_dir: str, run_date: str):
    spark = SparkSession.builder.appName("ecommerce-transform-clickstream").getOrCreate()

    events = spark.read.option("header", True).csv(f"{input_dir}/clickstream_events.csv")

    events = (
        events.dropDuplicates(["event_id"])
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .filter(F.col("event_ts").isNotNull())
        .filter(F.col("event_type").isin(list(VALID_EVENT_TYPES)))
    )

    # Re-sessionize as a safety net: new session if gap > 30 min for same customer
    w = Window.partitionBy("customer_id").orderBy("event_ts")
    events = events.withColumn("prev_ts", F.lag("event_ts").over(w))
    events = events.withColumn(
        "gap_minutes",
        (F.col("event_ts").cast("long") - F.col("prev_ts").cast("long")) / 60,
    )
    events = events.withColumn(
        "new_session_flag",
        F.when(F.col("prev_ts").isNull(), 1).when(F.col("gap_minutes") > 30, 1).otherwise(0),
    )
    events = events.withColumn(
        "session_seq", F.sum("new_session_flag").over(w.rowsBetween(Window.unboundedPreceding, 0))
    )
    events = events.withColumn(
        "derived_session_id",
        F.concat_ws("_", F.coalesce(F.col("customer_id"), F.lit("anon")), F.col("session_seq").cast("string")),
    ).drop("prev_ts", "gap_minutes", "new_session_flag", "session_seq")

    events.write.mode("overwrite").option("header", True).csv(
        f"{output_dir}/clickstream_events/run_date={run_date}"
    )
    print(f"[done] silver clickstream written for run_date={run_date} (rows={events.count()})")

    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-dir", default="data")
    parser.add_argument("--output-dir", default="silver")
    parser.add_argument("--run-date", default="latest")
    args = parser.parse_args()
    main(args.input_dir, args.output_dir, args.run_date)
