"""
clickstream_consumer_spark.py

Spark Structured Streaming job: consumes `clickstream.raw` from Kafka,
validates + deduplicates events using a watermark, and writes micro-batches
to Silver (`silver.clickstream_events`). This is the primary (near-real-time)
path; etl/spark_jobs/transform_clickstream.py is the batch backfill path.

Key design choices:
  - `withWatermark` bounds how long we hold state for dedup, so the job
    doesn't grow memory unbounded.
  - `dropDuplicatesWithinWatermark` handles Kafka at-least-once delivery.
  - Trigger interval of 1 minute balances freshness against small-file
    problems in the lake.
  - Malformed records (failed schema parse) go to a dead-letter sink instead
    of failing the whole micro-batch.

Run (requires spark-sql-kafka package):
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
        clickstream_consumer_spark.py
"""

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("sku", StringType()),
    StructField("session_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_ts", StringType()),
    StructField("search_term", StringType()),
])

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "clickstream.raw"
SILVER_PATH = "silver/clickstream_events_stream"
DLQ_PATH = "silver/_dlq/clickstream_parse_failures"
CHECKPOINT_PATH = "checkpoints/clickstream_consumer"


def main():
    spark = SparkSession.builder.appName("ecommerce-clickstream-stream").getOrCreate()

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("data"),
        F.col("value").cast("string").alias("raw_value"),
    )

    valid = parsed.filter(F.col("data").isNotNull()).select("data.*")
    dead_letter = parsed.filter(F.col("data").isNull()).select("raw_value")

    valid = (
        valid.withColumn("event_ts", F.to_timestamp("event_ts"))
        .filter(F.col("event_ts").isNotNull())
        .filter(F.col("event_type").isin(
            "page_view", "search", "add_to_cart", "wishlist_add", "checkout_step", "product_view"
        ))
        .withWatermark("event_ts", "10 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
    )

    query = (
        valid.writeStream.format("parquet")
        .option("path", SILVER_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .partitionBy("event_type")
        .trigger(processingTime="1 minute")
        .outputMode("append")
        .start()
    )

    dlq_query = (
        dead_letter.writeStream.format("parquet")
        .option("path", DLQ_PATH)
        .option("checkpointLocation", f"{CHECKPOINT_PATH}_dlq")
        .trigger(processingTime="1 minute")
        .outputMode("append")
        .start()
    )

    query.awaitTermination()
    dlq_query.awaitTermination()


if __name__ == "__main__":
    main()
