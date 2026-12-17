import json

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp
)

spark = (
    SparkSession.builder
    .appName("WatermarkDeduplication")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.hadoop.fs.defaultFS", "file:///")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "watermark_test")
    .option("startingOffsets", "earliest")
    .load()
)

events = (
    raw.select(
        from_json(
            col("value").cast("string"),
            "event_id STRING, event_time STRING, revenue LONG"
        ).alias("data")
    )
    .select("data.*")
    .withColumn(
        "event_timestamp",
        to_timestamp("event_time")
    )
)

deduplicated = (
    events
    .withWatermark("event_timestamp", "2 minutes")
    .dropDuplicatesWithinWatermark(["event_id"])
)

query = (
    deduplicated.writeStream
    .queryName("watermark_deduplication")
    .format("parquet")
    .outputMode("append")
    .option("path", "output/watermark_dedup")
    .option(
        "checkpointLocation",
        "checkpoints/watermark_dedup"
    )
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()

print("\n========== STREAMING STATE METRICS ==========")

for progress in query.recentProgress:

    print(f"\nBatch ID: {progress['batchId']}")
    print(f"Input rows: {progress['numInputRows']}")
    print("Event time:", progress.get("eventTime", {}))

    for state in progress.get("stateOperators", []):

        print("State rows:", state["numRowsTotal"])
        print("Updated rows:", state["numRowsUpdated"])
        print("Removed rows:", state["numRowsRemoved"])

        print(
            "Dropped by watermark:",
            state["numRowsDroppedByWatermark"]
        )

        print(
            "Custom metrics:",
            json.dumps(state.get("customMetrics", {}))
        )

print("\n========== ACCEPTED EVENTS ==========")

result = spark.read.parquet("output/watermark_dedup")

result.select(
    "event_id", "event_timestamp", "revenue"
).orderBy("event_timestamp").show(100, truncate=False)

print(f"TOTAL ACCEPTED EVENTS: {result.count()}")

print("WATERMARK DEDUPLICATION COMPLETED")

spark.stop()
