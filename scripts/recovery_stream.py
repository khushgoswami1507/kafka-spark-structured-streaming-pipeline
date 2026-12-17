from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json

spark = (
    SparkSession.builder
    .appName("StreamingCheckpointRecovery")
    .config("spark.hadoop.fs.defaultFS", "file:///")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "recovery_test")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 10)
    .load()
)

events = (
    raw.select(
        from_json(
            col("value").cast("string"),
            "event_id STRING, revenue LONG"
        ).alias("data"),
        "partition",
        "offset"
    )
    .select("data.*", "partition", "offset")
)

query = (
    events.writeStream
    .queryName("recovery_stream")
    .format("parquet")
    .outputMode("append")
    .option("path", "output/recovery_stream")
    .option(
        "checkpointLocation",
        "checkpoints/recovery_stream"
    )
    .trigger(processingTime="5 seconds")
    .start()
)

print("CONTINUOUS STREAMING STARTED", flush=True)

last_batch = -1

try:
    while query.isActive:

        query.awaitTermination(5)

        progress = query.lastProgress

        if progress and progress["batchId"] != last_batch:

            last_batch = progress["batchId"]

            print(
                f"BATCH={last_batch} "
                f"INPUT_ROWS={progress['numInputRows']}",
                flush=True
            )

            print(
                f"SINK={progress['sink']}",
                flush=True
            )

finally:
    spark.stop()
