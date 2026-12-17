from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("OrderDeduplication")
    .config("spark.hadoop.fs.defaultFS", "file:///")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = spark.read.parquet(
    "output/clean_orders"
).schema

orders = (
    spark.readStream
    .schema(schema)
    .parquet("output/clean_orders")
)

unique_orders = (
    orders
    .withWatermark("event_timestamp", "15 minutes")
    .dropDuplicatesWithinWatermark(["event_id"])
)

query = (
    unique_orders.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", "output/unique_orders")
    .option("checkpointLocation",
            "checkpoints/unique_orders")
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()

result = spark.read.parquet("output/unique_orders")

print("\n========== DEDUPLICATED ORDERS ==========")

result.selectExpr(
    "count(*) AS total_orders",
    "count(DISTINCT event_id) AS unique_events",
    "sum(revenue) AS corrected_revenue"
).show()

print("ORDER DEDUPLICATION COMPLETED")

spark.stop()
