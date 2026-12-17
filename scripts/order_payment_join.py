from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, expr, when
)

spark = (
    SparkSession.builder
    .appName("OrderPaymentStreamingJoin")
    .config("spark.hadoop.fs.defaultFS", "file:///")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

order_schema = spark.read.parquet(
    "output/unique_orders"
).schema

orders = (
    spark.readStream
    .schema(order_schema)
    .parquet("output/unique_orders")
    .withWatermark("event_timestamp", "15 minutes")
    .alias("o")
)

payment_schema = """
    payment_id STRING,
    order_id STRING,
    amount LONG,
    payment_method STRING,
    payment_status STRING,
    payment_time STRING
"""

payments = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "payments_stream")
    .option("startingOffsets", "earliest")
    .load()
    .select(
        from_json(
            col("value").cast("string"),
            payment_schema
        ).alias("data")
    )
    .select("data.*")
    .withColumn(
        "payment_timestamp",
        to_timestamp("payment_time")
    )
    .filter(
        col("payment_id").isNotNull() &
        col("order_id").isNotNull() &
        col("payment_timestamp").isNotNull() &
        (col("amount") > 0)
    )
    .withWatermark("payment_timestamp", "15 minutes")
    .alias("p")
)

joined = orders.join(
    payments,
    expr("""
        o.order_id = p.order_id
        AND p.payment_timestamp >= o.event_timestamp
        AND p.payment_timestamp <=
            o.event_timestamp + INTERVAL 15 MINUTES
    """),
    "inner"
)

result = joined.select(
    col("o.order_id").alias("order_id"),
    col("o.event_id"),
    col("o.category"),
    col("o.customer_id"),
    col("o.revenue").alias("order_value"),
    col("o.event_timestamp").alias("order_time"),
    col("p.payment_id"),
    col("p.amount").alias("payment_amount"),
    col("p.payment_method"),
    col("p.payment_status"),
    col("p.payment_timestamp").alias("payment_time")
).withColumn(
    "realized_revenue",
    when(
        (col("payment_status") == "SUCCESS") &
        (col("order_value") == col("payment_amount")),
        col("payment_amount")
    ).otherwise(0)
)

query = (
    result.writeStream
    .queryName("order_payment_join")
    .format("parquet")
    .outputMode("append")
    .option("path", "output/order_payment_join")
    .option("checkpointLocation",
            "checkpoints/order_payment_join")
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()

print("\n========== JOIN STATE METRICS ==========")

for progress in query.recentProgress:
    print("Batch:", progress["batchId"])
    print("Input rows:", progress["numInputRows"])

    for state in progress.get("stateOperators", []):
        print("Operator:", state["operatorName"])
        print("State rows:", state["numRowsTotal"])
        print("Removed rows:", state["numRowsRemoved"])

print("STREAMING JOIN COMPLETED")

spark.stop()
