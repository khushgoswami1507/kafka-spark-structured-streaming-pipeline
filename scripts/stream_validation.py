from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, when, lit, to_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, LongType
)

spark = (
    SparkSession.builder
    .appName("OrderStreamingValidation")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("event_id", StringType()),
    StructField("order_id", StringType()),
    StructField("customer_id", IntegerType()),
    StructField("product", StringType()),
    StructField("category", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", LongType()),
    StructField("event_time", StringType()),
    StructField("city", StringType()),
    StructField("_corrupt_record", StringType())
])

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders_stream")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 50)
    .load()
)

parsed = (
    raw.selectExpr(
        "CAST(value AS STRING) AS raw_json",
        "partition",
        "offset",
        "timestamp AS kafka_timestamp"
    )
    .withColumn(
        "data",
        from_json(
            col("raw_json"),
            schema,
            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord": "_corrupt_record"
            }
        )
    )
    .select(
        "raw_json", "partition", "offset",
        "kafka_timestamp", "data.*"
    )
    .withColumn(
        "event_timestamp",
        to_timestamp("event_time")
    )
)

validated = parsed.withColumn(
    "rejection_reason",
    when(
        col("_corrupt_record").isNotNull(),
        lit("INVALID_JSON_OR_SCHEMA")
    )
    .when(
        col("event_id").isNull() |
        col("order_id").isNull(),
        lit("MISSING_IDENTIFIER")
    )
    .when(
        col("customer_id").isNull() |
        (col("customer_id") <= 0),
        lit("INVALID_CUSTOMER")
    )
    .when(
        col("quantity").isNull() |
        (col("quantity") <= 0),
        lit("INVALID_QUANTITY")
    )
    .when(
        col("unit_price").isNull() |
        (col("unit_price") <= 0),
        lit("INVALID_PRICE")
    )
    .when(
        col("event_timestamp").isNull(),
        lit("INVALID_TIMESTAMP")
    )
    .otherwise(lit(None).cast("string"))
)

clean = (
    validated
    .filter(col("rejection_reason").isNull())
    .withColumn(
        "revenue",
        col("quantity") * col("unit_price")
    )
    .drop("_corrupt_record", "rejection_reason")
)

rejected = (
    validated
    .filter(col("rejection_reason").isNotNull())
    .select(
        "raw_json",
        "partition",
        "offset",
        "kafka_timestamp",
        "rejection_reason"
    )
)

clean_query = (
    clean.writeStream
    .queryName("clean_orders")
    .format("parquet")
    .outputMode("append")
    .option("path", "output/clean_orders")
    .option(
        "checkpointLocation",
        "checkpoints/clean_orders"
    )
    .trigger(availableNow=True)
    .start()
)

rejected_query = (
    rejected.writeStream
    .queryName("rejected_orders")
    .format("parquet")
    .outputMode("append")
    .option("path", "output/rejected_orders")
    .option(
        "checkpointLocation",
        "checkpoints/rejected_orders"
    )
    .trigger(availableNow=True)
    .start()
)

print("STRUCTURED STREAMING QUERIES STARTED")

clean_query.awaitTermination()
rejected_query.awaitTermination()

print("ALL AVAILABLE KAFKA EVENTS PROCESSED")

spark.stop()
