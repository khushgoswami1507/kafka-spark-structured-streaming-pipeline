import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, window, count, sum as spark_sum,
    avg, round as spark_round, when
)

parser = argparse.ArgumentParser()
parser.add_argument(
    "--mode",
    choices=["tumbling", "sliding"],
    required=True
)
args = parser.parse_args()

spark = (
    SparkSession.builder
    .appName(f"WindowAnalytics-{args.mode}")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.hadoop.fs.defaultFS", "file:///")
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

if args.mode == "tumbling":

    analytics = (
        orders
        .groupBy(
            window(
                col("event_timestamp"),
                "1 minute"
            )
        )
        .agg(
            count("*").alias("order_count"),
            spark_sum("revenue").alias("total_revenue"),
            spark_round(
                avg("revenue"), 2
            ).alias("avg_order_value"),
            spark_sum(
                when(col("revenue") > 50000, 1)
                .otherwise(0)
            ).alias("high_value_orders")
        )
    )

else:

    analytics = (
        orders
        .groupBy(
            window(
                col("event_timestamp"),
                "2 minutes",
                "1 minute"
            ),
            col("category")
        )
        .agg(
            count("*").alias("order_count"),
            spark_sum("revenue").alias("total_revenue")
        )
    )

result = analytics.select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    *[
        col(c) for c in analytics.columns
        if c != "window"
    ]
)

def display_batch(batch_df, batch_id):

    print(f"\n========== {args.mode.upper()} WINDOW ==========")
    print(f"BATCH ID: {batch_id}")

    batch_df.orderBy(
        "window_start"
    ).show(100, truncate=False)

query = (
    result.writeStream
    .queryName(f"{args.mode}_analytics")
    .outputMode("complete")
    .foreachBatch(display_batch)
    .option(
        "checkpointLocation",
        f"checkpoints/{args.mode}_analytics"
    )
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()

print(f"{args.mode.upper()} WINDOW ANALYTICS COMPLETED")

spark.stop()
