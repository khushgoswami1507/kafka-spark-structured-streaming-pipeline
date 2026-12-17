from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, countDistinct, sum as spark_sum
)

spark = (
    SparkSession.builder
    .appName("StreamingOutputValidation")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

clean = spark.read.parquet("output/clean_orders")
rejected = spark.read.parquet("output/rejected_orders")

print("\n========== CLEAN ORDERS ==========")

clean.select(
    "order_id", "category", "quantity",
    "unit_price", "revenue"
).show(5, truncate=False)

print("\n========== REJECTED ORDERS ==========")

rejected.select(
    "partition", "offset",
    "raw_json", "rejection_reason"
).show(20, truncate=50)

print("\n========== REJECTION SUMMARY ==========")

rejected.groupBy("rejection_reason").count().show()

print("\n========== STREAMING METRICS ==========")

clean.agg(
    count("*").alias("valid_records"),
    countDistinct("event_id").alias("unique_events"),
    spark_sum("revenue").alias("total_revenue")
).show()

valid_count = clean.count()
rejected_count = rejected.count()
unique_count = clean.select("event_id").distinct().count()

print(f"Valid records     : {valid_count}")
print(f"Rejected records  : {rejected_count}")
print(f"Total processed   : {valid_count + rejected_count}")
print(f"Duplicate events  : {valid_count - unique_count}")

assert valid_count + rejected_count == 100

print("STREAMING DATA RECONCILIATION PASSED")

spark.stop()
