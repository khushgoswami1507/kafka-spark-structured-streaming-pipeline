from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum

spark = (
    SparkSession.builder
    .appName("FinalRecoveryValidation")
    .config("spark.hadoop.fs.defaultFS", "file:///")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet("output/recovery_stream")

total = df.count()
unique = df.select("event_id").distinct().count()

unique_offsets = df.select(
    "partition", "offset"
).distinct().count()

actual_ids = {
    row.event_id
    for row in df.select("event_id").collect()
}

expected_ids = {
    f"REC-{i:04d}" for i in range(1, 51)
}

missing = expected_ids - actual_ids
unexpected = actual_ids - expected_ids

revenue = df.agg(
    spark_sum("revenue")
).first()[0]

expected_revenue = sum(
    i * 100 for i in range(1, 51)
)

incorrect_revenue = df.filter(
    col("revenue").isNull() |
    (
        col("revenue") !=
        col("event_id").substr(5, 4).cast("long") * 100
    )
).count()

print("\n========== RECOVERED DATA ==========")

df.orderBy("event_id").show(50, truncate=False)

print("\n========== PARTITION DISTRIBUTION ==========")

df.groupBy("partition").count().orderBy(
    "partition"
).show()

print("\n========== FINAL RECOVERY VALIDATION ==========")

print(f"Expected records       : 50")
print(f"Actual records         : {total}")
print(f"Unique event IDs       : {unique}")
print(f"Duplicate records      : {total - unique}")
print(f"Unique Kafka offsets   : {unique_offsets}")
print(f"Missing records        : {len(missing)}")
print(f"Unexpected records     : {len(unexpected)}")
print(f"Expected revenue       : {expected_revenue}")
print(f"Actual revenue         : {revenue}")
print(f"Incorrect revenue rows : {incorrect_revenue}")

assert total == 50
assert unique == 50
assert unique_offsets == 50
assert not missing
assert not unexpected
assert revenue == expected_revenue
assert incorrect_revenue == 0

print("\nALL RECOVERY VALIDATION CHECKS PASSED")
print("ZERO DATA LOSS AND ZERO DUPLICATES IN RECOVERY TEST")

spark.stop()
