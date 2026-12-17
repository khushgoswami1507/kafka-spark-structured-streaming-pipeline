from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("KafkaSparkConnectivityTest")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders_stream")
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

print("\n========== KAFKA DATAFRAME SCHEMA ==========")
df.printSchema()

print("\n========== KAFKA MESSAGE SAMPLE ==========")

df.selectExpr(
    "CAST(key AS STRING) AS key",
    "CAST(value AS STRING) AS value",
    "partition",
    "offset"
).show(5, truncate=False)

print("\n========== PARTITION DISTRIBUTION ==========")

df.groupBy("partition").count().orderBy("partition").show()

print(f"TOTAL KAFKA MESSAGES: {df.count()}")

print("SPARK-KAFKA CONNECTIVITY SUCCESSFUL")

spark.stop()
