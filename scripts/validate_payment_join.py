from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("PaymentJoinValidation")
    .config("spark.hadoop.fs.defaultFS", "file:///")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

joined = spark.read.parquet(
    "output/order_payment_join"
)

orders = spark.read.parquet(
    "output/unique_orders"
)

joined.createOrReplaceTempView("payments")

print("\n========== JOINED ORDERS ==========")

joined.select(
    "order_id", "category", "order_value",
    "payment_status", "realized_revenue"
).show(10, truncate=False)

print("\n========== PAYMENT STATUS SUMMARY ==========")

spark.sql("""
    SELECT
        payment_status,
        COUNT(*) AS orders,
        SUM(order_value) AS order_value,
        SUM(realized_revenue) AS realized_revenue
    FROM payments
    GROUP BY payment_status
""").show()

print("\n========== CATEGORY WISE REALIZED REVENUE ==========")

spark.sql("""
    SELECT
        category,
        SUM(realized_revenue) AS realized_revenue
    FROM payments
    GROUP BY category
    ORDER BY realized_revenue DESC
""").show()

print("\n========== FINAL JOIN VALIDATION ==========")

total = orders.count()
matched = joined.count()
unique = joined.select("order_id").distinct().count()

unmatched = orders.join(
    joined.select("order_id").distinct(),
    "order_id",
    "left_anti"
).count()

mismatches = joined.filter(
    "order_value != payment_amount"
).count()

print(f"Unique input orders : {total}")
print(f"Matched rows        : {matched}")
print(f"Unique matched IDs  : {unique}")
print(f"Unmatched orders    : {unmatched}")
print(f"Amount mismatches   : {mismatches}")

assert matched == unique
assert total == unique + unmatched
assert mismatches == 0
assert unmatched == 0

print("ALL JOIN VALIDATION CHECKS PASSED")

spark.stop()
