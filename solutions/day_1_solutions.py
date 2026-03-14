"""
PySpark Daily Practice — Day 1 — SOLUTIONS
Date: 14 March 2026
Topics: Window Functions (row_number/rank/dense_rank), Left Anti & Left Semi Joins, Deduplication
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime

spark = SparkSession.builder \
    .appName("PySpark Practice Day 1 Solutions") \
    .master("local[*]") \
    .getOrCreate()


# ============================================================
# Solution 1: Top N Products Per Category by Revenue
# ============================================================
# KEY INSIGHT:
#   - row_number(): Always assigns unique sequential numbers (1,2,3...) even for ties.
#                   Use when you need exactly N rows per group, no matter what.
#   - rank():       Ties share the same rank, but SKIPS the next rank(s).
#                   e.g., 1,2,2,4 — rank 3 is skipped.
#   - dense_rank(): Ties share the same rank, does NOT skip the next rank.
#                   e.g., 1,2,2,3 — this is what we need here.
#
# Since the problem says "top 2 products" but ties should share rank and
# we want ALL products with rank <= 2, dense_rank() is the correct choice.
# Using rank() would also work here but would skip rank 3 which could be
# confusing. Using row_number() would arbitrarily drop tied products.

data_q1 = [
    ("Electronics", "Laptop", 1500),
    ("Electronics", "Tablet", 1200),
    ("Electronics", "Phone", 1200),
    ("Electronics", "Charger", 100),
    ("Clothing", "Jacket", 800),
    ("Clothing", "Jeans", 600),
    ("Clothing", "T-Shirt", 600),
    ("Clothing", "Socks", 50),
    ("Grocery", "Rice", 300),
    ("Grocery", "Bread", 300),
    ("Grocery", "Butter", 300),
    ("Grocery", "Milk", 200),
]

df_sales = spark.createDataFrame(data_q1, ["category", "product", "revenue"])

# Define the window: partition by category, order by revenue descending
window_spec = Window.partitionBy("category").orderBy(F.col("revenue").desc())

# Apply dense_rank and filter for top 2
df_ranked = df_sales.withColumn("rnk", F.dense_rank().over(window_spec))
df_top2 = df_ranked.filter(F.col("rnk") <= 2)

print("=" * 60)
print("Solution 1: Top 2 Products Per Category (dense_rank)")
print("=" * 60)
df_top2.show()

# Bonus: Show the difference between all three ranking functions
df_all_ranks = df_sales.withColumn("row_number", F.row_number().over(window_spec)) \
                       .withColumn("rank", F.rank().over(window_spec)) \
                       .withColumn("dense_rank", F.dense_rank().over(window_spec))

print("Comparison of all ranking functions:")
df_all_ranks.show(truncate=False)


# ============================================================
# Solution 2: Find Customers Who Have Never Placed an Order
# ============================================================
# KEY INSIGHTS:
#   - LEFT ANTI JOIN: Returns rows from the LEFT table that have NO match in
#     the RIGHT table. Perfect for "find who is NOT in another table."
#   - LEFT SEMI JOIN: Returns rows from the LEFT table that HAVE a match in
#     the RIGHT table, but does NOT include columns from the right table.
#     It's like an EXISTS subquery in SQL.

customers_data = [
    (1, "Alice", "alice@email.com"),
    (2, "Bob", "bob@email.com"),
    (3, "Charlie", "charlie@email.com"),
    (4, "Diana", "diana@email.com"),
    (5, "Eve", "eve@email.com"),
    (6, "Frank", "frank@email.com"),
]

orders_data = [
    (101, 1, "2026-01-15", 250.00),
    (102, 2, "2026-01-16", 130.50),
    (103, 1, "2026-02-01", 89.99),
    (104, 3, "2026-02-10", 450.00),
    (105, 5, "2026-02-14", 75.00),
    (106, 2, "2026-03-01", 320.00),
    (107, 5, "2026-03-05", 215.50),
    (108, 3, "2026-03-10", 99.99),
]

df_customers = spark.createDataFrame(customers_data, ["id", "name", "email"])
df_orders = spark.createDataFrame(orders_data, ["order_id", "customer_id", "order_date", "amount"])

# Task A: Customers who have NEVER placed any order
df_no_orders = df_customers.join(
    df_orders,
    df_customers["id"] == df_orders["customer_id"],
    "left_anti"
)

print("=" * 60)
print("Solution 2A: Customers with NO orders (left anti join)")
print("=" * 60)
df_no_orders.select("id", "name").show()

# Task B: Customers who have placed AT LEAST ONE order
df_has_orders = df_customers.join(
    df_orders,
    df_customers["id"] == df_orders["customer_id"],
    "left_semi"
)

print("=" * 60)
print("Solution 2B: Customers with orders (left semi join)")
print("=" * 60)
df_has_orders.select("id", "name").show()

# Task C: Why left semi join > inner join + distinct
#
# PERFORMANCE EXPLANATION:
# Inner join + distinct:
#   1. Performs a full inner join → produces as many rows as there are matching
#      pairs. Alice has 2 orders, so she appears 2x. Bob has 2 orders → 2x.
#      This can EXPLODE row count (N customers × M orders each).
#   2. Then runs distinct/dropDuplicates which requires a SHUFFLE (expensive).
#   Total: Full join expansion + shuffle for dedup = BAD.
#
# Left semi join:
#   1. For each row in the left table, Spark only checks if at least ONE match
#      exists in the right table, then immediately moves on.
#   2. No row duplication, no need for distinct afterward.
#   3. Under the hood, Spark's Catalyst optimizer can use a hash semi join which
#      is significantly cheaper — it only probes, never builds output rows from
#      the right side.
#   Total: Single pass with early termination = GOOD.
#
# In SQL terms, left semi join is equivalent to:
#   SELECT * FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id)

# Showing the inner join approach for comparison (don't use this in production for this pattern)
df_inner_bad = df_customers.join(
    df_orders,
    df_customers["id"] == df_orders["customer_id"],
    "inner"
).select(df_customers["id"], df_customers["name"]).distinct()

print("Inner join + distinct (same result, worse performance):")
df_inner_bad.show()


# ============================================================
# Solution 3: Deduplicate Employee Records (Keep Latest)
# ============================================================
# KEY INSIGHT:
#   Deduplication is one of the most common real-world PySpark tasks.
#   The window function approach is the most flexible and is the standard
#   answer in interviews.

emp_data = [
    ("E01", "Alice", "Engineering", 90000, datetime(2026, 1, 15, 8, 0, 0)),
    ("E01", "Alice", "Engineering", 92000, datetime(2026, 2, 10, 12, 0, 0)),
    ("E01", "Alice", "Engineering", 95000, datetime(2026, 3, 1, 10, 0, 0)),
    ("E02", "Bob", "Sales", 68000, datetime(2026, 1, 20, 9, 30, 0)),
    ("E02", "Bob", "Sales", 72000, datetime(2026, 2, 28, 14, 30, 0)),
    ("E03", "Charlie", "Engineering", 85000, datetime(2026, 1, 5, 11, 0, 0)),
    ("E03", "Charlie", "Engineering", 88000, datetime(2026, 3, 10, 9, 0, 0)),
    ("E03", "Charlie", "Engineering", 85000, datetime(2026, 3, 10, 9, 0, 0)),
    ("E04", "Diana", "HR", 65000, datetime(2026, 2, 1, 15, 0, 0)),
    ("E04", "Diana", "HR", 69000, datetime(2026, 3, 5, 16, 0, 0)),
    ("E04", "Diana", "HR", 69000, datetime(2026, 3, 5, 16, 0, 0)),
]

df_employees = spark.createDataFrame(
    emp_data, ["emp_id", "name", "department", "salary", "updated_at"]
)

# ----- Task 1: Keep only the latest record per emp_id -----
# Window: partition by emp_id, order by updated_at DESC, then salary DESC (tiebreaker)
dedup_window = Window.partitionBy("emp_id").orderBy(
    F.col("updated_at").desc(),
    F.col("salary").desc()
)

df_with_rn = df_employees.withColumn("rn", F.row_number().over(dedup_window))
df_deduped = df_with_rn.filter(F.col("rn") == 1).drop("rn")

print("=" * 60)
print("Solution 3 Task 1: Deduplicated (latest record per employee)")
print("=" * 60)
df_deduped.show(truncate=False)

# ----- Task 2: Flag all rows with is_latest -----
df_flagged = df_employees.withColumn(
    "rn", F.row_number().over(dedup_window)
).withColumn(
    "is_latest", F.col("rn") == 1
).drop("rn")

print("=" * 60)
print("Solution 3 Task 2: All rows with is_latest flag")
print("=" * 60)
df_flagged.show(truncate=False)

# ----- Task 3a: Dedup using window + row_number (same as Task 1) -----
# This is the STANDARD and most flexible approach.
# Advantages:
#   - Can define complex ordering (multiple columns, tiebreakers)
#   - Can easily keep top N instead of just top 1
#   - Can flag rows (as shown in Task 2)
#   - Works with any column set

# ----- Task 3b: Dedup using groupBy + max -----
# This approach aggregates — it gives you the max updated_at per emp_id,
# then you join back to get the full row.

df_max_ts = df_employees.groupBy("emp_id").agg(
    F.max("updated_at").alias("max_updated_at")
)

# Join back to get the full record
df_dedup_groupby = df_employees.join(
    df_max_ts,
    (df_employees["emp_id"] == df_max_ts["emp_id"]) &
    (df_employees["updated_at"] == df_max_ts["max_updated_at"]),
    "inner"
).drop(df_max_ts["emp_id"]).drop("max_updated_at")

# PROBLEM: This still has duplicates! E03 has two rows with the same
# updated_at (2026-03-10 09:00:00) and E04 has an exact duplicate.
# The groupBy approach CANNOT handle tiebreakers without additional logic.

print("=" * 60)
print("Solution 3 Task 3b: groupBy+max approach (notice duplicates!)")
print("=" * 60)
df_dedup_groupby.show(truncate=False)

# LIMITATION OF groupBy + max:
#   1. Cannot handle tiebreakers — if multiple rows share the max value,
#      ALL of them are returned (you still get duplicates).
#   2. Cannot easily aggregate multiple columns independently — max(updated_at)
#      and max(salary) may come from DIFFERENT rows, giving you a Frankenstein
#      record that never existed.
#   3. To fix, you'd need another dedup step on top, defeating the purpose.
#
# CONCLUSION: Always prefer window + row_number() for deduplication.
# It's more readable, more flexible, and handles edge cases correctly.


spark.stop()
