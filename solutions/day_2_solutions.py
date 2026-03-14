"""
PySpark Daily Practice — Day 2 — SOLUTIONS
Date: 14 March 2026
Topics: Pivot/Unpivot, Explode & Collect_list, Running Aggregations (Window), Handling Nulls
"""

from pyspark.sql import SparkSession
from pyspark.sql.window import Window
import pyspark.sql.functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, ArrayType
)

spark = SparkSession.builder \
    .appName("PySpark Practice Day 2 Solutions") \
    .master("local[*]") \
    .getOrCreate()


# ============================================================
# Solution 1: Pivot and Unpivot Sales Data
# ============================================================
# KEY INSIGHTS:
#   - pivot() transforms distinct values of a column into separate columns.
#   - To unpivot (melt), PySpark doesn't have a direct function — use
#     selectExpr with the SQL `stack()` generator.
#   - Specifying pivot values explicitly avoids an extra pass over the data
#     (Spark otherwise needs a distinct() scan to discover all values).

data_q1 = [
    ("Alice", "Jan", 500),
    ("Alice", "Jan", 700),
    ("Alice", "Feb", 800),
    ("Alice", "Feb", 1000),
    ("Alice", "Mar", 900),
    ("Bob", "Jan", 950),
    ("Bob", "Mar", 600),
    ("Bob", "Mar", 800),
    ("Charlie", "Jan", 1100),
    ("Charlie", "Feb", 1300),
    ("Charlie", "Mar", 700),
    ("Charlie", "Mar", 600),
]

df_monthly = spark.createDataFrame(data_q1, ["salesperson", "month", "amount"])

# ----- Task A: Pivot -----
# Specifying pivot values ["Jan", "Feb", "Mar"] for better performance
df_pivoted = (
    df_monthly
    .groupBy("salesperson")
    .pivot("month", ["Jan", "Feb", "Mar"])
    .agg(F.sum("amount"))
    .fillna(0)
)

print("=" * 60)
print("Solution 1A: Pivoted Sales Data")
print("=" * 60)
df_pivoted.show()

# ----- Task B: Unpivot using stack() -----
# stack(n, key1, val1, key2, val2, ...) creates n rows per input row
df_unpivoted = df_pivoted.selectExpr(
    "salesperson",
    "stack(3, 'Jan', Jan, 'Feb', Feb, 'Mar', Mar) as (month, total_sales)"
).filter(F.col("total_sales") > 0)

print("=" * 60)
print("Solution 1B: Unpivoted (back to long format)")
print("=" * 60)
df_unpivoted.show()

# ----- Task C: Pivot Performance Explanation -----
# PIVOT PERFORMANCE:
#   When you call .pivot("month"):
#     1. Spark first performs a DISTINCT scan on the "month" column to discover
#        all unique values. This is an extra shuffle/aggregation step.
#     2. Then it performs the actual grouped aggregation with one output column
#        per distinct value.
#   When you call .pivot("month", ["Jan", "Feb", "Mar"]):
#     1. The distinct scan is SKIPPED entirely — Spark already knows the values.
#     2. This saves one shuffle stage and significantly improves performance
#        on large datasets.
#   Additionally:
#     - High cardinality pivot columns (many distinct values) create very wide
#       DataFrames which can cause memory issues.
#     - Pivot is essentially a combination of groupBy + agg + conditional logic.
#       Under the hood, Spark translates pivot into a series of
#       sum(CASE WHEN month = 'Jan' THEN amount END) expressions.


# ============================================================
# Solution 2: Explode, Collect_list, and Array Operations
# ============================================================
# KEY INSIGHTS:
#   - split() converts a string to an array.
#   - explode() creates one row per array element (like UNNEST in SQL).
#   - collect_list() aggregates values into an array (preserves duplicates).
#   - collect_set() aggregates values into an array (removes duplicates).
#   - array_intersect() finds common elements between two arrays.

data_q2 = [
    ("E01", "Alice", "Data", "PySpark,Python,SQL"),
    ("E02", "Bob", "Data", "Python,Scala,Hadoop"),
    ("E03", "Charlie", "Web", "JavaScript,React,Python"),
    ("E04", "Diana", "ML", "Python,PySpark,SQL"),
    ("E05", "Eve", "Web", "TypeScript,JavaScript,Python,CSS"),
    ("E06", "Frank", "ML", "TensorFlow,Python,R"),
]

df_skills = spark.createDataFrame(data_q2, ["emp_id", "name", "department", "skills"])

# ----- Task A: Split and Explode -----
df_with_array = df_skills.withColumn(
    "skills_array", F.split(F.col("skills"), ",")
)

df_exploded = df_with_array.withColumn(
    "skill", F.explode(F.col("skills_array"))
).drop("skills", "skills_array")

print("=" * 60)
print("Solution 2A: Exploded skills (one row per skill)")
print("=" * 60)
df_exploded.show(truncate=False)

# ----- Task B: Employees sharing at least one skill with Alice -----
# Approach 1: Using array_intersect (elegant, no explosion needed)
alice_skills = (
    df_skills.filter(F.col("name") == "Alice")
    .select(F.split(F.col("skills"), ",").alias("alice_skills"))
    .collect()[0]["alice_skills"]
)

df_shared = (
    df_skills.filter(F.col("name") != "Alice")
    .withColumn("skills_array", F.split(F.col("skills"), ","))
    .withColumn("common", F.array_intersect(F.col("skills_array"), F.lit(alice_skills)))
    .filter(F.size(F.col("common")) > 0)
    .select("emp_id", "name", "common")
)

print("=" * 60)
print("Solution 2B: Employees sharing skills with Alice")
print("=" * 60)
df_shared.show(truncate=False)

# Approach 2: Using exploded data + join (more traditional)
alice_exploded = df_exploded.filter(F.col("name") == "Alice").select(
    F.col("skill").alias("alice_skill")
)

df_shared_v2 = (
    df_exploded.filter(F.col("name") != "Alice")
    .join(alice_exploded, df_exploded["skill"] == alice_exploded["alice_skill"], "left_semi")
    .select("emp_id", "name")
    .distinct()
)

print("Approach 2 (join after explode):")
df_shared_v2.show()

# ----- Task C: Collect unique skills per department -----
df_dept_skills = (
    df_exploded
    .groupBy("department")
    .agg(F.collect_set("skill").alias("all_skills"))
)

print("=" * 60)
print("Solution 2C: Unique skills per department")
print("=" * 60)
df_dept_skills.show(truncate=False)

# ----- Task D: Department with the most unique skills -----
df_skill_count = df_dept_skills.withColumn(
    "skill_count", F.size(F.col("all_skills"))
)

max_count = df_skill_count.agg(F.max("skill_count")).collect()[0][0]

df_top_dept = df_skill_count.filter(
    F.col("skill_count") == max_count
).select("department", "skill_count")

print("=" * 60)
print("Solution 2D: Department with most unique skills")
print("=" * 60)
df_top_dept.show()


# ============================================================
# Solution 3: Running / Cumulative Aggregations
# ============================================================
# KEY INSIGHTS:
#   - Window frames control which rows are included in the calculation:
#     * rowsBetween(Window.unboundedPreceding, 0) = all rows from start to current
#     * rowsBetween(-2, 0) = current row + 2 preceding rows
#   - lag(col, n) gives the value n rows before the current row.
#   - The default frame for orderBy windows (without explicit bounds) depends
#     on the function: aggregate functions default to RANGE BETWEEN UNBOUNDED
#     PRECEDING AND CURRENT ROW.

data_q3 = [
    ("A001", "2026-03-01", 100),
    ("A001", "2026-03-02", 250),
    ("A001", "2026-03-03", 180),
    ("A001", "2026-03-04", 300),
    ("A001", "2026-03-05", 50),
    ("A002", "2026-03-01", 500),
    ("A002", "2026-03-02", 200),
    ("A002", "2026-03-03", 350),
    ("A002", "2026-03-04", 100),
]

df_txn = spark.createDataFrame(data_q3, ["account", "transaction_date", "amount"])
df_txn = df_txn.withColumn("transaction_date", F.col("transaction_date").cast("date"))

# Define base window partitioned by account, ordered by date
base_window = Window.partitionBy("account").orderBy("transaction_date")

# Task A: Running Total — unbounded preceding to current row
running_total_window = base_window.rowsBetween(Window.unboundedPreceding, Window.currentRow)

# Task B: 3-Day Moving Average — current row + 2 preceding
moving_avg_window = base_window.rowsBetween(-2, Window.currentRow)

# Task C: Running Max — same frame as running total
running_max_window = base_window.rowsBetween(Window.unboundedPreceding, Window.currentRow)

# Task D: Day-over-Day Change — use lag
df_result = (
    df_txn
    .withColumn("running_tot", F.sum("amount").over(running_total_window))
    .withColumn("moving_avg", F.round(F.avg("amount").over(moving_avg_window), 2))
    .withColumn("running_max", F.max("amount").over(running_max_window))
    .withColumn("day_change", F.col("amount") - F.lag("amount", 1).over(base_window))
)

print("=" * 60)
print("Solution 3: Running Aggregations (all tasks combined)")
print("=" * 60)
df_result.show()

# EXPLANATION OF WINDOW FRAMES:
#   rowsBetween(start, end):
#     - Window.unboundedPreceding = first row in partition
#     - Window.currentRow (or 0) = current row
#     - Window.unboundedFollowing = last row in partition
#     - Negative integers = N rows before current
#     - Positive integers = N rows after current
#
#   rangeBetween vs rowsBetween:
#     - rowsBetween: physical rows (count of rows)
#     - rangeBetween: logical range based on the ORDER BY column value
#       e.g., rangeBetween(-2, 0) on a date column includes all rows
#       within 2 units of the current value (not necessarily 2 rows)
#
#   For the moving average, we used rowsBetween(-2, 0) which includes
#   the current row and up to 2 preceding rows. If there are fewer than
#   2 preceding rows (e.g., first row), it just uses what's available.


# ============================================================
# Solution 4: Handling Nulls and Null-Safe Joins
# ============================================================
# KEY INSIGHTS:
#   - na.fill() / fillna() replaces nulls with a specified value.
#   - Column.eqNullSafe() or the <=> operator treats null == null as TRUE.
#   - coalesce(col1, col2) returns the first non-null value.
#   - Null handling is critical in real-world pipelines where data quality
#     is never guaranteed.

data_sys_a = [
    (1, "Alice", "alice@company.com", 30, "Sales"),
    (2, "Bob", None, 25, "IT"),
    (3, None, None, None, None),
    (4, "Diana", "diana@company.com", None, "IT"),
]

data_sys_b = [
    (1, "Alice A.", "alice@other.com", 31, "Sales"),
    (2, "Robert", "bob@other.com", 26, "IT"),
    (3, "Charlie", "charlie@other.com", 35, None),
    (4, "Diana D.", "diana@other.com", 29, "IT"),
]

schema = StructType([
    StructField("user_id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("age", IntegerType(), True),
    StructField("dept", StringType(), True),
])

df_sys_a = spark.createDataFrame(data_sys_a, schema)
df_sys_b = spark.createDataFrame(data_sys_b, schema)

# ----- Task A: Fill nulls -----
# Calculate average age (ignoring nulls — avg() does this automatically)
avg_age = df_sys_a.agg(F.round(F.avg("age")).cast("integer")).collect()[0][0]
print(f"Average age (rounded): {avg_age}")

df_filled = (
    df_sys_a
    .fillna({"email": "unknown@company.com"})
    .fillna({"age": avg_age})
)

print("=" * 60)
print("Solution 4A: Nulls filled")
print("=" * 60)
df_filled.show(truncate=False)

# ----- Task B: Null-safe join on dept -----
# Regular join: df_sys_a["dept"] == df_sys_b["dept"]
#   → NULL == NULL evaluates to NULL (falsy) → rows with null dept don't match
#
# Null-safe join: df_sys_a["dept"].eqNullSafe(df_sys_b["dept"])
#   → NULL <=> NULL evaluates to TRUE → rows with null dept DO match

df_null_safe = df_sys_a.alias("a").join(
    df_sys_b.alias("b"),
    F.col("a.user_id") == F.col("b.user_id"),  # primary join on user_id
    "inner"
)

# Demonstrate the null-safe behavior on dept specifically:
# Let's join on dept column using eqNullSafe
df_dept_join_regular = df_sys_a.alias("a").join(
    df_sys_b.alias("b"),
    F.col("a.dept") == F.col("b.dept"),
    "inner"
)

df_dept_join_nullsafe = df_sys_a.alias("a").join(
    df_sys_b.alias("b"),
    F.col("a.dept").eqNullSafe(F.col("b.dept")),
    "inner"
)

print("=" * 60)
print("Solution 4B: Regular join on dept (null rows missing!)")
print("=" * 60)
df_dept_join_regular.select("a.user_id", "a.name", "a.dept", "b.user_id", "b.name", "b.dept").show()

print("Null-safe join on dept (null rows included!):")
df_dept_join_nullsafe.select("a.user_id", "a.name", "a.dept", "b.user_id", "b.name", "b.dept").show()

# ----- Task C: Coalesce columns from both systems -----
# Join on user_id, then coalesce each column preferring system_a values
df_merged = df_sys_a.alias("a").join(
    df_sys_b.alias("b"),
    F.col("a.user_id") == F.col("b.user_id"),
    "full_outer"
)

df_coalesced = df_merged.select(
    F.coalesce(F.col("a.user_id"), F.col("b.user_id")).alias("user_id"),
    F.coalesce(F.col("a.name"), F.col("b.name")).alias("name"),
    F.coalesce(F.col("a.email"), F.col("b.email")).alias("email"),
    F.coalesce(F.col("a.age"), F.col("b.age")).alias("age"),
    F.coalesce(F.col("a.dept"), F.col("b.dept")).alias("dept"),
)

print("=" * 60)
print("Solution 4C: Coalesced data (prefer system_a, fallback to system_b)")
print("=" * 60)
df_coalesced.show(truncate=False)

# COALESCE EXPLANATION:
#   coalesce(col1, col2, ...) returns the FIRST non-null value from the
#   provided columns. This is the standard pattern for merging data from
#   multiple sources with different levels of completeness:
#     - coalesce(a.name, b.name) → uses a.name if not null, else b.name
#   This is equivalent to SQL's COALESCE function and Python's
#   "a if a is not None else b" pattern.


spark.stop()
