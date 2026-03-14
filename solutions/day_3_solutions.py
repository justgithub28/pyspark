"""
PySpark Daily Practice — Day 3 — SOLUTIONS
Date: 14 March 2026
Topics: String & Date Functions, Self Joins + Conditional Logic (when/otherwise)
"""

from pyspark.sql import SparkSession
from pyspark.sql.window import Window
import pyspark.sql.functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, DateType
)

spark = SparkSession.builder \
    .appName("PySpark Practice Day 3 Solutions") \
    .master("local[*]") \
    .getOrCreate()


# ============================================================
# Solution 1: Parse & Transform Messy Log Data
# ============================================================
# KEY INSIGHTS:
#   - regexp_extract(col, pattern, groupIdx) extracts a capture group from a regex.
#   - For inconsistent date formats, use coalesce() over multiple to_timestamp()
#     calls, each trying a different format. First non-null wins.
#   - when().when().otherwise() is PySpark's equivalent of SQL CASE WHEN.
#   - For "mode" (most common value), use a window function or groupBy trick.

data_q1 = [
    (1, "2026-03-01 08:15:22 INFO user=alice Login successful"),
    (2, "01/Mar/2026:09:30:45 WARN user=bob Disk usage at 85%"),
    (3, "Mar 02, 2026 11:00:00 ERROR user=alice NullPointerException in module X"),
    (4, "2026-03-03 14:22:10 INFO user=charlie Batch job started"),
    (5, "03/Mar/2026:16:45:33 WARN user=bob Connection pool near limit"),
    (6, "Mar 05, 2026 09:10:00 INFO user=alice Report generated successfully"),
    (7, "2026-03-06 10:30:00 WARN user=alice Session timeout warning"),
    (8, "06/Mar/2026:11:15:22 ERROR user=bob OutOfMemoryError in executor 3"),
    (9, "Mar 07, 2026 08:00:00 INFO user=charlie Daily ETL pipeline completed"),
    (10, "2026-03-08 13:45:00 INFO user=charlie Cache refresh triggered"),
    (11, "2026-03-09 17:20:00 WARN user=bob Slow query detected (>5s)"),
    (12, "10/Mar/2026:10:00:00 ERROR user=alice Deadlock detected in table orders"),
    (13, "Mar 10, 2026 12:30:00 INFO user=alice Data export completed"),
]

df_logs = spark.createDataFrame(data_q1, ["log_id", "raw_log"])

# ----- Task A: Parse raw log into structured columns -----

# Step 1: Extract the log level (INFO, WARN, ERROR)
df_parsed = df_logs.withColumn(
    "level", F.regexp_extract("raw_log", r"\b(INFO|WARN|ERROR)\b", 1)
)

# Step 2: Extract the user from "user=<username>"
df_parsed = df_parsed.withColumn(
    "user", F.regexp_extract("raw_log", r"user=(\w+)", 1)
)

# Step 3: Extract the message — everything after "user=<username> "
df_parsed = df_parsed.withColumn(
    "message", F.regexp_extract("raw_log", r"user=\w+\s+(.*)", 1)
)

# Step 4: Extract the raw timestamp string (everything before the log level)
df_parsed = df_parsed.withColumn(
    "raw_ts", F.trim(F.regexp_extract("raw_log", r"^(.*?)\s+(?:INFO|WARN|ERROR)", 1))
)

# Step 5: Parse timestamps — try multiple formats with coalesce
# Format 1: "2026-03-01 08:15:22" → "yyyy-MM-dd HH:mm:ss"
# Format 2: "01/Mar/2026:09:30:45" → "dd/MMM/yyyy:HH:mm:ss"
# Format 3: "Mar 02, 2026 11:00:00" → "MMM dd, yyyy HH:mm:ss"
df_parsed = df_parsed.withColumn(
    "timestamp",
    F.coalesce(
        F.to_timestamp("raw_ts", "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp("raw_ts", "dd/MMM/yyyy:HH:mm:ss"),
        F.to_timestamp("raw_ts", "MMM dd, yyyy HH:mm:ss"),
    )
)

df_structured = df_parsed.select("log_id", "timestamp", "level", "user", "message")

print("=" * 60)
print("Solution 1A: Parsed log data")
print("=" * 60)
df_structured.show(truncate=False)


# ----- Task B: Add severity_score -----
df_with_severity = df_structured.withColumn(
    "severity_score",
    F.when(F.col("level") == "ERROR", 3)
     .when(F.col("level") == "WARN", 2)
     .otherwise(1)
)

print("=" * 60)
print("Solution 1B: With severity score")
print("=" * 60)
df_with_severity.show(truncate=False)


# ----- Task C: Per-user aggregations -----
# For the "mode" (most common level), we need a subquery approach:
# 1. Count occurrences of each (user, level) pair
# 2. Use row_number() to pick the most frequent one per user

df_level_counts = (
    df_structured
    .groupBy("user", "level")
    .agg(F.count("*").alias("level_count"))
)

mode_window = Window.partitionBy("user").orderBy(F.col("level_count").desc())

df_mode = (
    df_level_counts
    .withColumn("rn", F.row_number().over(mode_window))
    .filter(F.col("rn") == 1)
    .select("user", F.col("level").alias("common_level"))
)

# Main aggregation
df_user_stats = (
    df_structured
    .groupBy("user")
    .agg(
        F.count("*").alias("total_logs"),
        F.sum(F.when(F.col("level") == "ERROR", 1).otherwise(0)).alias("error_count"),
        F.datediff(F.max("timestamp"), F.min("timestamp")).alias("day_range"),
    )
)

# Join with mode
df_user_stats = df_user_stats.join(df_mode, on="user", how="left")

print("=" * 60)
print("Solution 1C: Per-user statistics")
print("=" * 60)
df_user_stats.show()


# ----- Task D: Reformat timestamps -----
df_formatted = df_with_severity.withColumn(
    "formatted_ts", F.date_format("timestamp", "dd-MMM-yyyy HH:mm:ss")
)

print("=" * 60)
print("Solution 1D: Reformatted timestamps")
print("=" * 60)
df_formatted.select("formatted_ts", "level", "user", "message").show(truncate=False)

# EXPLANATION — regexp_extract:
#   regexp_extract(col, pattern, idx) applies a Java regex to the column.
#   idx=0 returns the entire match, idx=1 returns the first capture group, etc.
#   The regex is applied per-row and is vectorized in Spark's code-gen engine.
#
#   For date parsing, coalesce over multiple to_timestamp() is the idiomatic
#   approach. Each to_timestamp returns null if the format doesn't match,
#   and coalesce picks the first non-null. This avoids UDFs entirely.
#
#   For the "mode" aggregation, there's no built-in mode() in PySpark.
#   The window + row_number approach is the standard pattern — groupBy
#   to count, then pick the top-1 per group. An alternative is to use
#   Spark SQL's inline CASE WHEN with groupBy, but that's less flexible.


# ============================================================
# Solution 2: Employee Hierarchy & Conditional Transformations
# ============================================================
# KEY INSIGHTS:
#   - Self join: join a table to itself using aliases.
#     df.alias("e").join(df.alias("m"), col("e.manager_id") == col("m.emp_id"))
#   - For null manager (CEO), use left join + coalesce/when.
#   - when().when().otherwise() evaluates top-down; first match wins.
#   - Recursive graph traversal (management chains) is NOT Spark's strength.
#     Spark operates on flat/tabular data. For tree/graph traversal, use
#     GraphFrames, or collect to driver and traverse in Python.

data_q2 = [
    ("E01", "Alice", "C-Suite", 180000, None),
    ("E02", "Bob", "Engg", 120000, "E01"),
    ("E03", "Charlie", "Engg", 95000, "E02"),
    ("E04", "Diana", "Sales", 110000, "E01"),
    ("E05", "Eve", "Engg", 72000, "E02"),
    ("E06", "Frank", "Sales", 65000, "E04"),
    ("E07", "Grace", "Engg", 100000, "E03"),
]

df_emp = spark.createDataFrame(
    data_q2, ["emp_id", "name", "department", "salary", "manager_id"]
)

# ----- Task A: Self join — employee with manager name -----
df_with_mgr = (
    df_emp.alias("e")
    .join(
        df_emp.alias("m"),
        F.col("e.manager_id") == F.col("m.emp_id"),
        "left"
    )
    .select(
        F.col("e.emp_id"),
        F.col("e.name"),
        F.col("e.department"),
        F.col("e.salary"),
        F.coalesce(F.col("m.name"), F.lit("No Manager")).alias("manager_name"),
    )
)

print("=" * 60)
print("Solution 2A: Employee with manager name (self join)")
print("=" * 60)
df_with_mgr.show()

# ----- Task B: Employees earning more than their manager -----
df_earns_more = (
    df_emp.alias("e")
    .join(
        df_emp.alias("m"),
        F.col("e.manager_id") == F.col("m.emp_id"),
        "inner"  # inner join excludes CEO (no manager)
    )
    .filter(F.col("e.salary") > F.col("m.salary"))
    .select(
        F.col("e.name").alias("emp_name"),
        F.col("e.salary").alias("emp_salary"),
        F.col("m.name").alias("manager_name"),
        F.col("m.salary").alias("manager_salary"),
    )
)

print("=" * 60)
print("Solution 2B: Employees earning more than their manager")
print("=" * 60)
df_earns_more.show()
# Grace (100000) > Charlie (95000) ← this is the only match


# ----- Task C: Salary band classification -----
df_banded = df_emp.withColumn(
    "band",
    F.when(F.col("salary") >= 150000, "Executive")
     .when(F.col("salary") >= 100000, "Senior")
     .when(F.col("salary") >= 70000, "Mid")
     .otherwise("Junior")
)

print("=" * 60)
print("Solution 2C: Salary bands")
print("=" * 60)
df_banded.show()

# Band summary
df_band_summary = (
    df_banded
    .groupBy("band")
    .agg(
        F.count("*").alias("count"),
        F.round(F.avg("salary"), 2).alias("avg_salary"),
    )
    .orderBy(F.col("avg_salary").desc())
)

print("Band Summary:")
df_band_summary.show()

# EXPLANATION — when/otherwise ordering:
#   F.when().when().otherwise() is evaluated TOP-DOWN, like SQL CASE WHEN.
#   The FIRST matching condition wins. So the order matters:
#     - Check >= 150000 first (Executive)
#     - Then >= 100000 (Senior) — this won't catch Executives because
#       they already matched the first condition
#     - Then >= 70000 (Mid)
#     - otherwise → Junior (everything else)
#   Reversing the order (checking >= 70000 first) would incorrectly
#   classify everyone ≥70k as "Mid".


# ----- Task D: Management chain for "Frank" -----
# Approach: iterative self-join (collect to Python for simplicity)
#
# WHY SPARK IS NOT IDEAL FOR RECURSIVE TRAVERSAL:
#   1. Spark has no native recursive CTE (unlike PostgreSQL's WITH RECURSIVE).
#   2. Each "level" of the hierarchy requires a separate join operation,
#      meaning you need as many joins as the tree depth — and you don't
#      know the depth in advance.
#   3. Each join is a full shuffle operation, which is expensive.
#   4. For deep trees or graphs, this creates a linearly growing DAG
#      with massive overhead.
#
# ALTERNATIVES:
#   - GraphFrames library: provides BFS/shortest paths on Spark.
#   - Collect to driver: for small hierarchies, collect the data to Python
#     and traverse in memory (dict lookup). This is often the pragmatic choice.
#   - Pre-compute: flatten the hierarchy into a materialized column
#     (e.g., "path" column: "E01>E04>E06") during ETL.
#   - SQL engines with recursive CTEs: use Presto, Trino, or PostgreSQL
#     for this type of query.

# Pragmatic approach: collect to dict, traverse in Python
emp_data = df_emp.select("emp_id", "name", "manager_id").collect()
emp_name_map = {row["emp_id"]: row["name"] for row in emp_data}
emp_mgr_map = {row["emp_id"]: row["manager_id"] for row in emp_data}
name_to_id = {row["name"]: row["emp_id"] for row in emp_data}

def get_management_chain(employee_name):
    """Walk up the hierarchy from an employee to the CEO."""
    chain = []
    current_id = name_to_id.get(employee_name)
    while current_id is not None:
        chain.append(emp_name_map[current_id])
        current_id = emp_mgr_map.get(current_id)
    return chain

frank_chain = get_management_chain("Frank")
print("=" * 60)
print("Solution 2D: Management chain for Frank")
print("=" * 60)
print(" → ".join(frank_chain))
# Expected: Frank → Diana → Alice

# Alternative: Spark-native iterative join approach (for reference)
# This works but is inefficient for deep hierarchies
df_chain = df_emp.filter(F.col("name") == "Frank").select(
    F.col("name").alias("employee"),
    F.col("manager_id"),
)

# Level 1: Frank's manager
df_chain_l1 = df_chain.join(
    df_emp.select(F.col("emp_id"), F.col("name").alias("mgr_l1"), F.col("manager_id").alias("mgr_l1_mgr_id")),
    df_chain["manager_id"] == F.col("emp_id"),
    "left"
).drop("emp_id", "manager_id")

# Level 2: Frank's manager's manager
df_chain_l2 = df_chain_l1.join(
    df_emp.select(F.col("emp_id"), F.col("name").alias("mgr_l2"), F.col("manager_id").alias("mgr_l2_mgr_id")),
    df_chain_l1["mgr_l1_mgr_id"] == F.col("emp_id"),
    "left"
).drop("emp_id", "mgr_l1_mgr_id")

print("\nSpark-native chain (hardcoded depth):")
df_chain_l2.show()
# employee=Frank, mgr_l1=Diana, mgr_l2=Alice


spark.stop()
