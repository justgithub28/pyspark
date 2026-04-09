"""
PySpark Daily Practice — Day 4 — SOLUTIONS
Date: 15 March 2026
Topics: Sessionization (lag/lead + cumsum), SCD Type 2, MapType/StructType Operations,
        Broadcast Joins & Data Skew Handling
"""

from pyspark.sql import SparkSession
from pyspark.sql.window import Window
import pyspark.sql.functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType,
    TimestampType, MapType, BooleanType, DateType
)
from datetime import datetime

spark = SparkSession.builder \
    .appName("PySpark Practice Day 4 Solutions") \
    .master("local[*]") \
    .getOrCreate()


# ============================================================
# Solution 1: Web Clickstream Sessionization
# ============================================================
# KEY INSIGHT:
#   The pattern is: lag → gap → binary flag → cumsum → session_id.
#   Cumulative sum of a binary "new session" flag works because each
#   time the flag is 1, the running total increments by 1, effectively
#   creating a new session counter. Rows with flag=0 keep the same
#   session number as the previous row.
#
#   This is one of the most commonly asked window function patterns
#   in data engineering interviews (Amazon, Meta, Netflix, etc.).

data_q1 = [
    ("U01", datetime(2026, 3, 1, 9, 0, 0), "Home"),
    ("U01", datetime(2026, 3, 1, 9, 10, 0), "Products"),
    ("U01", datetime(2026, 3, 1, 9, 25, 0), "Cart"),
    ("U01", datetime(2026, 3, 1, 11, 0, 0), "Home"),
    ("U01", datetime(2026, 3, 1, 11, 5, 0), "Products"),
    ("U02", datetime(2026, 3, 1, 10, 0, 0), "Home"),
    ("U02", datetime(2026, 3, 1, 10, 8, 0), "Search"),
    ("U02", datetime(2026, 3, 1, 10, 20, 0), "Products"),
    ("U02", datetime(2026, 3, 1, 14, 0, 0), "Home"),
    ("U02", datetime(2026, 3, 1, 14, 15, 0), "Cart"),
    ("U02", datetime(2026, 3, 1, 14, 30, 0), "Checkout"),
    ("U03", datetime(2026, 3, 1, 8, 0, 0), "Home"),
    ("U03", datetime(2026, 3, 1, 8, 12, 0), "Blog"),
    ("U03", datetime(2026, 3, 1, 8, 30, 0), "Blog"),
    ("U03", datetime(2026, 3, 1, 8, 45, 0), "Contact"),
]

df_clicks = spark.createDataFrame(data_q1, ["user_id", "timestamp", "page"])

# Task A: Previous timestamp using lag
user_window = Window.partitionBy("user_id").orderBy("timestamp")

df_with_prev = df_clicks.withColumn(
    "prev_timestamp", F.lag("timestamp").over(user_window)
)
df_with_prev.show(truncate=False)

# Task B: Gap in minutes between current and previous click
df_with_gap = df_with_prev.withColumn(
    "gap_minutes",
    (F.unix_timestamp("timestamp") - F.unix_timestamp("prev_timestamp")) / 60
)
df_with_gap.show(truncate=False)

# Task C: New session flag (1 if gap > 30 or first click, else 0)
df_with_flag = df_with_gap.withColumn(
    "new_session_flag",
    F.when(
        F.col("prev_timestamp").isNull() | (F.col("gap_minutes") > 30), 1
    ).otherwise(0)
)
df_with_flag.show(truncate=False)

# Task D: Session ID via cumulative sum of the flag
df_with_session = df_with_flag.withColumn(
    "session_num",
    F.sum("new_session_flag").over(user_window.rowsBetween(Window.unboundedPreceding, Window.currentRow))
).withColumn(
    "session_id",
    F.concat(F.col("user_id"), F.lit("_S"), F.col("session_num"))
)
df_with_session.select("user_id", "timestamp", "page", "session_id").show(truncate=False)

# Task E: Session-level aggregations
df_session_summary = df_with_session.groupBy("session_id").agg(
    F.min("timestamp").alias("session_start"),
    F.max("timestamp").alias("session_end"),
    F.count("page").alias("page_count"),
    F.round(
        (F.unix_timestamp(F.max("timestamp")) - F.unix_timestamp(F.min("timestamp"))) / 60, 2
    ).alias("session_duration_minutes")
)
df_session_summary.orderBy("session_id").show(truncate=False)


# ============================================================
# Solution 2: Slowly Changing Dimension Type 2 (SCD-2)
# ============================================================
# KEY INSIGHT:
#   SCD-2 maintains full history. The logic is:
#   1. Join existing current records with updates on the business key (c_id).
#   2. Compare attributes to detect changes.
#   3. For changed records: close the old (set effective_end, is_current=False)
#      and insert new (effective_start=update_date, effective_end=9999-12-31, is_current=True).
#   4. Unchanged records pass through as-is.
#   5. Brand new customers (in updates but not in existing) get inserted directly.
#
#   In production, you'd use Delta Lake MERGE for this — much cleaner.

existing_data = [
    ("C1", "Alice", "New York", "Gold", "2025-01-01", "9999-12-31", True),
    ("C2", "Bob", "Seattle", "Silver", "2025-06-15", "9999-12-31", True),
    ("C3", "Charlie", "Boston", "Gold", "2025-03-10", "9999-12-31", True),
    ("C4", "Diana", "Denver", "Bronze", "2025-09-01", "9999-12-31", True),
]

existing_schema = StructType([
    StructField("c_id", StringType()),
    StructField("name", StringType()),
    StructField("city", StringType()),
    StructField("tier", StringType()),
    StructField("effective_start", StringType()),
    StructField("effective_end", StringType()),
    StructField("is_current", BooleanType()),
])

df_existing = spark.createDataFrame(existing_data, existing_schema) \
    .withColumn("effective_start", F.col("effective_start").cast("date")) \
    .withColumn("effective_end", F.col("effective_end").cast("date"))

updates_data = [
    ("C1", "Alice", "Chicago", "Platinum"),
    ("C2", "Bob", "Seattle", "Silver"),
    ("C4", "Diana", "Austin", "Silver"),
    ("C5", "Eve", "San Diego", "Silver"),
]

df_updates = spark.createDataFrame(updates_data, ["c_id", "name", "city", "tier"])
update_date = "2026-03-15"

# Task A: Identify changes by joining current records with updates
df_joined = df_existing.filter(F.col("is_current") == True).alias("e").join(
    df_updates.alias("u"),
    F.col("e.c_id") == F.col("u.c_id"),
    "full_outer"
)

# Detect which customers have changed attributes
df_change_flag = df_joined.withColumn(
    "has_changed",
    F.when(
        F.col("e.c_id").isNull(), F.lit("new")           # new customer
    ).when(
        F.col("u.c_id").isNull(), F.lit("unchanged")     # no update for this customer
    ).when(
        (F.col("e.city") != F.col("u.city")) |
        (F.col("e.tier") != F.col("u.tier")),
        F.lit("changed")
    ).otherwise(F.lit("unchanged"))
)

# Task B & C: Build the final dimension

# 1) Unchanged records — keep as-is
df_unchanged = df_change_flag.filter(
    F.col("has_changed") == "unchanged"
).select(
    F.col("e.c_id"), F.col("e.name"), F.col("e.city"), F.col("e.tier"),
    F.col("e.effective_start"), F.col("e.effective_end"), F.col("e.is_current")
)

# Also include historical (non-current) records that are not part of this update
df_historical = df_existing.filter(F.col("is_current") == False)

# 2) Changed records — close the old record
df_closed = df_change_flag.filter(
    F.col("has_changed") == "changed"
).select(
    F.col("e.c_id"), F.col("e.name"), F.col("e.city"), F.col("e.tier"),
    F.col("e.effective_start"),
    F.date_sub(F.lit(update_date).cast("date"), 1).alias("effective_end"),
    F.lit(False).alias("is_current")
)

# 3) Changed records — create new record with updated attributes
df_new_version = df_change_flag.filter(
    F.col("has_changed") == "changed"
).select(
    F.col("u.c_id"), F.col("u.name"), F.col("u.city"), F.col("u.tier"),
    F.lit(update_date).cast("date").alias("effective_start"),
    F.lit("9999-12-31").cast("date").alias("effective_end"),
    F.lit(True).alias("is_current")
)

# 4) Brand new customers
df_brand_new = df_change_flag.filter(
    F.col("has_changed") == "new"
).select(
    F.col("u.c_id"), F.col("u.name"), F.col("u.city"), F.col("u.tier"),
    F.lit(update_date).cast("date").alias("effective_start"),
    F.lit("9999-12-31").cast("date").alias("effective_end"),
    F.lit(True).alias("is_current")
)

# Combine everything
df_final_dim = df_historical \
    .unionByName(df_unchanged) \
    .unionByName(df_closed) \
    .unionByName(df_new_version) \
    .unionByName(df_brand_new) \
    .orderBy("c_id", "effective_start")

df_final_dim.show(truncate=False)

# Task D: Multiple updates per customer in one batch (comment)
# If the same customer appears multiple times in a single updates batch
# (e.g., C1 changes city twice), you must:
#   1. Order the updates by some sequence/timestamp column.
#   2. Use a window function (row_number) to identify the LATEST update per customer.
#   3. Only apply the final state as the new current record.
#   Alternatively, use a loop to apply updates sequentially, but this is expensive.
#   In Delta Lake, the MERGE statement with WHEN MATCHED conditions handles this
#   more elegantly via merge conditions and ordering.


# ============================================================
# Solution 3: MapType & StructType Operations
# ============================================================
# KEY INSIGHT:
#   - from_json requires a schema — you must define the expected structure.
#   - MapType is ideal for dynamic key-value data where keys aren't fixed.
#   - StructType is ideal when keys are known and fixed at schema definition time.
#   - Higher-order functions (transform, filter, map_filter) operate on complex
#     types without exploding — much more efficient.

data_q3_main = [
    ("P001", '{"color":"Red","weight_kg":1.5,"material":"Metal"}',
     "brand=Acme,origin=US,category=tools"),
    ("P002", '{"color":"Blue","weight_kg":0.8,"material":"Plastic"}',
     "brand=BetaCo,organic=yes,category=home"),
    ("P003", '{"color":"Green","weight_kg":2.1,"material":"Wood"}',
     "brand=Acme,origin=EU,category=garden"),
    ("P004", '{"color":"Black","weight_kg":0.3,"material":"Carbon"}',
     "brand=GammaTech,category=electronics,premium=yes"),
]

df_products = spark.createDataFrame(data_q3_main, ["pid", "attributes_json", "tags_str"])

data_q3_features = [
    ("P001", ["durability", "design", "value"], [5, 3, 4]),
    ("P002", ["durability", "design", "value"], [4, 5, 3]),
    ("P003", ["durability", "design", "value"], [3, 4, 5]),
    ("P004", ["durability", "design", "value"], [5, 5, 5]),
]

df_features = spark.createDataFrame(
    data_q3_features, ["pid", "feature_names", "feature_scores"]
)

# Task A: Parse JSON string into struct, extract columns
attr_schema = StructType([
    StructField("color", StringType()),
    StructField("weight_kg", DoubleType()),
    StructField("material", StringType()),
])

df_parsed = df_products.withColumn(
    "attributes", F.from_json("attributes_json", attr_schema)
).select(
    "pid",
    F.col("attributes.color").alias("color"),
    F.col("attributes.weight_kg").alias("weight_kg"),
    F.col("attributes.material").alias("material"),
    "tags_str"   # keep for Task B
)
df_parsed.show()

# Task B: Parse "k=v,k=v" string into MapType
# Strategy: split by comma → explode → split each by "=" → rebuild as map
# Or use str_to_map (available in Spark 3.x+)
df_with_map = df_products.withColumn(
    "tags_map", F.expr("str_to_map(tags_str, ',', '=')")
)

df_map_ops = df_with_map.select(
    "pid",
    "tags_map",
    F.col("tags_map")["brand"].alias("brand_value"),
    F.array_contains(F.map_keys("tags_map"), "organic").alias("has_organic"),
    F.map_keys("tags_map").alias("all_keys"),
)
df_map_ops.show(truncate=False)

# Task C: map_from_arrays + filter entries where score >= 4
df_feature_map = df_features.withColumn(
    "feature_map", F.map_from_arrays("feature_names", "feature_scores")
)

# Use map_filter (Spark 3.x higher-order function) to keep only score >= 4
df_filtered = df_feature_map.withColumn(
    "filtered_features",
    F.map_filter("feature_map", lambda k, v: v >= 4)
)
df_filtered.select("pid", "feature_map", "filtered_features").show(truncate=False)

# Task D: Struct ↔ JSON roundtrip
df_struct = df_products.withColumn(
    "attributes", F.from_json("attributes_json", attr_schema)
)

# Struct → JSON
df_to_json = df_struct.withColumn(
    "json_again", F.to_json("attributes")
)

# JSON → Struct (roundtrip)
df_roundtrip = df_to_json.withColumn(
    "parsed_back", F.from_json("json_again", attr_schema)
)
df_roundtrip.select("pid", "attributes_json", "json_again", "parsed_back").show(truncate=False)


# ============================================================
# Solution 4: Broadcast Join & Data Skew Handling
# ============================================================
# KEY INSIGHT:
#   Broadcast join: Spark sends the entire small table to every executor,
#   avoiding a shuffle on the large table. O(n) instead of O(n log n).
#   Salting: artificially breaks up a hot key into N sub-keys, distributing
#   load across N tasks instead of 1. Must replicate the other table N times.

txn_data = [
    ("T0001", "US", 120.50),
    ("T0002", "GB", 85.00),
    ("T0003", "US", 200.00),
    ("T0004", "US", 55.75),
    ("T0005", "JP", 310.00),
    ("T0006", "US", 89.99),
    ("T0007", "US", 145.00),
    ("T0008", "DE", 67.50),
    ("T0009", "US", 220.00),
    ("T0010", "US", 178.25),
    ("T0011", "IN", 95.00),
    ("T0012", "US", 330.00),
]

df_txn = spark.createDataFrame(txn_data, ["txn_id", "country_code", "amount"])

country_data = [
    ("US", "United States"),
    ("GB", "United Kingdom"),
    ("JP", "Japan"),
    ("DE", "Germany"),
    ("IN", "India"),
    ("FR", "France"),
    ("CA", "Canada"),
]

df_countries = spark.createDataFrame(country_data, ["country_code", "country_name"])

agg_data = [
    ("US", 2026, 1, 50000.0),
    ("GB", 2026, 1, 12000.0),
    ("JP", 2026, 1, 18000.0),
    ("DE", 2026, 1, 9500.0),
    ("IN", 2026, 1, 7200.0),
]

df_country_agg = spark.createDataFrame(
    agg_data, ["country_code", "year", "quarter", "total_revenue"]
)

# Task A: Broadcast join
# Use F.broadcast() hint to tell Spark to broadcast the small table.
df_broadcast_result = df_txn.join(
    F.broadcast(df_countries),
    on="country_code",
    how="inner"
)
df_broadcast_result.show()

# EXPLANATION:
# - Use broadcast join when one table is small enough to fit in executor memory.
# - Default broadcast threshold: spark.sql.autoBroadcastJoinThreshold = 10MB (10485760 bytes).
#   Tables below this size are auto-broadcast by Spark. Set to -1 to disable.
# - If you broadcast a table that's too large, you'll get OOM (Out of Memory) errors
#   on driver/executors because the entire table must be collected and sent to every node.
# - You can force broadcast with F.broadcast() even for tables larger than the threshold,
#   but do so with caution.


# Task B: Salting technique for skewed join
SALT_BUCKETS = 4

# Step 1: Add random salt to the large (skewed) table
df_txn_salted = df_txn.withColumn(
    "salt", (F.rand() * SALT_BUCKETS).cast("int")
)

# Step 2: Replicate the smaller table N times with explicit salt values
# Create a DataFrame with salt values 0 to N-1
df_salt_values = spark.range(SALT_BUCKETS).withColumnRenamed("id", "salt")

# Cross join the aggregation table with salt values → N copies
df_country_agg_replicated = df_country_agg.crossJoin(df_salt_values)

# Step 3: Salted join on (country_code, salt)
df_salted_join = df_txn_salted.join(
    df_country_agg_replicated,
    on=["country_code", "salt"],
    how="inner"
)

# Step 4: Drop the salt column
df_salted_result = df_salted_join.drop("salt")
df_salted_result.show()


# Task C: Verify distribution before and after salting
print("=== BEFORE salting (skewed distribution) ===")
df_txn.groupBy("country_code").count().orderBy(F.col("count").desc()).show()

print("=== AFTER salting (distributed) ===")
df_txn_salted.groupBy("country_code", "salt").count() \
    .orderBy("country_code", "salt").show()


# Task D: Repartition vs Coalesce
df_repartitioned = df_salted_result.repartition(10, "country_code")
print(f"Partitions after repartition: {df_repartitioned.rdd.getNumPartitions()}")

# EXPLANATION:
# repartition(n, col):
#   - Full shuffle of data across the cluster.
#   - Can INCREASE or DECREASE the number of partitions.
#   - When a column is specified, data is hash-partitioned by that column.
#   - Useful when you need even distribution or partitioning by a key for downstream joins.
#
# coalesce(n):
#   - Avoids a full shuffle — simply combines existing partitions.
#   - Can only DECREASE the number of partitions, never increase.
#   - Faster than repartition when reducing partitions (e.g., before writing fewer files).
#   - Cannot increase partitions because it only merges — it never splits a partition.
#
# When to use:
#   - repartition: after heavy filtering (to rebalance), before a join on a key,
#     or when writing partitioned output (e.g., .partitionBy("date")).
#   - coalesce: before writing to reduce small files, or when you know you have
#     too many partitions and just need fewer without reshuffling.


# ============================================================
# Task E: Choosing the Right Number of Salt Buckets
# ============================================================
#
# HOW TO CHOOSE N (the number of salt buckets):
#
# 1) SKEW RATIO — the primary driver
#    - Skew ratio = (rows in hottest key) / (ideal rows per partition)
#    - Ideal rows per partition = total_rows / total_parallelism
#    - Example: 500M rows, 200 cores → ideal = 2.5M rows/task.
#      "US" has 400M rows → skew ratio = 400M / 2.5M = 160.
#      So N ≈ 160 would split "US" into ~2.5M-row chunks, matching
#      the ideal partition size. In practice, start with N = 100–200
#      and benchmark.
#
# 2) PARALLELISM / EXECUTOR CORES
#    - N should be at least equal to the number of cores working on
#      the skewed key, so each core gets a roughly equal share.
#    - Rule of thumb: N ≈ (skewed_key_rows / target_partition_size)
#      where target_partition_size = 128MB–256MB of data (Spark's
#      default shuffle partition target).
#    - If you have 200 cores and only 1 key is skewed, N = 200 means
#      every core can process one salt bucket for that key.
#
# 3) REPLICATION COST of the smaller table
#    - The smaller table is duplicated N times (cross join with salt).
#    - If the smaller table is 2 GB and N = 200, the replicated table
#      becomes 400 GB — that's a massive shuffle and memory cost!
#    - Trade-off: larger N = better skew distribution but heavier
#      replication overhead.
#    - If the smaller table is truly small (< 100 MB), N can be large
#      with minimal cost. If it's medium (1–10 GB), keep N conservative
#      (e.g., 4–20) or combine salting with broadcast.
#
# 4) N TOO SMALL vs N TOO LARGE
#    - Too small (e.g., N=2 for 400M skewed rows on 200 cores):
#      Each salt bucket still has 200M rows → still skewed, only 2
#      tasks handle "US" instead of 1. Minimal improvement.
#    - Too large (e.g., N=10000):
#      Replication of the smaller table explodes (10000× copies).
#      Many salt buckets will be empty or have 1 row for non-skewed
#      keys → excessive task overhead and wasted shuffle.
#
# 5) PRACTICAL FORMULA
#    N = min(
#        skewed_key_count / target_rows_per_partition,
#        max_affordable_replication_factor
#    )
#    where:
#      target_rows_per_partition ≈ total_rows / spark.sql.shuffle.partitions
#      max_affordable_replication_factor = executor_memory_budget / small_table_size
#
# 6) REAL-WORLD SCENARIO ANSWER
#    Given: 500M rows, "US" = 400M rows, 200 cores, smaller table = 2 GB.
#    - Ideal partition: 500M / 200 = 2.5M rows/task
#    - Raw skew ratio: 400M / 2.5M = 160 → N ≈ 160 would be perfect
#    - But replication cost: 2 GB × 160 = 320 GB — too expensive!
#    - Compromise: N = 20–40.
#      With N = 20: US splits into 20M rows/bucket (8× the ideal, but
#      manageable). Replication = 2 GB × 20 = 40 GB (acceptable).
#      With N = 40: US splits into 10M rows/bucket. Replication = 80 GB.
#    - Best approach: start with N = 20, measure stage times in the
#      Spark UI, and increase if "US" tasks are still the bottleneck.
#    - Alternative: if the 2 GB table fits after broadcast threshold
#      increase, use broadcast join instead of salting entirely.
#
# SUMMARY TABLE:
# +---------------------+------------------------------+
# | Small table size    | Recommended N range          |
# +---------------------+------------------------------+
# | < 100 MB            | 50–200 (cheap to replicate)  |
# | 100 MB – 1 GB       | 10–50                        |
# | 1 GB – 10 GB        | 4–20                         |
# | > 10 GB             | 2–8 (or re-think approach)   |
# +---------------------+------------------------------+

spark.stop()
