"""
PySpark Daily Practice — Day 4
Date: 15 March 2026
Topics: Sessionization (lag/lead + cumsum), SCD Type 2, MapType/StructType Operations,
        Broadcast Joins & Data Skew Handling
Difficulty: Senior Engineer / Interview Level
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
    .appName("PySpark Practice Day 4") \
    .master("local[*]") \
    .getOrCreate()


# ============================================================
# Question 1: Web Clickstream Sessionization
# Category: Window Functions — lag, conditional cumsum, timestampdiff
# Difficulty: Hard
# ============================================================
"""
You have a clickstream log of user page visits on a website.
A "session" is defined as a series of consecutive page visits by
the same user where the gap between any two consecutive clicks
is <= 30 minutes. If the gap exceeds 30 minutes, a NEW session starts.

Tasks:
  A) For each user, add a column `prev_timestamp` showing the previous
     click's timestamp (using lag). The first click per user should be null.

  B) Add a column `gap_minutes` — the number of minutes between the
     current and previous click. First click per user = null.

  C) Add a column `new_session_flag` — 1 if this click starts a new
     session (gap > 30 min or first click), 0 otherwise.

  D) Assign a `session_id` per user using a cumulative sum of the
     new_session_flag. Format: "<user_id>_S<session_number>"
     (e.g., "U01_S1", "U01_S2").

  E) Per session, compute:
     - session_start (first timestamp)
     - session_end (last timestamp)
     - page_count (number of pages visited)
     - session_duration_minutes (end - start in minutes)

Think about WHY cumulative sum of a binary flag works for session
numbering — this is a classic pattern frequently asked in interviews.

Expected Output for Task D (partial):
+-------+-------------------+---------+----------+
|user_id|          timestamp|     page|session_id|
+-------+-------------------+---------+----------+
|    U01|2026-03-01 09:00:00|     Home|   U01_S1 |
|    U01|2026-03-01 09:10:00|  Products|  U01_S1 |
|    U01|2026-03-01 09:25:00|     Cart|   U01_S1 |
|    U01|2026-03-01 11:00:00|     Home|   U01_S2 |
|    U01|2026-03-01 11:05:00| Products|   U01_S2 |
|    U02|2026-03-01 10:00:00|     Home|   U02_S1 |
|    ....|...................|.........|..........|
+-------+-------------------+---------+----------+

Expected Output for Task E:
+----------+-------------------+-------------------+----------+------------------------+
|session_id|      session_start|        session_end|page_count|session_duration_minutes|
+----------+-------------------+-------------------+----------+------------------------+
|   U01_S1 |2026-03-01 09:00:00|2026-03-01 09:25:00|         3|                      25|
|   U01_S2 |2026-03-01 11:00:00|2026-03-01 11:05:00|         2|                       5|
|   U02_S1 |2026-03-01 10:00:00|2026-03-01 10:20:00|         3|                      20|
|   U02_S2 |2026-03-01 14:00:00|2026-03-01 14:30:00|         3|                      30|
|   U03_S1 |2026-03-01 08:00:00|2026-03-01 08:45:00|         4|                      45|
+----------+-------------------+-------------------+----------+------------------------+
"""

# --- Sample Data ---
data_q1 = [
    ("U01", datetime(2026, 3, 1, 9, 0, 0), "Home"),
    ("U01", datetime(2026, 3, 1, 9, 10, 0), "Products"),
    ("U01", datetime(2026, 3, 1, 9, 25, 0), "Cart"),
    ("U01", datetime(2026, 3, 1, 11, 0, 0), "Home"),          # >30 min gap → new session
    ("U01", datetime(2026, 3, 1, 11, 5, 0), "Products"),
    ("U02", datetime(2026, 3, 1, 10, 0, 0), "Home"),
    ("U02", datetime(2026, 3, 1, 10, 8, 0), "Search"),
    ("U02", datetime(2026, 3, 1, 10, 20, 0), "Products"),
    ("U02", datetime(2026, 3, 1, 14, 0, 0), "Home"),          # >30 min gap → new session
    ("U02", datetime(2026, 3, 1, 14, 15, 0), "Cart"),
    ("U02", datetime(2026, 3, 1, 14, 30, 0), "Checkout"),
    ("U03", datetime(2026, 3, 1, 8, 0, 0), "Home"),
    ("U03", datetime(2026, 3, 1, 8, 12, 0), "Blog"),
    ("U03", datetime(2026, 3, 1, 8, 30, 0), "Blog"),          # exactly 18 min, same session
    ("U03", datetime(2026, 3, 1, 8, 45, 0), "Contact"),
]

df_clicks = spark.createDataFrame(data_q1, ["user_id", "timestamp", "page"])
df_clicks.show(truncate=False)

# --- Your Solution Below ---
# Task A: Add prev_timestamp using lag

windowSpec = Window.partitionBy('user_id').orderBy('timestamp')
df_clicks = (
    df_clicks
    .withColumn('prev_timestamp', F.lag('timestamp', 1).over(windowSpec))
)


# Task B: Compute gap_minutes

df_gap_min = (
    df_clicks
    .withColumn(
        'gap_minutes',
        (F.unix_timestamp(F.col('timestamp')) - F.unix_timestamp(F.col('prev_timestamp'))) / 60)
)
df_gap_min.show()

# Task C: new_session_flag

df_session = (
    df_gap_min
    .withColumn(
        "new_session_flag",
        F.when(F.col('prev_timestamp').isNull(), 1)
        .when(F.col('gap_minutes') > 30, 1)
        .otherwise(0)
    )
)

df_session.show()

# Task D: session_id using cumulative sum

df_session_commulative = (
    df_session
    .withColumn("commulative_session_sum", F.sum('new_session_flag').over(windowSpec))
)

df_session_id = (
    df_session_commulative
    .withColumn('session_id', F.concat(F.col('user_id'), F.lit('_S'), F.col('commulative_session_sum')))
)
df_session_id.show()

# Task E: Session-level aggregations

# Per session, compute:
#      - session_start (first timestamp)
#      - session_end (last timestamp)
#      - page_count (number of pages visited)
#      - session_duration_minutes (end - start in minutes)

df_session_agg = (
    df_session_id.groupBy('session_id').agg(
        F.min('timestamp').alias('session_start'),
        F.max('timestamp').alias('session_end'),
        F.count('page').alias('page_count'),
        ((F.unix_timestamp(F.max('timestamp')) - F.unix_timestamp(F.min('timestamp'))) / 60).alias('session_duration_minutes')
    )
)

df_session_agg.show()


# ============================================================
# Question 2: Slowly Changing Dimension Type 2 (SCD-2)
# Category: Data Engineering — SCD-2 merge logic
# Difficulty: Very Hard
# ============================================================
"""
You are maintaining a customer dimension table with full history
(SCD Type 2). Each record has effective_start, effective_end, and
an is_current flag.

Now a batch of updates arrives. You need to apply SCD-2 logic:
  - If a customer attribute (city or tier) has CHANGED, close the
    old record (set effective_end = update_date - 1 day, is_current = False)
    and insert a NEW record with the updated values.
  - If nothing changed for a customer, leave their record untouched.
  - If a NEW customer appears in the updates, insert them directly.

Tasks:
  A) Identify which customers have CHANGED attributes by joining
     existing (current) records with the updates batch.

  B) For changed records:
     - Close the old record (update effective_end and is_current)
     - Create a new record with the updated attributes

  C) Combine unchanged records + closed old records + new records
     into the final dimension table.

  D) Explain (in a comment) what happens if the same customer has
     MULTIPLE updates in a single batch. How would you handle it?

Expected Output (final dimension table):
+----+--------+----------+------+---------------+-------------+----------+
|c_id|    name|      city|  tier|effective_start|effective_end|is_current|
+----+--------+----------+------+---------------+-------------+----------+
|  C1|   Alice|  New York|  Gold|     2025-01-01|   2026-03-14|     false|  ← closed
|  C1|   Alice|   Chicago|Platinum|   2026-03-15|   9999-12-31|      true|  ← new
|  C2|     Bob|   Seattle|Silver|     2025-06-15|   9999-12-31|      true|  ← unchanged
|  C3| Charlie|    Boston|  Gold|     2025-03-10|   9999-12-31|      true|  ← unchanged
|  C4|   Diana|    Denver|Bronze|     2025-09-01|   2026-03-14|     false|  ← closed
|  C4|   Diana|   Austin |Silver|    2026-03-15|   9999-12-31|      true|  ← new
|  C5|     Eve| San Diego|Silver|    2026-03-15|   9999-12-31|      true|  ← brand new customer
+----+--------+----------+------+---------------+-------------+----------+
"""

# --- Sample Data ---

# Existing dimension (current state)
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

# Updates batch (arriving on 2026-03-15)
updates_data = [
    ("C1", "Alice", "Chicago", "Platinum"),    # city + tier changed
    ("C2", "Bob", "Seattle", "Silver"),         # no change
    ("C4", "Diana", "Austin", "Silver"),        # city + tier changed
    ("C5", "Eve", "San Diego", "Silver"),       # brand new customer
]

df_updates = spark.createDataFrame(updates_data, ["c_id", "name", "city", "tier"])

update_date = "2026-03-15"

df_existing.show()
df_updates.show()

# --- Your Solution Below ---
# Task A: Identify changed customers

joined_df = df_existing.alias('e').filter(F.col('is_current')).join(
    df_updates.alias('u'),
    on = [F.col('e.c_id') == F.col('u.c_id')],
    how="full_outer"
)

df_changed_flag = joined_df.withColumn(
    'has_changed',
    F.when(F.col('e.c_id').isNull(), F.lit("new"))
    .when(F.col('u.c_id').isNull(), F.lit("unchanged"))
    .when(
        ((F.col('e.city') != F.col('u.city')) | (F.col('e.tier') != F.col('u.tier'))),
        F.lit('changed')
    ).otherwise(F.lit('unchanged'))
)

# Task B: Close old records + create new records

df_unchanged = df_changed_flag.filter(F.col('has_changed') == 'unchanged').select(
    F.col('e.c_id'),
    F.col('e.name'),
    F.col('e.city'),
    F.col('e.tier'),
    F.col('e.effective_start'),
    F.col('e.effective_end'),
    F.col('is_current')
)

df_historical = df_existing.filter(
    F.col('is_current') == False
)

df_new = df_changed_flag.filter(F.col('has_changed') == 'new').select(
    F.col('u.c_id'),
    F.col('u.name'),
    F.col('u.city'),
    F.col('u.tier'),
    F.to_date(F.lit(update_date)).alias('effective_start'),
    F.to_date(F.lit('9999-12-31')).alias('effective_end'),
    F.lit(True).alias('is_current')
)

df_changed_closed = df_changed_flag.filter(F.col('has_changed') == 'changed').select(
    F.col('e.c_id'),
    F.col('e.name'),
    F.col('e.city'),
    F.col('e.tier'),
    F.col('e.effective_start'),
    F.date_sub(F.to_date(F.lit(update_date)), 1).alias('effective_end'),
    F.lit(False).alias('is_current')
)

df_changed_active = df_changed_flag.filter(F.col('has_changed') == 'changed').select(
    F.col('u.c_id'),
    F.col('u.name'),
    F.col('u.city'),
    F.col('u.tier'),
    F.to_date(F.lit(update_date)).alias('effective_start'),
    F.to_date(F.lit('9999-12-31')).alias('effective_end'),
    F.lit(True).alias('is_current')
)

# Task C: Combine into final dimension table

df_merged = (
    df_unchanged
    .unionByName(df_historical)
    .unionByName(df_new)
    .unionByName(df_changed_closed)
    .unionByName(df_changed_active)
).orderBy('c_id', 'effective_start')

df_merged.show()


# Task D: Multiple updates per customer in one batch (comment)
# When multiple changes per customer in the same batch then we should use the latest record by sorting it by some
# timestamp column and apply only the latest one. This might not capture some intermedite changes or some data loss
# We can even write some rank funtions and keep only the latest record as active rest set as inactive by this
# will be expensive

# ============================================================
# Question 3: MapType & StructType Operations
# Category: Complex Types — create_map, map_keys, map_values,
#            struct, from_json, to_json, transform (higher-order)
# Difficulty: Hard
# ============================================================
"""
You have product data with attributes stored as a JSON string
and tags stored as a key-value pair string.

Tasks:
  A) Parse the `attributes_json` column from a JSON string into a
     StructType with fields: color (string), weight_kg (double),
     material (string). Then extract individual columns.

  B) Parse the `tags_str` column ("k1=v1,k2=v2,...") into a MapType
     column. Then:
     - Extract the value for key "brand"
     - Check if "organic" key exists
     - Get all map keys as an array

  C) Create a MapType column from two existing array columns
     (feature_names and feature_scores) using map_from_arrays.
     Then filter the map to keep only entries where score >= 4.

  D) Convert a StructType column back to a JSON string using to_json.
     Then use from_json to parse it back — demonstrating the roundtrip.

Expected Output for Task A:
+-----+---------+---------+---------+
|  pid|    color|weight_kg| material|
+-----+---------+---------+---------+
| P001|     Red |     1.5 |   Metal |
| P002|    Blue |     0.8 | Plastic |
| P003|   Green |     2.1 |    Wood |
| P004|   Black |     0.3 |  Carbon |
+-----+---------+---------+---------+

Expected Output for Task B (partial):
+-----+-----------+---------------------------+----------+
|  pid|brand_value|            tags_map        |has_organic|
+-----+-----------+---------------------------+----------+
| P001|     Acme  |{brand:Acme, origin:US,...}|     false |
| P002|   BetaCo  |{brand:BetaCo, organic:yes}|      true |
+-----+-----------+---------------------------+----------+

Expected Output for Task C:
+-----+-----------------------------+--------------------+
|  pid|         feature_map         |  filtered_features |
+-----+-----------------------------+--------------------+
| P001|{durability:5, design:3,...} |   {durability: 5}  |
| P002|{durability:4, design:5,...} |{durability:4,design:5}|
+-----+-----------------------------+--------------------+
"""

# --- Sample Data ---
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

# For Task C: feature arrays
data_q3_features = [
    ("P001", ["durability", "design", "value"], [5, 3, 4]),
    ("P002", ["durability", "design", "value"], [4, 5, 3]),
    ("P003", ["durability", "design", "value"], [3, 4, 5]),
    ("P004", ["durability", "design", "value"], [5, 5, 5]),
]

df_features = spark.createDataFrame(
    data_q3_features, ["pid", "feature_names", "feature_scores"]
)

df_products.show(truncate=False)
df_features.show(truncate=False)

# --- Your Solution Below ---
# Task A: Parse JSON string into struct, extract columns

json_schema = StructType([
    StructField('color', StringType()),
    StructField('weight', DoubleType()),
    StructField('material', StringType())
])

df_products = df_products.withColumn(
    "attributes_json", F.from_json(F.col('attributes_json'), json_schema)
).withColumn(
    'color', F.col('attributes_jsoncolor')
).withColumn(
    'weight', F.col('attributes_json.weight')
).withColumn(
    'material', F.col('attributes_json.material')
)
df_products.show()

# Task B: Parse key=value string into MapType, extract values

df_products = df_products.withColumn(
    'tags_map', F.map_from_entries(
        F.transform(
            F.split(F.col('tags_str'), ','),
            lambda x: F.split(x, "=")
        )
    )
).drop('tags_str')
df_products = df_products.withColumn(
    'has_organic', F.array_contains(F.map_keys(F.col('tags_map')), 'organic')
).withColumn(
    'brand_value', F.col('tags_map')['brand']
).select(
    'pid',
    'brand_value',
    'tags_map',
    'has_organic'
)
df_products.show()

# Task C: map_from_arrays + filter map entries

df_features = df_features.withColumn(
    'feature_map', F.map_from_arrays(F.col('feature_names'), F.col('feature_scores'))
).withColumn(
    'filtered_features', F.map_filter('feature_map', lambda k, v: v>=4)
)
df_features.show()


# Task D: Struct ↔ JSON roundtrip

df_to_json = df_products.withColumn(
    'attributes_json', F.to_json('attributes_json')
)

df_from_json = df_to_json.withColumn(
    'attributes_json', F.from_json('attributes_json', json_schema)
)


# ============================================================
# Question 4: Broadcast Join & Data Skew Handling
# Category: Performance — broadcast, salting, repartitioning
# Difficulty: Very Hard
# ============================================================
"""
You have a large transactions table (~millions of rows) and a small
lookup table (country codes → country names). Additionally, the
transactions table has severe DATA SKEW — 80% of transactions belong
to country_code "US".

Tasks:
  A) BROADCAST JOIN: Join the transactions with the country lookup
     table using a broadcast hint. Explain (in a comment):
     - When should you use broadcast join vs. regular shuffle join?
     - What is the default broadcast threshold in Spark?
     - What happens if you broadcast a table that's too large?

  B) DATA SKEW — SALTING TECHNIQUE:
     The join between transactions and a large aggregation table on
     country_code is slow because "US" rows create a single huge
     partition.
     - Add a random "salt" (0 to N-1) to the skewed key in the
       large table.
     - Replicate the small/medium table N times with matching salt.
     - Perform the join on (country_code, salt).
     - Remove the salt column after the join.

  C) Verify that salting distributes the data more evenly:
     - BEFORE salting: show partition sizes (groupBy country_code, count)
     - AFTER salting: show partition sizes (groupBy country_code + salt, count)

  D) REPARTITION vs COALESCE: After the join, repartition the result
     by "country_code" into 10 partitions.
     Explain in a comment:
     - Difference between repartition() and coalesce()
     - When to use each
     - Why coalesce cannot increase partitions

  E) CHOOSING THE RIGHT NUMBER OF SALT BUCKETS:
     Explain in a comment how to decide the value of N (salt buckets).
     Consider these factors:
     - How does the skew ratio influence N?
     - What is the relationship between N and the number of executor
       cores / parallelism?
     - What is the cost of replicating the smaller table N times?
     - What happens if N is too small? Too large?
     - Given a real-world scenario: a 500M-row table where key "US"
       has 400M rows, the cluster has 200 cores, and the smaller table
       is 2 GB — what N would you choose and why?

Expected Output for Task A:
+------+------------+-------+------------+
|txn_id|country_code| amount|country_name|
+------+------------+-------+------------+
| T0001|          US| 120.50|United States|
| T0002|          GB|  85.00|United Kingdom|
| T0003|          US| 200.00|United States|
| ...  |     ...    |   ... |    ...     |
+------+------------+-------+------------+

Expected Output for Task C (before salting):
+------------+-----+
|country_code|count|
+------------+-----+
|          US|    8|   ← heavy skew
|          GB|    1|
|          JP|    1|
|          DE|    1|
|          IN|    1|
+------------+-----+

Expected Output for Task C (after salting, N=4):
+------------+----+-----+
|country_code|salt|count|
+------------+----+-----+
|          US|   0|    2|   ← distributed!
|          US|   1|    2|
|          US|   2|    2|
|          US|   3|    2|
|          GB|   0|    1|
|          JP|   0|    1|
|          DE|   0|    1|
|          IN|   0|    1|
+------------+----+-----+
"""

# --- Sample Data ---
# Large transactions table (simulated skew — 80% US)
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

# Small country lookup table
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

# Medium-sized aggregation table to join (simulated)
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

df_txn.show()
df_countries.show()
df_country_agg.show()

# --- Your Solution Below ---
# Task A: Broadcast join + explanation

df_joined = df_txn.join(F.broadcast(df_countries), on = ['country_code'], how = 'inner')

# Broadcast is useful when one of dataframe is smaller and be be fitted in executor memory.
# This avoid shuffling of the larger data which is expensive
# Default broadcast limit is 10 MB which can be created based on the executor memory
# Be careful as it can result in OOM errors

# Task B: Salting technique for skewed join

SALTS = 10

df_txn_salted = df_txn.withColumn(
    'salt', (F.rand() * F.lit(SALTS)).cast('int')
)

df_country_agg_replicated = df_country_agg.withColumn(
    'salt', F.explode(F.lit([i for i in range(SALTS)]))
)

joined_df = df_txn_salted.join(
    df_country_agg_replicated,
    on = ['country_code', 'salt'],
    how = 'inner'
).drop('salt')


# Task C: Verify distribution before and after salting

df_txn.groupBy('country_code').count().orderBy(F.col('count').desc()).show()
df_txn_salted.groupBy('country_code', 'salt').count().orderBy(F.col('count').desc()).show()

# Task D: Repartition vs Coalesce (with explanation comment)


# Task E: Choosing the right number of salt buckets (explain in comments)


spark.stop()
