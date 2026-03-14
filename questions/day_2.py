"""
PySpark Daily Practice — Day 2
Date: 14 March 2026
Topics: Pivot/Unpivot, Explode & Collect_list, Running Aggregations (Window), Handling Nulls
Difficulty: Senior Engineer / Interview Level
"""

from pyspark.sql import SparkSession
from pyspark.sql.window import Window
import pyspark.sql.functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, ArrayType
)

spark = SparkSession.builder \
    .appName("PySpark Practice Day 2") \
    .master("local[*]") \
    .getOrCreate()


# ============================================================
# Question 1: Pivot and Unpivot Sales Data
# Category: Reshaping Data — pivot, stack (unpivot)
# Difficulty: Hard
# ============================================================
"""
You have monthly sales data for each salesperson.

Tasks:
  A) PIVOT: Transform the data so that each month becomes a column,
     showing per-salesperson total sales.
     If there are no sales for a month, show 0 (not null).

  B) UNPIVOT: Take the pivoted result from (A) and transform it back
     into the original long format (salesperson, month, total_sales).
     Only include rows where total_sales > 0.

  C) Explain (in a comment) what happens under the hood when Spark
     executes a pivot — why can it be expensive, and how does
     specifying the pivot values help performance?

Expected Output for Task A:
+-----------+-----+-----+-----+
|salesperson|  Jan|  Feb|  Mar|
+-----------+-----+-----+-----+
|      Alice| 1200| 1800|  900|
|        Bob|  950|    0| 1400|
|    Charlie| 1100| 1300| 1300|
+-----------+-----+-----+-----+

Expected Output for Task B:
+-----------+-----+-----------+
|salesperson|month|total_sales|
+-----------+-----+-----------+
|      Alice|  Jan|       1200|
|      Alice|  Feb|       1800|
|      Alice|  Mar|        900|
|        Bob|  Jan|        950|
|        Bob|  Mar|       1400|
|    Charlie|  Jan|       1100|
|    Charlie|  Feb|       1300|
|    Charlie|  Mar|       1300|
+-----------+-----+-----------+
"""

# --- Sample Data ---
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
df_monthly.show()

# --- Your Solution Below ---
# Task A: Pivot

df_pivoted = df_monthly.groupBy(
    'salesperson').pivot('month').agg(
        F.sum('amount')).fillna(0)
df_pivoted.show()


# Task B: Unpivot (using stack)

df_unpivoted = df_pivoted.selectExpr(
    "salesperson",
    "stack(3, 'Jan', Jan, 'Feb', Feb, 'Mar', Mar) AS (month, amount)"
).filter(F.col('amount') > 0)
df_unpivoted.show()


# Task C: Explain pivot performance (write your comment here)
# When we call pivot("month") spark select the distinct month values
# When we call pivot("month", ["Jan", "Feb"]) spark doesn't need a select and distinct step
# This saves time and also avoid computation for not used months.



# ============================================================
# Question 2: Explode, Collect_list, and Array Operations
# Category: Complex Types — arrays, explode, collect_list
# Difficulty: Hard
# ============================================================
"""
You have a DataFrame where each employee has multiple skills stored
as a comma-separated string.

Tasks:
  A) Split the skills string into an ARRAY column, then EXPLODE it
     so there is one row per employee-skill pair.
  B) Find all employees who share at least one skill with "Alice".
     (Hint: use array_intersect or a join after exploding)
  C) Reconstruct the data: GROUP BY department and COLLECT all
     unique skills into a single array per department.
  D) Find the department with the MOST unique skills.

Expected Output for Task A (partial):
+------+-------+----------+-----------+
|emp_id|   name|department|      skill|
+------+-------+----------+-----------+
|   E01| Alice |     Data |    PySpark|
|   E01| Alice |     Data |    Python |
|   E01| Alice |     Data |       SQL |
|   E02|   Bob |     Data |    Python |
|   ...| ...   |    ...   |       ... |
+------+-------+----------+-----------+

Expected Output for Task B:
+------+-------+
|emp_id|   name|
+------+-------+
|   E02|   Bob |  (shares Python)
|   E04| Diana |  (shares PySpark, SQL)
|   E05|   Eve |  (shares Python)
+------+-------+

Expected Output for Task C:
+----------+--------------------------------------------+
|department|               all_skills                   |
+----------+--------------------------------------------+
|      Data|[PySpark, Python, SQL, Scala, Hadoop]       |
|       Web|[JavaScript, React, Python, TypeScript, CSS]|
|        ML|[Python, PySpark, SQL, TensorFlow, R]       |
+----------+--------------------------------------------+

Expected Output for Task D:
+----------+-----------+
|department|skill_count|
+----------+-----------+
|       Web|          5|
+----------+-----------+
(or tied departments if applicable)
"""

# --- Sample Data ---
data_q2 = [
    ("E01", "Alice", "Data", "PySpark,Python,SQL"),
    ("E02", "Bob", "Data", "Python,Scala,Hadoop"),
    ("E03", "Charlie", "Web", "JavaScript,React,Python"),
    ("E04", "Diana", "ML", "Python,PySpark,SQL"),
    ("E05", "Eve", "Web", "TypeScript,JavaScript,Python,CSS"),
    ("E06", "Frank", "ML", "TensorFlow,Python,R"),
]

df_skills = spark.createDataFrame(data_q2, ["emp_id", "name", "department", "skills"])
df_skills.show(truncate=False)

# --- Your Solution Below ---
# Task A: Split and Explode

df_exploded = (
    df_skills
    .withColumn("skill", F.explode(F.split(F.col('skills'), ',')))
).drop('skills')
df_exploded.show()

# Task B: Employees sharing skills with Alice

df_alice_skills = df_exploded.filter(F.col('name') == 'Alice').select('skill')
alice_skills_list = [row[0] for row in df_alice_skills.collect()]

df_shared = (
    df_exploded
    .filter(F.col('name') != 'Alice')
    .filter(F.col('skill').isin(alice_skills_list))
    .select('emp_id', 'name').distinct()
)

# Task C: Collect unique skills per department

df_skills_department = (
    df_exploded
    .groupBy('department')
    .agg(F.collect_set('skill').alias('all_skills'))
)
df_skills_department.show()



# Task D: Department with most unique skills

df_skill_count = df_skills_department.withColumn(
    "skill_count", F.size('all_skills')
)
max_skill_count = df_skill_count.agg(F.max('skill_count')).collect()[0][0]

df_top_dept = df_skill_count.filter(F.col('skill_count') == max_skill_count)
df_top_dept.show()


# ============================================================
# Question 3: Running / Cumulative Aggregations
# Category: Window Functions — running totals, moving averages
# Difficulty: Hard
# ============================================================
"""
You have daily transaction data for multiple accounts.

Tasks:
  A) For each account, compute a RUNNING TOTAL (cumulative sum) of the
     amount, ordered by transaction_date.
  B) For each account, compute a 3-DAY MOVING AVERAGE of the amount.
     The window should include the current row and the 2 preceding rows.
  C) For each account, find the MAXIMUM transaction amount UP TO the
     current row (running max).
  D) For each account, compute the day-over-day CHANGE in amount
     (current row amount - previous row amount). The first row per
     account should show null.

Expected Output (all tasks combined):
+-------+----------------+------+-----------+---------+-----------+----------+
|account|transaction_date|amount|running_tot|moving_avg|running_max|day_change|
+-------+----------------+------+-----------+---------+-----------+----------+
|   A001|      2026-03-01|   100|        100|    100.0|        100|      null|
|   A001|      2026-03-02|   250|        350|    175.0|        250|       150|
|   A001|      2026-03-03|   180|        530|    176.67|       250|       -70|
|   A001|      2026-03-04|   300|        830|    243.33|       300|       120|
|   A001|      2026-03-05|    50|        880|    176.67|       300|      -250|
|   A002|      2026-03-01|   500|        500|    500.0|        500|      null|
|   A002|      2026-03-02|   200|        700|    350.0|        500|      -300|
|   A002|      2026-03-03|   350|       1050|    350.0|        500|       150|
|   A002|      2026-03-04|   100|       1150|    216.67|       500|      -250|
+-------+----------------+------+-----------+---------+-----------+----------+
"""

# --- Sample Data ---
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
df_txn.show()

# --- Your Solution Below ---
# Task A: Running Total (cumulative sum)

base_window_spec = Window.partitionBy('account').orderBy('transaction_date')

running_total_window = base_window_spec.rowsBetween(Window.unboundedPreceding, Window.currentRow)
df_running_total = (
    df_txn
    .withColumn('running_tot', F.sum('amount').over(running_total_window))
)
df_running_total.show()

# Task B: 3-Day Moving Average

moving_avg_window = base_window_spec.rowsBetween(-2, Window.currentRow)

df_moving_avg =  (
    df_running_total
    .withColumn('moving_avg', F.avg('amount').over(moving_avg_window))
)
df_moving_avg.show()

# Task C: Running Max

df_running_max = (
    df_moving_avg
    .withColumn('running_max', F.max('amount').over(moving_avg_window))
)
df_running_max.show()


# Task D: Day-over-Day Change

df_change = (
    df_running_max
    .withColumn('day_change', F.col('amount') - F.lag('amount', 1).over(base_window_spec))
)
df_change.show()




# ============================================================
# Question 4: Handling Nulls and Null-Safe Joins
# Category: Data Quality — null handling, coalesce, null-safe equals
# Difficulty: Medium-Hard
# ============================================================
"""
You have two DataFrames with user profile data from two systems.
Some fields have null/missing values.

Tasks:
  A) In df_system_a, fill null emails with "unknown@company.com" and
     null ages with the AVERAGE age (rounded to nearest integer).
  B) Perform a NULL-SAFE JOIN between both systems on the 'dept' column.
     Regular join (==) treats NULL == NULL as False.
     Use the eqNullSafe / <=> operator so that rows where BOTH depts
     are null still match.
  C) COALESCE columns: merge the two systems, preferring system_a values
     but falling back to system_b when system_a has nulls.
     Output: user_id, name (from A, B fallback), email (from A, B fallback),
     age (from A, B fallback), dept (null-safe matched).

Expected Output for Task A:
+-------+------+--------------------+----+----------+
|user_id|  name|               email| age|      dept|
+-------+------+--------------------+----+----------+
|      1| Alice|   alice@company.com|  30|     Sales|
|      2|   Bob|unknown@company.com |  25|        IT|
|      3|  null|unknown@company.com |  28|      null|
|      4| Diana|  diana@company.com |  28|        IT|
+-------+------+--------------------+----+----------+
(age 28 is the average of 30 and 25, rounded)

Expected Output for Task B (null-safe join):
Both systems' rows with dept=null should match each other.

Expected Output for Task C (after coalesce):
+-------+-------+---------------------+----+------+
|user_id|   name|                email| age|  dept|
+-------+-------+---------------------+----+------+
|      1|  Alice|   alice@company.com |  30| Sales|
|      2|    Bob|     bob@other.com   |  25|    IT|
|      3|Charlie|charlie@other.com    |  35|  null|
|      4|  Diana|  diana@company.com  |  28|    IT|
+-------+-------+---------------------+----+------+
"""

# --- Sample Data ---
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
df_sys_a.show()
df_sys_b.show()

# --- Your Solution Below ---
# Task A: Fill nulls (email with default, age with avg)

avg_age = df_sys_a.select('age').agg(F.round(F.avg('age'))).collect()[0][0]

df_null_fixed = (
    df_sys_a
    .fillna("unknown@company.com", subset=['email'])
    .fillna(avg_age, subset=['age'])
)

# Task B: Null-safe join on dept

df_nullsafe = df_sys_a.alias('a').join(
    df_sys_b.alias('b'),
    on = [F.col('a.dept').eqNullSafe(F.col('b.dept'))],
    how = 'inner'
    )


# Task C: Coalesce columns from both systems

df_merged = df_sys_a.alias("a").join(
    df_sys_b.alias("b"),
    F.col("a.user_id") == F.col("b.user_id"),
    "full_outer"
)

df_coalesced = df_merged.select(
    F.coalesce('a.user_id', 'b.user_id').alias('user_id'),
    F.coalesce(F.col("a.name"), F.col("b.name")).alias("name"),
    F.coalesce(F.col("a.email"), F.col("b.email")).alias("email"),
    F.coalesce(F.col("a.age"), F.col("b.age")).alias("age"),
    F.coalesce(F.col("a.dept"), F.col("b.dept")).alias("dept"),
)
df_coalesced.show()

spark.stop()
