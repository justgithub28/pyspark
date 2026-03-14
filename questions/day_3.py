"""
PySpark Daily Practice — Day 3
Date: 14 March 2026
Topics: String & Date Functions, Self Joins + Conditional Logic (when/otherwise)
Difficulty: Senior Engineer / Interview Level
"""

from pyspark.sql import SparkSession
from pyspark.sql.window import Window
import pyspark.sql.functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, DateType
)

spark = SparkSession.builder \
    .appName("PySpark Practice Day 3") \
    .master("local[*]") \
    .getOrCreate()


# ============================================================
# Question 1: Parse & Transform Messy Log Data
# Category: String Functions (regexp_extract, regexp_replace, split)
#            + Date Functions (to_date, datediff, date_format, months_between)
# Difficulty: Hard
# ============================================================
"""
You have raw server log entries where each line is a single string
containing a timestamp, log level, user, and a message — but the
format is inconsistent.

Tasks:
  A) PARSE the raw log string into separate columns:
     - timestamp (as TimestampType) — formats vary: "2026-03-01 08:15:22"
       OR "01/Mar/2026:08:15:22" OR "Mar 01, 2026 08:15:22"
     - level (INFO, WARN, ERROR)
     - user (extracted from "user=<username>")
     - message (everything after the level+user portion)

     Hint: Use regexp_extract with capture groups. For multiple date
     formats, use coalesce(to_timestamp(col, fmt1), to_timestamp(col, fmt2), ...).

  B) FLAG severity: Add a column `severity_score`:
     - ERROR → 3, WARN → 2, INFO → 1
     Use F.when(...).otherwise(...), NOT a UDF.

  C) For each user, compute:
     - Total number of logs
     - Number of ERROR logs
     - Days between their FIRST and LAST log entry (using datediff)
     - Their most common log level (mode)

  D) Reformat all timestamps to a standard format: "dd-MMM-yyyy HH:mm:ss"
     (e.g., "01-Mar-2026 08:15:22") using date_format().

Expected Output for Task A (first few rows):
+-------------------+-----+-------+--------------------------------+
|          timestamp|level|   user|                         message|
+-------------------+-----+-------+--------------------------------+
|2026-03-01 08:15:22| INFO| alice |Login successful                |
|2026-03-01 09:30:45| WARN|   bob |Disk usage at 85%               |
|2026-03-02 11:00:00|ERROR| alice |NullPointerException in module X|
|...                | ... |  ...  |...                             |
+-------------------+-----+-------+--------------------------------+

Expected Output for Task B:
+-------------------+-----+-------+--------------------------------+--------------+
|          timestamp|level|   user|                         message|severity_score|
+-------------------+-----+-------+--------------------------------+--------------+
|2026-03-01 08:15:22| INFO| alice |Login successful                |             1|
|2026-03-01 09:30:45| WARN|   bob |Disk usage at 85%               |             2|
|2026-03-02 11:00:00|ERROR| alice |NullPointerException in module X|             3|
+-------------------+-----+-------+--------------------------------+--------------+

Expected Output for Task C:
+-------+-----------+-----------+---------+-----------+
|   user|total_logs |error_count|day_range|common_level|
+-------+-----------+-----------+---------+-----------+
|  alice|          5|          2|        9|       INFO |
|    bob|          4|          1|        8|       WARN |
|charlie|          3|          0|        5|       INFO |
+-------+-----------+-----------+---------+-----------+

Expected Output for Task D:
+---------------------+-----+
|   formatted_ts       |level|
+---------------------+-----+
|01-Mar-2026 08:15:22 | INFO|
|01-Mar-2026 09:30:45 | WARN|
|...                   | ... |
+---------------------+-----+
"""

# --- Sample Data ---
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
df_logs.show(truncate=False)

# --- Your Solution Below ---
# Task A: Parse raw log into structured columns

df_logs = (
    df_logs
    .withColumn('level', F.regexp_extract('raw_log', r'\b(INFO|WARN|ERROR)\b', 1))
)

df_logs = (
    df_logs
    .withColumn('user', F.regexp_extract('raw_log', r'\buser=(\w+)\b', 1))
)

df_logs = (
    df_logs
    .withColumn('message', F.regexp_extract('raw_log', r'\buser=\w+\s+(.*)', 1))
)

df_logs = (
    df_logs
    .withColumn('raw_timestamp', F.regexp_extract('raw_log', r"^(.*?)\s+(?:INFO|WARN|ERROR)", 1))
)

df_processed = (
    df_logs
    .withColumn(
        'timestamp',
        F.coalesce(
            F.to_timestamp(F.col('raw_timestamp'), 'yyyy-MM-dd HH:mm:ss'),
            F.to_timestamp(F.col('raw_timestamp'), 'dd/MMM/yyyy:HH:mm:ss'),
            F.to_timestamp(F.col('raw_timestamp'), 'MMM dd, yyyy HH:mm:ss')
        )
        )
).drop('raw_timestamp', 'raw_log')

df_processed.show()


# Task B: Add severity_score using when/otherwise

df_processed = df_processed.withColumn(
    "severity_score",
    F.when(F.col('level') == 'ERROR', 3) \
    .when(F.col('level') == 'WARN', 2) \ 
    .otherwise(1)
)

df_processed.show()


# Task C: Per-user aggregations (total, errors, date range, mode)

df_counts = df_processed.groupBy('user', 'level').agg(
    F.count('user').alias('count')
)

df_counts_ranked = df_counts.withColumn(
    'rank', F.rank().over(Window.partitionBy('user').orderBy(F.col('count').desc()))
).filter(F.col('rank') == 1)

df_user = df_processed.groupBy('user').agg(
    F.count('user').alias('total_logs'),
    F.date_diff(F.max('timestamp'), F.min('timestamp')).alias('day_range')
).alias('a').join(df_counts.filter(F.col('level') == 'ERROR').alias('b'), 'user', 'inner').join(
    df_counts_ranked.alias('c'), 'user', 'inner'
).select(
    'a.user',
    'a.total_logs',
    F.col('b.count').alias('error_count'),
    'day_range',
    'c.level'
)



# Task D: Reformat timestamps to "dd-MMM-yyyy HH:mm:ss"

df_processed = df_processed.withColumn(
    "formatted_ts", F.date_format("timestamp", "dd-MMM-yyyy HH:mm:ss")
)

df_processed.show()

# ============================================================
# Question 2: Employee Hierarchy & Conditional Transformations
# Category: Self Joins, when/otherwise, multiple join conditions
# Difficulty: Hard
# ============================================================
"""
You have an employee table where each employee has a manager_id
pointing to another employee's emp_id (self-referential).

Tasks:
  A) SELF JOIN: Get each employee with their manager's name.
     Employees with no manager (CEO) should show "No Manager".
     (Use left join + when/otherwise or coalesce)

  B) Find all employees who earn MORE than their direct manager.
     Return: emp_name, emp_salary, manager_name, manager_salary.

  C) CLASSIFICATION: Add a column `band` based on salary:
     - salary >= 150000 → "Executive"
     - salary >= 100000 → "Senior"
     - salary >= 70000  → "Mid"
     - salary < 70000   → "Junior"
     Use F.when().when().when().otherwise() chaining.
     Then, count total employees and average salary per band.

  D) Find the MANAGEMENT CHAIN for employee "Frank":
     Frank → Frank's manager → that person's manager → ... → CEO
     Return the chain as a list of names.
     (Hint: this requires iterative self-joins or a loop —
      explain in a comment why Spark is not ideal for recursive
      graph traversal and what alternatives exist.)

Expected Output for Task A:
+------+-------+----------+-------+------------+
|emp_id|   name|department| salary|manager_name|
+------+-------+----------+-------+------------+
|   E01| Alice |   C-Suite|180000 |  No Manager|
|   E02|   Bob |     Engg |120000 |       Alice|
|   E03|Charlie|     Engg | 95000 |         Bob|
|   E04| Diana |     Sales|110000 |       Alice|
|   E05|   Eve |     Engg | 72000 |         Bob|
|   E06| Frank |     Sales| 65000 |       Diana|
|   E07| Grace |     Engg | 88000 |     Charlie|
+------+-------+----------+-------+------------+

Expected Output for Task B:
+--------+----------+------------+--------------+
|emp_name|emp_salary|manager_name|manager_salary|
+--------+----------+------------+--------------+
| (none — no employee earns more than their manager in this data) |
+--------+----------+------------+--------------+
Wait — let's check the data... Charlie(95000) < Bob(120000), Eve(72000) < Bob(120000),
Frank(65000) < Diana(110000), Grace(88000) < Charlie(95000).
BUT what if we adjust: let's make Grace earn 100000 to test the logic.

Actual Expected Output for Task B (with the sample data below):
+--------+----------+------------+--------------+
|emp_name|emp_salary|manager_name|manager_salary|
+--------+----------+------------+--------------+
|   Grace|    100000|     Charlie|         95000|
+--------+----------+------------+--------------+

Expected Output for Task C:
+------+-------+----------+------+---------+
|emp_id|   name|department|salary|     band|
+------+-------+----------+------+---------+
|   E01| Alice |   C-Suite|180000|Executive|
|   E02|   Bob |     Engg |120000|   Senior|
|   E03|Charlie|     Engg | 95000|      Mid|
|   E04| Diana |     Sales|110000|   Senior|
|   E05|   Eve |     Engg | 72000|      Mid|
|   E06| Frank |     Sales| 65000|   Junior|
|   E07| Grace |     Engg |100000|   Senior|
+------+-------+----------+------+---------+

Band Summary:
+---------+-----+----------+
|     band|count|avg_salary|
+---------+-----+----------+
|Executive|    1|  180000.0|
|   Senior|    3|  110000.0|
|      Mid|    2|   83500.0|
|   Junior|    1|   65000.0|
+---------+-----+----------+
"""

# --- Sample Data ---
data_q2 = [
    ("E01", "Alice", "C-Suite", 180000, None),        # CEO — no manager
    ("E02", "Bob", "Engg", 120000, "E01"),             # reports to Alice
    ("E03", "Charlie", "Engg", 95000, "E02"),          # reports to Bob
    ("E04", "Diana", "Sales", 110000, "E01"),          # reports to Alice
    ("E05", "Eve", "Engg", 72000, "E02"),              # reports to Bob
    ("E06", "Frank", "Sales", 65000, "E04"),           # reports to Diana
    ("E07", "Grace", "Engg", 100000, "E03"),           # reports to Charlie
]

df_emp = spark.createDataFrame(
    data_q2, ["emp_id", "name", "department", "salary", "manager_id"]
)
df_emp.show()

# --- Your Solution Below ---
# Task A: Self join to get manager name

df_joined = df_emp.alias('a').join(
    df_emp.alias('b'),
    on = [F.col('a.manager_id') == F.col('b.emp_id') ],
    how='left'
)
df_manager = df_joined.select(
    'a.emp_id',
    'a.name',
    'a.department',
    'a.salary',
    F.coalesce(F.col('b.name'), F.lit('No Manager')).alias('manager_name')
)
df_manager.show()


# Task B: Employees earning more than their manager

df_earning = df_joined.filter(F.col('a.salary') > F.col('b.salary')).select(
    F.col('a.name').alias('emp_name'),
    F.col('a.salary').alias('emp_salary'),
    F.col('b.name').alias('manager_name'),
    F.col('b.salary').alias('manager_salary'),
    )

df_earning.show()


# Task C: Salary band classification + band summary

df_band = df_emp.withColumn(
    "band",
    F.when(F.col('salary') >= 150000, 'Executive')
    .when(F.col('salary') >= 100000, 'Senior')
    .when(F.col('salary') >= 70000, 'Mid')
    .otherwise('Junior')
)
df_band.show()

df_summary = df_band.groupBy('band').agg(
    F.count('emp_id').alias('count'),
    F.round(F.avg(F.col('salary')), 1).alias('avg_salary')
).orderBy(F.col('avg_salary').desc())
df_summary.show()


# Task D: Management chain for "Frank" (with explanation comment)

# Spark has no recurisve CTE option
# So we need to do multiple self join equal to depth we have
# Each join will result a shuffle which is expensive

# Alternatives
# use databases like postgress or graph database which supports this.
# use .collect() and conver it to pandas and do the transformation if data is small

frank_id = df_emp.filter(F.col('name') == 'Frank').select(
    'emp_id'
).collect()[0][0]

emp_manager_map = {}
id_name_mapping = {}

for row in df_emp.select('emp_id', 'name', 'manager_id').collect():
    emp_id = row[0]
    mag_id = row[2]
    emp_manager_map[emp_id] = mag_id
    id_name_mapping[emp_id] = row[1]


chain =  []

def get_chain(id):
    if id is None:
        return
    
    chain.append(id_name_mapping[id])
    get_chain(emp_manager_map.get(id))


get_chain(frank_id)
print("->".join(chain))

spark.stop()
