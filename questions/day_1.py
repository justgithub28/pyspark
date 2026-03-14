"""
PySpark Daily Practice — Day 1
Date: 14 March 2026
Topics: Window Functions (row_number/rank/dense_rank), Left Anti & Left Semi Joins, Deduplication
Difficulty: Senior Engineer / Interview Level
"""

from pyspark.sql import SparkSession
from pyspark.sql.window import Window
import pyspark.sql.functions as F

spark = SparkSession.builder \
    .appName("PySpark Practice Day 1") \
    .master("local[*]") \
    .getOrCreate()


# ============================================================
# Question 1: Top N Products Per Category by Revenue
# Category: Window Functions — row_number, rank, dense_rank
# Difficulty: Hard
# ============================================================
"""
You have a sales table with products, their categories, and revenue generated.

Task:
  1. For each category, find the TOP 2 products by revenue.
  2. If two products have the SAME revenue, they should share the same rank
     and no rank should be skipped. (Choose the right ranking function!)
  3. Return: category, product, revenue, rank

Think carefully about the difference between row_number(), rank(), and
dense_rank() — in an interview, you WILL be asked to explain when to use each.

Expected Output (order may vary):
+----------+---------+-------+----+
|  category|  product|revenue|rnk |
+----------+---------+-------+----+
|Electronics| Laptop |  1500 |  1 |
|Electronics| Tablet |  1200 |  2 |
|Electronics| Phone  |  1200 |  2 |
|  Clothing | Jacket |   800 |  1 |
|  Clothing | Jeans  |   600 |  2 |
+----------+---------+-------+----+
(Note: Phone and Tablet tie at rank 2 for Electronics — ensure both appear)
"""

# --- Sample Data ---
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
df_sales.show()

# --- Your Solution Below ---

windowSpec = Window.partitionBy('category').orderBy(F.col('revenue').desc())
result = df_sales.withColumn(
    "rnk", F.dense_rank().over(windowSpec)
).filter(F.col('rnk') <= 2)
result.show()


# ============================================================
# Question 2: Find Customers Who Have Never Placed an Order
# Category: Joins — Left Anti Join & Left Semi Join
# Difficulty: Medium-Hard
# ============================================================
"""
You have two DataFrames:
  - customers: all registered customers
  - orders: all orders placed

Tasks:
  A) Find customers who have NEVER placed any order. (Use left anti join)
  B) Find customers who have placed AT LEAST ONE order. (Use left semi join)
  C) Explain (in a comment) why left semi join is preferred over an inner join
     followed by distinct for task B — what's the performance difference?

Expected Output for Task A:
+---+--------+
| id|    name|
+---+--------+
|  4| Diana  |
|  6| Frank  |
+---+--------+

Expected Output for Task B:
+---+--------+
| id|    name|
+---+--------+
|  1|  Alice |
|  2|  Bob   |
|  3| Charlie|
|  5|  Eve   |
+---+--------+
"""

# --- Sample Data ---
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

df_customers.show()
df_orders.show()

# --- Your Solution Below ---
# Task A: Customers with NO orders (left anti join)

result = df_customers.join(df_orders, on=[df_customers.id==df_orders.customer_id], how='left').filter(
    F.col('order_id').isNull()
).select('customer_id').distinct()
result.show()

# Another solution

result = df_customers.join(df_orders, on=[df_customers.id==df_orders.customer_id], how='left_anti').select('customer_id').distinct()
result.show()



# Task B: Customers with AT LEAST ONE order (left semi join)

result = df_customers.join(df_orders, on=[df_customers.id==df_orders.customer_id], how='inner').select('customer_id').distinct()
result.show()

# Another solution

result = df_customers.join(df_orders, on=[df_customers.id==df_orders.customer_id], how='left_semi').select('customer_id')
result.show()

# Task C: Why is left semi join better than inner join + distinct?
# (Write your explanation as a comment here)

# In case of left semi we only have columns from the left dataframe which reduces the no of columns. Also by doing a inner join
# we may create multiple rows for the same customer in our case and we need to remove remove duplicates afterwards.



# ============================================================
# Question 3: Deduplicate Employee Records (Keep Latest)
# Category: Data Quality — Deduplication with Window Functions
# Difficulty: Hard
# ============================================================
"""
An employee table has duplicate records due to multiple source system loads.
Each record has an `updated_at` timestamp indicating when it was last modified.

Tasks:
  1. Remove duplicates keeping ONLY the LATEST record per employee (by emp_id).
     If two records have the same `updated_at`, keep the one with the higher salary
     (tiebreaker).
  2. Additionally, flag records that were duplicates — return a DataFrame with
     all original rows plus a boolean column `is_latest` (True/False).
  3. Bonus: Do the deduplication using BOTH approaches:
     a) Window function with row_number
     b) groupBy + max (and explain the limitation of approach b)

Expected Output for Task 1:
+------+-------+----------+------+-------------------+
|emp_id|   name|department|salary|         updated_at|
+------+-------+----------+------+-------------------+
|   E01| Alice |Engineering| 95000|2026-03-01 10:00:00|
|   E02|   Bob |     Sales | 72000|2026-02-28 14:30:00|
|   E03|Charlie|Engineering| 88000|2026-03-10 09:00:00|
|   E04| Diana |        HR | 69000|2026-03-05 16:00:00|
+------+-------+----------+------+-------------------+
"""

# --- Sample Data ---
from datetime import datetime

emp_data = [
    ("E01", "Alice", "Engineering", 90000, datetime(2026, 1, 15, 8, 0, 0)),
    ("E01", "Alice", "Engineering", 92000, datetime(2026, 2, 10, 12, 0, 0)),
    ("E01", "Alice", "Engineering", 95000, datetime(2026, 3, 1, 10, 0, 0)),
    ("E02", "Bob", "Sales", 68000, datetime(2026, 1, 20, 9, 30, 0)),
    ("E02", "Bob", "Sales", 72000, datetime(2026, 2, 28, 14, 30, 0)),
    ("E03", "Charlie", "Engineering", 85000, datetime(2026, 1, 5, 11, 0, 0)),
    ("E03", "Charlie", "Engineering", 88000, datetime(2026, 3, 10, 9, 0, 0)),
    ("E03", "Charlie", "Engineering", 85000, datetime(2026, 3, 10, 9, 0, 0)),  # same timestamp, lower salary
    ("E04", "Diana", "HR", 65000, datetime(2026, 2, 1, 15, 0, 0)),
    ("E04", "Diana", "HR", 69000, datetime(2026, 3, 5, 16, 0, 0)),
    ("E04", "Diana", "HR", 69000, datetime(2026, 3, 5, 16, 0, 0)),  # exact duplicate
]

df_employees = spark.createDataFrame(
    emp_data, ["emp_id", "name", "department", "salary", "updated_at"]
)
df_employees.show(truncate=False)

# --- Your Solution Below ---
# Task 1: Keep only the latest record per emp_id

windowSpec = Window.partitionBy('emp_id').orderBy(F.col('updated_at').desc(), F.col('salary').desc())

processed_df = df_employees.withColumn(
    "rnk", F.row_number().over(windowSpec)
).withColumn(
    "is_latest", F.when(F.col('rnk') == 1, True).otherwise(False)
)
result = processed_df.filter(F.col('rnk') == 1).drop('rnk', 'is_latest')
result.show()


# Task 2: Flag all rows with is_latest column

processed_df.drop('rnk').show()

# Task 3a: Dedup using window + row_number

#Same as above

# Task 3b: Dedup using groupBy + max (explain limitation in comment)

df_max = processed_df.groupBy('emp_id').agg(F.max('updated_at').alias('max_update_date'))


result = df_employees.join(
    df_max,
    on = (
        df_employees['emp_id'] == df_max['df_max'] & (df_employees['updated_at'] == df_max['max_update_date'])
    ),
    how = "inner"
    ).drop(df_max['emp_id']).drop(df_max['max_update_date'])

result.show()


spark.stop()
