# Q3 Answer: Retail Store — Inventory & Sales Tracking

---

## 1. Clarifying Assumptions

- **Walk-in customers** (no loyalty card) have `customer_id = NULL`. We still need to track their sales.
- **Daily inventory snapshot** is taken once per day at end-of-business for every store × product combination.
- **Returns are out of scope** for this question.
- **`unit_cost`** in the products table is the cost to the retailer. It changes rarely. We treat it as a dimension attribute.
- **One transaction line** = one product. If a customer buys 3 products, that's 3 rows in `sales_transactions`.

---

## 2. THE BIG CONCEPT: Two Types of Fact Tables

This question introduces the most important new concept: **not all fact tables are the same**.

### Transaction Fact Table
- Records **individual business events** (a sale happened)
- **Append-only** — new rows are added, old rows never change
- **Grain**: one row per event (one sale of one product at one store)
- Example: `fact_sales`

### Periodic Snapshot Fact Table
- Records **the state of something at regular intervals**
- **Not append-only** — it's a snapshot in time that gets replaced/added daily
- **Grain**: one row per entity per time period (one product at one store on one day)
- Example: `fact_daily_inventory`

### How They're Different:

| Aspect | Transaction Fact | Periodic Snapshot Fact |
|--------|-----------------|----------------------|
| What it records | An event that happened | The state at a point in time |
| Row creation | When event occurs | At regular intervals (daily) |
| Measures | Additive (SUM is meaningful) | **Semi-additive** (see below!) |
| Example | "Store A sold 5 units of product X" | "Store A has 100 units of product X on hand" |
| Can you SUM across dates? | ✅ Yes (total sales this month) | ❌ No! (stock on Jan 1 + Jan 2 = nonsense) |

### Semi-Additive Measures — CRITICAL CONCEPT

`quantity_on_hand` is **semi-additive**:
- ✅ You CAN SUM across stores: "Total stock of Product X across all stores" (meaningful)
- ✅ You CAN SUM across products: "Total items in Store A" (meaningful)
- ❌ You CANNOT SUM across dates: "Stock on Monday + Stock on Tuesday" = meaningless!

For date-based analysis of semi-additive measures, use **AVG**, **MIN**, **MAX**, or **LAST** — never SUM.

---

## 3. Star Schema Diagram

```
                         ┌──────────────┐
                         │   dim_date   │
                         │──────────────│
                         │ date_key (PK)│
                         │ full_date    │
                         │ day_of_week  │
                         │ week_of_year │
                         │ month        │
                         │ quarter      │
                         │ year         │
                         └──────┬───────┘
                                │
                    ┌───────────┼───────────┐
                    │           │           │
             ┌──────┴───────┐  │  ┌────────┴────────┐
             │ fact_sales   │  │  │fact_daily       │
             │──────────────│  │  │  _inventory     │
             │ date_key(FK) │  │  │─────────────────│
             │ store_key(FK)│  │  │ date_key (FK)   │
             │product_key(FK) │  │ store_key (FK)  │
             │customer_key │  │  │ product_key(FK) │
             │──────────────│  │  │─────────────────│
             │ quantity_sold│  │  │ qty_on_hand     │
             │ unit_price   │  │  │ qty_on_order    │
             │ discount_amt │  │  └─────────────────┘
             │ line_total   │  │
             │ unit_cost    │  │
             │ gross_profit │  │
             └──────┬───────┘  │
                    │          │
┌──────────────┐    │    ┌─────┴────────┐    ┌──────────────┐
│ dim_customer │◄───┘    │ dim_product  │    │  dim_store   │
│──────────────│         │──────────────│    │──────────────│
│customer_key  │         │product_key   │    │ store_key    │
│ customer_id  │         │ product_id   │    │ store_id     │
│ customer_name│         │ product_name │    │ store_name   │
│ membership   │         │ category     │    │ city         │
│ city         │         │ sub_category │    │ state        │
└──────────────┘         │ brand        │    │ store_type   │
                         │ unit_cost    │    │ open_date    │
                         └──────────────┘    └──────────────┘
```

### Key Insight: Conformed Dimensions

`dim_product`, `dim_store`, and `dim_date` are **conformed dimensions** — shared across BOTH fact tables. This means:

- The same `product_key` in `fact_sales` and `fact_daily_inventory` refers to the same product
- You can combine sales and inventory in a single dashboard, joined through the same dimensions
- This is a hallmark of good dimensional modelling

---

## 4. Dimension Table DDLs

### dim_date
```sql
CREATE TABLE dim_date (
    date_key        INT           PRIMARY KEY,  -- YYYYMMDD
    full_date       DATE          NOT NULL,
    day_of_week     TINYINT       NOT NULL,
    day_name        VARCHAR(10)   NOT NULL,
    week_of_year    TINYINT       NOT NULL,
    month           TINYINT       NOT NULL,
    month_name      VARCHAR(10)   NOT NULL,
    quarter         TINYINT       NOT NULL,
    year            SMALLINT      NOT NULL,
    is_weekend      BOOLEAN       NOT NULL
);
```

### dim_product
```sql
CREATE TABLE dim_product (
    product_key     INT           PRIMARY KEY,  -- Surrogate key
    product_id      INT           NOT NULL,     -- Natural key
    product_name    VARCHAR(300)  NOT NULL,
    category        VARCHAR(100),               -- Electronics, Grocery, Clothing
    sub_category    VARCHAR(100),
    brand           VARCHAR(200),
    unit_cost       DECIMAL(10,2) NOT NULL,     -- Cost to retailer (for profit calc)
    _loaded_at      TIMESTAMP     NOT NULL
);
```

**Why is `unit_cost` in the dimension?**
- Cost is a property of the product, not of the sale event
- It changes rarely (monthly/quarterly at most)
- For this easy question we use SCD Type 1 (overwrite) — if cost changes, we update the dim
- In production, you might snapshot the cost in the fact too (like we did with book price in Q1). But for simplicity here, dim is fine.

### dim_store
```sql
CREATE TABLE dim_store (
    store_key       INT           PRIMARY KEY,  -- Surrogate key
    store_id        INT           NOT NULL,     -- Natural key
    store_name      VARCHAR(200)  NOT NULL,
    city            VARCHAR(100),
    state           VARCHAR(100),
    store_type      VARCHAR(50),                -- express, supermarket, hypermarket
    open_date       DATE,
    _loaded_at      TIMESTAMP     NOT NULL
);
```

### dim_customer — Handling NULLs!
```sql
CREATE TABLE dim_customer (
    customer_key    INT           PRIMARY KEY,  -- Surrogate key
    customer_id     INT,                        -- NULL for the "Unknown" row!
    customer_name   VARCHAR(200),
    membership_tier VARCHAR(20),                -- silver, gold, platinum, NULL
    city            VARCHAR(100),
    _loaded_at      TIMESTAMP     NOT NULL
);

-- IMPORTANT: Insert a special "Unknown Customer" row for walk-ins
INSERT INTO dim_customer (customer_key, customer_id, customer_name, membership_tier, city, _loaded_at)
VALUES (0, NULL, 'Unknown / Walk-in', 'None', 'Unknown', CURRENT_TIMESTAMP);
```

**Handling NULL customer_id for walk-ins:**

In the source data, walk-in customers have `customer_id = NULL`. In a star schema, **fact table foreign keys should never be NULL**. Instead:

1. Create a special row in `dim_customer` with `customer_key = 0` representing "Unknown / Walk-in"
2. During ETL, map any `NULL customer_id` to `customer_key = 0`
3. This way, every fact row has a valid FK, and BI tools can filter on "Walk-in" vs "Loyalty Member"

This is a standard dimensional modelling technique called the **"Unknown Member" pattern**.

---

## 5. Fact Table DDLs

### fact_sales (Transaction Fact)
```sql
CREATE TABLE fact_sales (
    -- Foreign keys to dimensions
    date_key            INT           NOT NULL,  -- FK → dim_date
    store_key           INT           NOT NULL,  -- FK → dim_store
    product_key         INT           NOT NULL,  -- FK → dim_product
    customer_key        INT           NOT NULL,  -- FK → dim_customer (0 = walk-in)

    -- Degenerate dimension
    transaction_id      BIGINT        NOT NULL,  -- Just an identifier

    -- Measures
    quantity_sold       INT           NOT NULL,  -- Additive
    unit_selling_price  DECIMAL(10,2) NOT NULL,  -- Non-additive (price at time of sale)
    discount_amount     DECIMAL(10,2) NOT NULL,  -- Additive
    line_total          DECIMAL(10,2) NOT NULL,  -- = (quantity × unit_price) - discount. Additive.
    unit_cost           DECIMAL(10,2) NOT NULL,  -- Snapshotted from dim at load time
    gross_profit        DECIMAL(10,2) NOT NULL,  -- = line_total - (quantity × unit_cost). Additive.

    -- Audit
    _loaded_at          TIMESTAMP     NOT NULL
);
```

**Grain**: One row per transaction (one product sold at one store to one customer).

**Why snapshot `unit_cost` in the fact?**
- Even though `unit_cost` lives in `dim_product`, we copy it into the fact at load time
- If the cost changes next month, historical profit calculations remain correct
- This is called "snapshotting at transaction time" — same principle as Q1's `unit_price`

### fact_daily_inventory (Periodic Snapshot Fact)
```sql
CREATE TABLE fact_daily_inventory (
    -- Foreign keys to dimensions
    date_key            INT           NOT NULL,  -- FK → dim_date (snapshot date)
    store_key           INT           NOT NULL,  -- FK → dim_store
    product_key         INT           NOT NULL,  -- FK → dim_product

    -- Measures (SEMI-ADDITIVE — cannot SUM across dates!)
    quantity_on_hand    INT           NOT NULL,  -- Current stock level
    quantity_on_order   INT           NOT NULL,  -- Incoming stock

    -- Audit
    _loaded_at          TIMESTAMP     NOT NULL
);
```

**Grain**: One row per store per product per day.

**No customer dimension here** — inventory is tracked at store × product level, customers are irrelevant.

---

## 6. Sample Queries

### Query 1: Daily sales by store
```sql
SELECT 
    d.full_date,
    s.store_name,
    s.city,
    SUM(f.line_total)       AS total_revenue,
    SUM(f.gross_profit)     AS total_profit,
    SUM(f.quantity_sold)    AS units_sold,
    COUNT(DISTINCT f.transaction_id) AS transaction_count
FROM fact_sales f
JOIN dim_date d ON f.date_key = d.date_key
JOIN dim_store s ON f.store_key = s.store_key
WHERE d.full_date = '2026-03-28'
GROUP BY d.full_date, s.store_name, s.city
ORDER BY total_revenue DESC;
```

### Query 2: Gross profit by product category
```sql
SELECT 
    p.category,
    p.sub_category,
    SUM(f.line_total)       AS total_revenue,
    SUM(f.gross_profit)     AS total_profit,
    ROUND(SUM(f.gross_profit) * 100.0 / SUM(f.line_total), 2) AS profit_margin_pct
FROM fact_sales f
JOIN dim_product p ON f.product_key = p.product_key
JOIN dim_date d ON f.date_key = d.date_key
WHERE d.year = 2026 AND d.month = 3
GROUP BY p.category, p.sub_category
ORDER BY total_profit DESC;
```

### Query 3: Top 10 fastest-selling products (by units/day)
```sql
SELECT 
    p.product_name,
    p.category,
    SUM(f.quantity_sold)                          AS total_units,
    COUNT(DISTINCT f.date_key)                     AS days_with_sales,
    ROUND(SUM(f.quantity_sold) * 1.0 / COUNT(DISTINCT f.date_key), 2) AS avg_units_per_day
FROM fact_sales f
JOIN dim_product p ON f.product_key = p.product_key
JOIN dim_date d ON f.date_key = d.date_key
WHERE d.year = 2026 AND d.quarter = 1
GROUP BY p.product_name, p.category
ORDER BY avg_units_per_day DESC
LIMIT 10;
```

### Query 4: Inventory levels — flag low stock products
```sql
SELECT 
    s.store_name,
    s.city,
    p.product_name,
    p.category,
    inv.quantity_on_hand,
    inv.quantity_on_order,
    CASE 
        WHEN inv.quantity_on_hand < 10 AND inv.quantity_on_order = 0 THEN '🔴 CRITICAL'
        WHEN inv.quantity_on_hand < 10 THEN '🟡 LOW (restock coming)'
        ELSE '🟢 OK'
    END AS stock_status
FROM fact_daily_inventory inv
JOIN dim_store s ON inv.store_key = s.store_key
JOIN dim_product p ON inv.product_key = p.product_key
JOIN dim_date d ON inv.date_key = d.date_key
WHERE d.full_date = '2026-03-28'  -- Latest snapshot
  AND inv.quantity_on_hand < 10
ORDER BY inv.quantity_on_hand ASC;
```

### Query 5: Week-over-week sales comparison
```sql
WITH weekly_sales AS (
    SELECT 
        s.store_name,
        d.week_of_year,
        SUM(f.line_total)    AS weekly_revenue
    FROM fact_sales f
    JOIN dim_store s ON f.store_key = s.store_key
    JOIN dim_date d ON f.date_key = d.date_key
    WHERE d.year = 2026
    GROUP BY s.store_name, d.week_of_year
)
SELECT 
    curr.store_name,
    curr.week_of_year           AS current_week,
    curr.weekly_revenue         AS this_week_revenue,
    prev.weekly_revenue         AS last_week_revenue,
    ROUND(
        (curr.weekly_revenue - prev.weekly_revenue) * 100.0 / prev.weekly_revenue, 
        2
    )                           AS wow_growth_pct
FROM weekly_sales curr
JOIN weekly_sales prev 
    ON curr.store_name = prev.store_name 
   AND curr.week_of_year = prev.week_of_year + 1
ORDER BY curr.week_of_year DESC, wow_growth_pct DESC;
```

### Query 6: Combining Sales + Inventory (using conformed dimensions!)
```sql
-- For each product, show last week's sales vs current stock level
WITH last_week_sales AS (
    SELECT 
        f.product_key,
        f.store_key,
        SUM(f.quantity_sold) AS units_sold_last_week
    FROM fact_sales f
    JOIN dim_date d ON f.date_key = d.date_key
    WHERE d.full_date BETWEEN '2026-03-21' AND '2026-03-27'
    GROUP BY f.product_key, f.store_key
)
SELECT 
    s.store_name,
    p.product_name,
    COALESCE(lw.units_sold_last_week, 0) AS sold_last_week,
    inv.quantity_on_hand                  AS current_stock,
    -- How many days of stock remaining at current sell rate?
    CASE 
        WHEN lw.units_sold_last_week > 0 
        THEN ROUND(inv.quantity_on_hand * 7.0 / lw.units_sold_last_week, 1)
        ELSE NULL 
    END AS days_of_stock_remaining
FROM fact_daily_inventory inv
JOIN dim_store s ON inv.store_key = s.store_key
JOIN dim_product p ON inv.product_key = p.product_key
JOIN dim_date d ON inv.date_key = d.date_key
LEFT JOIN last_week_sales lw 
    ON inv.product_key = lw.product_key AND inv.store_key = lw.store_key
WHERE d.full_date = '2026-03-28'
ORDER BY days_of_stock_remaining ASC NULLS LAST;
```

This query is powerful because conformed dimensions let you **join sales and inventory facts through shared dimensions**.

---

## 7. ETL / Pipeline Design

```
Source (SQL Server)
       │
       ▼
┌──────────────────────────────┐
│ Extract (daily at 5:00 AM)   │
│                               │
│ Dimensions (full refresh):    │
│  - products                   │
│  - stores                     │
│  - customers                  │
│                               │
│ Facts (incremental):          │
│  - sales_transactions         │   ← WHERE transaction_date = yesterday
│  - daily_inventory            │   ← WHERE snapshot_date = yesterday
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│ Transform                     │
│                               │
│ 1. Compute derived measures:  │
│    line_total = (qty × price) │
│                  - discount   │
│    gross_profit = line_total  │
│                  - (qty×cost) │
│                               │
│ 2. Handle NULL customers:     │
│    NULL customer_id → key = 0 │
│                               │
│ 3. Lookup surrogate keys:     │
│    product_id → product_key   │
│    store_id → store_key       │
│    customer_id → customer_key │
│    date → date_key            │
│                               │
│ 4. Snapshot unit_cost from    │
│    dim_product into fact      │
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│ Load (order matters!)         │
│                               │
│ 1. dim_date        (static)   │
│ 2. dim_product     (refresh)  │
│ 3. dim_store       (refresh)  │
│ 4. dim_customer    (refresh)  │
│ 5. fact_sales      (append)   │
│ 6. fact_daily_inv  (append)   │
└──────────────────────────────┘
```

**Schedule**: Daily at 5:00 AM. Reports available to store managers by 6:00 AM.

---

## 8. Common Mistakes to Avoid

| Mistake | Why It's Wrong | Correct Approach |
|---------|---------------|------------------|
| NULL foreign keys in fact tables | BI tools break, GROUP BY excludes NULLs, joins drop rows | Use "Unknown Member" row (key = 0) in dimension |
| SUMming `quantity_on_hand` across dates | "Stock Monday + Stock Tuesday" is meaningless — it double counts | Use AVG, MAX, or LAST for inventory across dates |
| Single fact table for both sales and inventory | Different grains! Sales = per transaction, Inventory = per store-product-day | Two separate fact tables with conformed dimensions |
| Computing profit using current `unit_cost` from dim | If cost changed, all historical profits recalculate incorrectly | Snapshot `unit_cost` in the fact at load time |
| No `dim_date` — just using raw DATE column | Can't easily do week-over-week, quarter comparisons, is_weekend filters | Always create a date dimension |

---

## 9. Key Concepts Recap

### What You Should Take Away from This Question:

1. **Transaction Facts vs Periodic Snapshot Facts**: Sales are transactions (events). Inventory is a snapshot (state). They have different behaviors and rules.

2. **Semi-Additive Measures**: `quantity_on_hand` can be SUMmed across stores and products, but NOT across dates. This is the defining characteristic of periodic snapshot facts.

3. **Conformed Dimensions**: When `dim_product` and `dim_store` are shared across both fact tables, you can combine them in analysis (e.g., "show sales velocity next to stock levels"). This is incredibly powerful.

4. **Handling NULLs with Unknown Member**: Never allow NULL foreign keys in fact tables. Create a special dimension row (key=0, name="Unknown") and point NULL FKs there.

5. **Snapshot values in facts**: When a dimension attribute is used in calculations (like `unit_cost` for profit), snapshot it into the fact at load time so historical calculations remain correct.

6. **Two fact tables, same dimensions**: Having multiple fact tables is normal and desirable. Don't force everything into one table.
