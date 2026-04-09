# Q1 Answer: Online Bookstore — Sales Analytics

---

## 1. Clarifying Assumptions

Before designing, in an interview you'd ask:
- **Is one order always from one customer?** → Yes, one customer per order.
- **Can a book appear multiple times in the same order?** → No, each book appears once per order with a quantity field.
- **Do book prices change over time?** → The `list_price` can change, but `unit_price` in `order_items` captures the price at time of purchase.
- **Do we need to track returns/refunds?** → Not for this scope.
- **Are authors always single-author per book?** → Yes, for simplicity.

---

## 2. Step-by-Step Thinking: Facts vs Dimensions

### What is a Fact?
A fact is something **measurable** — a number you can aggregate (SUM, AVG, COUNT). Facts answer "how much" or "how many."

### What is a Dimension?
A dimension provides **context** — it answers "who, what, where, when, how."

Let's classify each source table:

| Source Table | Fact or Dimension? | Why? |
|-------------|-------------------|------|
| `orders` | Contains facts | `total_amount` is measurable |
| `order_items` | Contains facts | `quantity`, `unit_price` are measurable |
| `books` | Dimension | Describes *what* was sold — context |
| `authors` | Dimension | Describes *who wrote it* — context |
| `customers` | Dimension | Describes *who bought it* — context |

### Key Insight: orders vs order_items
- `orders` is at the **order grain** — one row per order
- `order_items` is at the **order-item grain** — one row per book within an order

**Which grain should we choose for our fact table?**

If we choose **order grain** (one row per order):
- ✅ Can compute: total sales by month, average order value
- ❌ Cannot compute: top-selling books, revenue by genre, revenue by author

If we choose **order-item grain** (one row per order × book):
- ✅ Can compute: ALL of the above
- ✅ More flexible — you can always roll up to order level, but you can't drill down from order to item

**Decision: order-item grain** → This is more granular and supports all requirements.

---

## 3. Star Schema Diagram

```
                    ┌──────────────┐
                    │   dim_date   │
                    │──────────────│
                    │ date_key (PK)│
                    │ full_date    │
                    │ day_of_week  │
                    │ month        │
                    │ quarter      │
                    │ year         │
                    │ is_weekend   │
                    └──────┬───────┘
                           │
┌──────────────┐    ┌──────┴───────────────┐    ┌──────────────┐
│ dim_customer │    │   fact_book_sales    │    │  dim_book    │
│──────────────│    │──────────────────────│    │──────────────│
│ customer_key │◄───│ customer_key (FK)    │    │ book_key (PK)│
│ customer_id  │    │ book_key (FK)        │───►│ book_id      │
│ customer_name│    │ date_key (FK)        │    │ title        │
│ email        │    │ order_id (DD)        │    │ author_name  │
│ city         │    │──────────────────────│    │ author_country│
│ state        │    │ quantity (measure)   │    │ genre        │
│ signup_date  │    │ unit_price (measure) │    │ publisher    │
└──────────────┘    │ line_total (measure) │    │ published_year│
                    │ payment_method (DD)  │    │ list_price   │
                    └──────────────────────┘    └──────────────┘
```

### Key Design Decisions Explained:

**DD = Degenerate Dimension**: `order_id` and `payment_method` live directly in the fact table — they don't need their own dimension tables because:
- `order_id` is just an identifier with no additional attributes (no order dimension needed)
- `payment_method` has only 3 values (card, upi, cod) — too small for its own table

**Author denormalized into dim_book**: In the source, authors and books are separate tables. In our star schema, we **denormalize** author info into `dim_book`. Why?
- Avoids an extra JOIN at query time
- Author info (name, country) is small and rarely changes
- This is the star schema philosophy: *optimize for reads, not writes*

---

## 4. Dimension Table DDLs

### dim_date
```sql
CREATE TABLE dim_date (
    date_key        INT           PRIMARY KEY,  -- Format: YYYYMMDD (e.g., 20260329)
    full_date       DATE          NOT NULL,
    day_of_week     TINYINT       NOT NULL,     -- 1=Monday, 7=Sunday
    day_name        VARCHAR(10)   NOT NULL,     -- Monday, Tuesday, ...
    month           TINYINT       NOT NULL,     -- 1-12
    month_name      VARCHAR(10)   NOT NULL,     -- January, February, ...
    quarter         TINYINT       NOT NULL,     -- 1-4
    year            SMALLINT      NOT NULL,
    is_weekend      BOOLEAN       NOT NULL
);
```

**Why a separate date dimension?**
- Source has raw `DATE` — you can't easily group by "quarter" or "day of week" without a date dim
- Pre-computed calendar attributes make BI queries simple: `WHERE d.quarter = 1 AND d.year = 2026`
- BI tools (Tableau, PowerBI) work better with date dimensions for drill-down

### dim_customer
```sql
CREATE TABLE dim_customer (
    customer_key    INT           PRIMARY KEY,  -- Surrogate key
    customer_id     INT           NOT NULL,     -- Natural key from source
    customer_name   VARCHAR(200),
    email           VARCHAR(200),
    city            VARCHAR(100),
    state           VARCHAR(100),
    signup_date     DATE,
    _loaded_at      TIMESTAMP     NOT NULL      -- Audit: when was this row loaded?
);
```

**Why a surrogate key (customer_key) instead of using customer_id directly?**
- Surrogate keys are integers → smaller, faster JOINs
- If the source system changes (e.g., new system uses UUID), our warehouse doesn't break
- For this easy question we use SCD Type 1 (overwrite) — if a customer moves city, we just update the row. History is NOT tracked.

### dim_book
```sql
CREATE TABLE dim_book (
    book_key        INT           PRIMARY KEY,  -- Surrogate key
    book_id         INT           NOT NULL,     -- Natural key from source
    title           VARCHAR(500)  NOT NULL,
    author_name     VARCHAR(200),               -- Denormalized from authors table
    author_country  VARCHAR(100),               -- Denormalized from authors table
    genre           VARCHAR(100),
    publisher       VARCHAR(200),
    published_year  INT,
    list_price      DECIMAL(10,2),              -- Current price (may differ from sale price)
    _loaded_at      TIMESTAMP     NOT NULL
);
```

---

## 5. Fact Table DDL

### fact_book_sales
```sql
CREATE TABLE fact_book_sales (
    -- Foreign keys to dimensions
    date_key        INT           NOT NULL,     -- FK → dim_date
    customer_key    INT           NOT NULL,     -- FK → dim_customer
    book_key        INT           NOT NULL,     -- FK → dim_book

    -- Degenerate dimensions (no separate dim table needed)
    order_id        INT           NOT NULL,     -- Just an identifier, lives in fact
    payment_method  VARCHAR(20),                -- card, upi, cod — only 3 values

    -- Measures (the numbers you aggregate)
    quantity        INT           NOT NULL,     -- Additive: SUM gives total books sold
    unit_price      DECIMAL(10,2) NOT NULL,     -- Price at time of sale (NOT current list_price!)
    line_total      DECIMAL(10,2) NOT NULL,     -- = quantity × unit_price (pre-computed)

    -- Audit
    _loaded_at      TIMESTAMP     NOT NULL
);
```

### Grain Statement
> **One row per order per book.** If a customer orders 3 different books in one order, that's 3 rows in the fact table. The `quantity` column tells you how many copies of that book.

### Understanding the Measures

| Measure | Type | Can you SUM it? | Example |
|---------|------|-----------------|---------|
| `quantity` | Additive | ✅ Yes | SUM across orders, books, dates — always meaningful |
| `unit_price` | Non-additive | ❌ No | SUM of prices is meaningless — use AVG or keep as-is |
| `line_total` | Additive | ✅ Yes | SUM gives total revenue — this is your primary revenue measure |

---

## 6. Sample Queries

### Query 1: Total sales revenue by month
```sql
SELECT 
    d.year,
    d.month,
    d.month_name,
    SUM(f.line_total)   AS total_revenue,
    COUNT(DISTINCT f.order_id) AS total_orders,
    SUM(f.quantity)      AS total_books_sold
FROM fact_book_sales f
JOIN dim_date d ON f.date_key = d.date_key
WHERE d.year = 2026
GROUP BY d.year, d.month, d.month_name
ORDER BY d.month;
```

### Query 2: Top 10 best-selling books by quantity
```sql
SELECT 
    b.title,
    b.author_name,
    b.genre,
    SUM(f.quantity)     AS total_copies_sold,
    SUM(f.line_total)   AS total_revenue
FROM fact_book_sales f
JOIN dim_book b ON f.book_key = b.book_key
JOIN dim_date d ON f.date_key = d.date_key
WHERE d.year = 2026
GROUP BY b.title, b.author_name, b.genre
ORDER BY total_copies_sold DESC
LIMIT 10;
```

### Query 3: Revenue by genre and author
```sql
SELECT 
    b.genre,
    b.author_name,
    SUM(f.line_total)   AS total_revenue,
    SUM(f.quantity)      AS total_quantity
FROM fact_book_sales f
JOIN dim_book b ON f.book_key = b.book_key
GROUP BY b.genre, b.author_name
ORDER BY b.genre, total_revenue DESC;
```

### Query 4: Average order value by customer city
```sql
SELECT 
    c.city,
    c.state,
    COUNT(DISTINCT f.order_id)  AS total_orders,
    SUM(f.line_total)           AS total_revenue,
    SUM(f.line_total) / COUNT(DISTINCT f.order_id) AS avg_order_value
FROM fact_book_sales f
JOIN dim_customer c ON f.customer_key = c.customer_key
GROUP BY c.city, c.state
ORDER BY avg_order_value DESC;
```

### Query 5: New vs returning customers (by month)
```sql
SELECT 
    d.year,
    d.month_name,
    CASE 
        WHEN d.full_date = c.signup_date THEN 'New Customer'
        ELSE 'Returning Customer'
    END AS customer_type,
    COUNT(DISTINCT f.order_id) AS order_count
FROM fact_book_sales f
JOIN dim_date d ON f.date_key = d.date_key
JOIN dim_customer c ON f.customer_key = c.customer_key
WHERE d.year = 2026
GROUP BY d.year, d.month_name, customer_type
ORDER BY d.month_name;
```

---

## 7. ETL / Pipeline Design

```
Source (PostgreSQL)
       │
       ▼
┌─────────────────┐
│  Extract (daily) │  ← Full extract for dims (small tables)
│                   │  ← Incremental for orders/order_items (by order_date)
└────────┬──────────┘
         │
         ▼
┌─────────────────┐
│  Transform       │
│  - Join books +  │  ← Denormalize author into book dim
│    authors       │
│  - Compute       │  ← line_total = quantity × unit_price
│    line_total    │
│  - Generate      │  ← Map order_date → date_key (YYYYMMDD)
│    surrogate keys│  ← Lookup customer_key, book_key
└────────┬──────────┘
         │
         ▼
┌─────────────────┐
│  Load            │
│  - dims first    │  ← Load dim_customer, dim_book (must exist before fact)
│  - then facts    │  ← Load fact_book_sales
└─────────────────┘
```

**Schedule**: Weekly batch (as per requirements). Run on Sunday night, data available Monday morning.

**Load order matters**: Dimensions MUST be loaded before facts, because fact rows need valid foreign keys.

---

## 8. Common Mistakes to Avoid

| Mistake | Why It's Wrong | Correct Approach |
|---------|---------------|------------------|
| Using `orders` table as the fact | Loses item-level detail — can't slice by book/genre/author | Use order-items grain |
| Storing `list_price` from `books` in the fact | `list_price` is the *current* price, which changes. You'd lose the actual sale price | Store `unit_price` (price at time of sale) in the fact |
| Not creating a date dimension | Raw dates can't easily be grouped by quarter, day-of-week, etc. | Always create `dim_date` |
| Keeping authors as a separate snowflake dim | Adds an extra JOIN for every query that needs author info | Denormalize into `dim_book` (star schema) |
| Using `customer_id` (natural key) as the fact FK | If source system changes, all facts break | Use surrogate keys |

---

## 9. Key Concepts Recap

### What You Should Take Away from This Question:

1. **Grain = the most fundamental decision**. Always state it clearly: "one row per order per book."
2. **Facts are numbers you measure**; dimensions are context you filter/group by.
3. **Star schema = one fact table in the center, dimensions around it**. No joins between dim tables.
4. **Degenerate dimensions** (`order_id`) live inside the fact — they're identifiers with no attributes.
5. **Always capture the price at time of transaction** in the fact, not the current price from the dimension.
6. **Surrogate keys** (auto-increment integers) are better than natural keys for warehouse FKs.
7. **Date dimension** is a must-have in every warehouse — pre-compute calendar attributes.
