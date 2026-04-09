# Q2 Answer: Movie Streaming Platform — Viewership Analytics

---

## 1. Clarifying Assumptions

- **One watch event = one playback session.** If a user pauses and resumes, it's the same event. If they close and reopen, it's a new event.
- **A user can watch the same content multiple times** → multiple rows in the fact.
- **`completed` flag** is TRUE only if the user watched ≥95% of total duration.
- **device_type** has a small fixed set: mobile, tv, web, tablet.
- **No real-time requirements** — daily batch is sufficient.

---

## 2. Step-by-Step Thinking: Facts vs Dimensions

| Source Table | Fact or Dimension? | Why? |
|-------------|-------------------|------|
| `watch_events` | **Fact** | Contains measurable things: `duration_watched_sec`, `completed` |
| `content` | **Dimension** | Describes *what* was watched — title, genre, type |
| `users` | **Dimension** | Describes *who* watched — plan, country |

### Choosing the Grain

The grain is straightforward here: **one row per watch event** (one playback session).

Why not one row per user per day?
- You'd lose the ability to see *which* content was watched
- You couldn't compute completion rate per content
- You'd be pre-aggregating too early

Why not one row per user per content per day?
- A user might watch the same movie twice in a day — you'd lose that detail

**Decision: one row per watch event** = the most granular level from the source.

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
┌──────────────┐    ┌──────┴────────────────┐    ┌───────────────┐
│  dim_user    │    │  fact_watch_events    │    │ dim_content   │
│──────────────│    │───────────────────────│    │───────────────│
│ user_key (PK)│◄───│ user_key (FK)         │    │content_key(PK)│
│ user_id      │    │ content_key (FK)      │───►│ content_id    │
│ user_name    │    │ date_key (FK)         │    │ title         │
│ subscription │    │───────────────────────│    │ content_type  │
│ country      │    │ watch_id (DD)         │    │ genre         │
│ signup_date  │    │ device_type (DD)      │    │ language      │
└──────────────┘    │───────────────────────│    │ release_year  │
                    │ duration_watched_sec  │    │ duration_total│
                    │ completed (flag)      │    │ rating        │
                    │ start_hour (derived)  │    └───────────────┘
                    └───────────────────────┘
```

### Design Decisions:

- **`device_type`** = Degenerate dimension in the fact (only 4 values: mobile, tv, web, tablet — not worth a separate table)
- **`watch_id`** = Degenerate dimension (unique identifier, no extra attributes)
- **`start_hour`** = Derived column extracted from `start_time` — useful for "peak hours" analysis without needing the full timestamp
- **`duration_total_sec`** lives in `dim_content`, NOT in the fact. It's a property of the content, not of the watch event.

---

## 4. Dimension Table DDLs

### dim_date
```sql
CREATE TABLE dim_date (
    date_key        INT           PRIMARY KEY,  -- YYYYMMDD
    full_date       DATE          NOT NULL,
    day_of_week     TINYINT       NOT NULL,
    day_name        VARCHAR(10)   NOT NULL,
    month           TINYINT       NOT NULL,
    month_name      VARCHAR(10)   NOT NULL,
    quarter         TINYINT       NOT NULL,
    year            SMALLINT      NOT NULL,
    is_weekend      BOOLEAN       NOT NULL,
    week_of_year    TINYINT       NOT NULL
);
```

### dim_user
```sql
CREATE TABLE dim_user (
    user_key            INT           PRIMARY KEY,  -- Surrogate key
    user_id             INT           NOT NULL,     -- Natural key
    user_name           VARCHAR(200),
    subscription_plan   VARCHAR(20),                -- free, basic, premium
    country             VARCHAR(100),
    signup_date         DATE,
    _loaded_at          TIMESTAMP     NOT NULL
);
-- SCD Type 1: If subscription_plan changes, we overwrite.
-- For this easy question, we don't track history.
```

### dim_content
```sql
CREATE TABLE dim_content (
    content_key         INT           PRIMARY KEY,  -- Surrogate key
    content_id          INT           NOT NULL,     -- Natural key
    title               VARCHAR(500)  NOT NULL,
    content_type        VARCHAR(20)   NOT NULL,     -- movie, series, documentary
    genre               VARCHAR(50),
    language            VARCHAR(50),
    release_year        INT,
    release_date        DATE,                       -- Needed for "first 7 days" analysis
    duration_total_sec  INT           NOT NULL,     -- Total runtime
    rating              VARCHAR(10),                -- PG, PG-13, R
    _loaded_at          TIMESTAMP     NOT NULL
);
```

---

## 5. Fact Table DDL

### fact_watch_events
```sql
CREATE TABLE fact_watch_events (
    -- Foreign keys to dimensions
    date_key                INT           NOT NULL,  -- FK → dim_date (derived from start_time)
    user_key                INT           NOT NULL,  -- FK → dim_user
    content_key             INT           NOT NULL,  -- FK → dim_content

    -- Degenerate dimensions
    watch_id                BIGINT        NOT NULL,  -- Unique event identifier
    device_type             VARCHAR(20)   NOT NULL,  -- mobile, tv, web, tablet

    -- Measures
    duration_watched_sec    INT           NOT NULL,  -- Additive: SUM gives total watch time
    completed               BOOLEAN       NOT NULL,  -- Flag: 1 if watched till end
    start_hour              TINYINT       NOT NULL,  -- 0-23, derived from start_time

    -- Audit
    _loaded_at              TIMESTAMP     NOT NULL
);
```

### Grain Statement
> **One row per watch event (playback session).** Each time a user starts playing content, one row is created.

---

## 6. Understanding Measure Types — IMPORTANT CONCEPT

| Measure | Type | Can you SUM it? | Explanation |
|---------|------|-----------------|-------------|
| `duration_watched_sec` | **Additive** | ✅ SUM across any dimension | SUM across users = total platform watch time. SUM across dates = total for a user. Always meaningful. |
| `completed` | **Non-additive (flag)** | ❌ Don't SUM | SUM of completed = count of completions. Use `AVG(completed)` or `SUM(completed)/COUNT(*)` for completion *rate*. |
| Completion rate | **Derived (non-additive)** | ❌ Never store pre-aggregated rates | Computed at query time: `duration_watched_sec / duration_total_sec`. You can't SUM or AVG pre-computed rates — it gives wrong results. |

### Why You Can't Store Completion Rate in the Fact

Imagine storing `completion_pct = duration_watched / duration_total`:

| User | Content | duration_watched | duration_total | completion_pct |
|------|---------|-----------------|----------------|---------------|
| A | Movie X (2hr) | 7200 | 7200 | 100% |
| B | Movie Y (30min) | 900 | 1800 | 50% |

If you AVG the stored percentages: (100% + 50%) / 2 = **75%**

But the correct platform-wide completion rate is: (7200 + 900) / (7200 + 1800) = 8100/9000 = **90%**

**The pre-stored average is wrong!** This is why you compute rates at query time from raw additive measures.

---

## 7. Sample Queries

### Query 1: Total streaming hours by month
```sql
SELECT 
    d.year,
    d.month_name,
    SUM(f.duration_watched_sec) / 3600.0  AS total_hours_streamed,
    COUNT(*)                               AS total_watch_events,
    COUNT(DISTINCT f.user_key)             AS unique_viewers
FROM fact_watch_events f
JOIN dim_date d ON f.date_key = d.date_key
WHERE d.year = 2026
GROUP BY d.year, d.month_name, d.month
ORDER BY d.month;
```

### Query 2: Top 20 most-watched content
```sql
SELECT 
    c.title,
    c.content_type,
    c.genre,
    SUM(f.duration_watched_sec) / 3600.0  AS total_watch_hours,
    COUNT(DISTINCT f.user_key)             AS unique_viewers,
    COUNT(*)                               AS total_sessions
FROM fact_watch_events f
JOIN dim_content c ON f.content_key = c.content_key
GROUP BY c.title, c.content_type, c.genre
ORDER BY total_watch_hours DESC
LIMIT 20;
```

### Query 3: Completion rate by content type and genre
```sql
SELECT 
    c.content_type,
    c.genre,
    COUNT(*)                                        AS total_sessions,
    SUM(CASE WHEN f.completed THEN 1 ELSE 0 END)   AS completed_sessions,
    ROUND(
        SUM(CASE WHEN f.completed THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 
        2
    )                                               AS completion_rate_pct
FROM fact_watch_events f
JOIN dim_content c ON f.content_key = c.content_key
GROUP BY c.content_type, c.genre
ORDER BY c.content_type, completion_rate_pct DESC;
```

### Query 4: Average session duration by device type
```sql
SELECT 
    f.device_type,
    COUNT(*)                                       AS total_sessions,
    AVG(f.duration_watched_sec) / 60.0             AS avg_session_minutes,
    SUM(f.duration_watched_sec) / 3600.0           AS total_hours
FROM fact_watch_events f
GROUP BY f.device_type
ORDER BY avg_session_minutes DESC;
```

### Query 5: Content performance in first 7 days after release
```sql
SELECT 
    c.title,
    c.content_type,
    c.release_date,
    SUM(f.duration_watched_sec) / 3600.0           AS first_week_hours,
    COUNT(DISTINCT f.user_key)                      AS first_week_unique_viewers,
    ROUND(
        SUM(CASE WHEN f.completed THEN 1 ELSE 0 END) * 100.0 / COUNT(*),
        2
    )                                               AS first_week_completion_pct
FROM fact_watch_events f
JOIN dim_content c ON f.content_key = c.content_key
JOIN dim_date d ON f.date_key = d.date_key
WHERE d.full_date BETWEEN c.release_date AND c.release_date + INTERVAL '7 days'
GROUP BY c.title, c.content_type, c.release_date
ORDER BY first_week_hours DESC
LIMIT 20;
```

---

## 8. ETL / Pipeline Design

```
Source (MySQL)
       │
       ▼
┌─────────────────────┐
│ Extract              │
│ - dim tables: FULL   │  ← content, users are small → full extract
│ - watch_events:      │  ← Incremental by start_time ≥ last_load_date
│   INCREMENTAL        │
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│ Transform            │
│ - Derive date_key    │  ← DATE(start_time) → YYYYMMDD format
│ - Derive start_hour  │  ← HOUR(start_time)
│ - Lookup surrogate   │  ← user_id → user_key, content_id → content_key
│   keys               │
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│ Load                 │
│ 1. Load dim_date     │  ← Static, load once
│ 2. Load dim_user     │  ← Full refresh (SCD Type 1)
│ 3. Load dim_content  │  ← Full refresh (SCD Type 1)
│ 4. Load fact         │  ← Append new watch events
└─────────────────────┘
```

**Schedule**: Daily at 2:00 AM (T+1)

---

## 9. Common Mistakes to Avoid

| Mistake | Why It's Wrong | Correct Approach |
|---------|---------------|------------------|
| Storing `completion_rate` as a column in the fact | Pre-computed rates can't be aggregated correctly (see section 6) | Compute at query time from raw measures |
| Putting `duration_total_sec` in the fact table | It's a property of the *content*, not the *event*. It would be duplicated millions of times. | Keep in `dim_content`, join when needed |
| Grain = one row per user per day | Loses which content was watched, can't compute per-content metrics | Grain = one row per watch event |
| Creating a separate `dim_device` table | Only 4 values (mobile, tv, web, tablet). A dimension table for 4 rows is overkill. | Degenerate dimension — store directly in fact |
| Ignoring partial watches | If you only count `completed = TRUE`, you miss 60% of viewing behavior | Track `duration_watched_sec` for all events |

---

## 10. Key Concepts Recap

### What You Should Take Away from This Question:

1. **Additive vs Non-Additive measures**: `duration_watched_sec` (additive — SUM it freely) vs `completion_rate` (non-additive — compute at query time).
2. **Never pre-aggregate ratios/rates in fact tables**. Store the numerator and denominator separately.
3. **Degenerate dimensions**: `device_type` and `watch_id` live in the fact because they have no extra attributes worth a separate table.
4. **Dimension attributes vs fact measures**: `duration_total_sec` (total runtime of a movie) is a *content attribute* (dimension), NOT a fact measure. `duration_watched_sec` (how long someone actually watched) IS a fact measure.
5. **Grain determines everything**: Once you say "one row per watch event," the rest of the design flows naturally.
