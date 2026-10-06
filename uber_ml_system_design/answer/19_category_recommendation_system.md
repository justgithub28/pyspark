# Solution: Cuisine / Category Recommendation System

## Step 0: Problem Clarification

**What are we building?** When a user opens the Uber Eats home screen, they see a horizontal carousel of category tiles — "Indian", "Burgers", "Healthy", "Sushi", "Desserts", "Grocery", "Alcohol", etc. We need to personalize which categories appear and in what order for each user.

**Key clarifying questions & answers:**

- **What are we predicting?** Given a user and context, rank ~50–100 possible categories by likelihood of leading to an order.
- **Problem type:** **Personalized ranking** of a fixed category catalog.
- **Business goal:** Increase category tile → restaurant browse → order conversion. Improve discovery of new cuisines. Reduce time-to-order.
- **Users:** All Uber Eats consumers (tens of millions globally).
- **Category catalog:** ~50–100 categories per market (cuisines: Indian, Mexican, Thai; dietary: Healthy, Vegan; formats: Grocery, Convenience, Alcohol; occasions: Late Night, Breakfast).
- **Display:** Typically 8–12 tiles visible without scrolling; user can scroll for more. Order matters — position 1–4 get most taps.
- **Scale:** Tens of millions of home screen loads per day. Every app open triggers a category ranking request.
- **Latency:** < 100ms — this is part of the home screen render path.
- **Input:** User ID, location, time of day, device context.
- **Output:** Ordered list of ~50 categories with scores; top 8–12 rendered immediately.

**Success Metrics:**
- **Business:** Category tile CTR, category-to-order conversion, gross bookings, cuisine discovery rate (users trying new categories), time-to-order.
- **ML:** NDCG@8, HitRate@12, AUC on category click/order prediction.

---

## Step 1: Problem Formulation

This is a **Learning to Rank** problem over a small, fixed candidate set.

- **Supervised learning** trained on historical (user, category, context, outcome) data.
- **Pointwise formulation:** Predict P(order_from_category | user, category, context) for each category, then sort.
- **Multi-objective:** We care about click probability (engagement), order probability (conversion), and discovery (exploration of new categories).
- **Online inference** — rankings generated per user per session in real time.
- **Key distinction from restaurant ranking:** The candidate set is small (~50–100 categories vs 100K+ restaurants), so we don't need a retrieval stage — we can score all candidates directly.

**Composite ranking score:**
```
score = w1 * P(click) + w2 * P(order | click) + w3 * discovery_bonus
```

---

## Step 2: System Overview (High-Level Architecture)

```
User Opens App
      │
      ▼
┌──────────────┐
│  API Gateway  │
└──────┬───────┘
       ▼
┌──────────────────┐     ┌──────────────────┐
│  Category Ranker  │────▶│  Feature Store     │
│  (ML Model)       │     │  (Online: Redis)   │
└──────┬───────────┘     └──────────────────┘
       ▼
┌──────────────────┐
│  Post-Processing  │ ← diversity, business rules, exploration
└──────┬───────────┘
       ▼
  Ranked Category Tiles
```

**Why no retrieval stage?** Only ~50–100 categories — we can score all of them in a single batch inference call within latency budget. No need for candidate generation.

**Components:**
- **Data Sources** → user order history, category impressions/clicks, contextual signals.
- **Data Processing** → batch (Spark) + streaming (Kafka/Flink) pipelines.
- **Feature Store** → offline (training) + online (serving).
- **Model Training** → daily retraining on rolling window.
- **Model Serving** → real-time scoring of all categories per request.
- **Post-Processing** → diversity injection, business rules (promotions, new categories), exploration.
- **Monitoring + Feedback Loop** → impression/click/order logging for continuous learning.

---

## Step 3: Data Collection

**Data Sources:**

| Source | Examples |
|--------|----------|
| **Impression logs** | Which categories were shown to which user, at which position, timestamp |
| **Click logs** | Which category tiles the user tapped |
| **Order history** | Orders linked to the category browse path (user tapped "Indian" → ordered from an Indian restaurant) |
| **User profile** | Dietary preferences, saved restaurants, cuisine preference history |
| **Restaurant catalog** | Categories each restaurant belongs to, availability by category |
| **Contextual data** | Time of day, day of week, weather, user location (H3 hex), device |
| **External data** | Local events, holidays, seasonal trends |

**Label Definition:**
- **Positive label (strong):** User tapped the category tile AND placed an order from a restaurant in that category within the session.
- **Positive label (weak):** User tapped the category tile (click without order).
- **Negative label:** Category was shown but not tapped.
- **Attribution:** Use session-level attribution — if user taps "Indian" and orders Indian food within 30 minutes, attribute to the category tile.
- **Position bias:** Must log position of each tile — users are far more likely to tap positions 1–4 regardless of category relevance.

**Logging Requirements:**
- Every home screen load: log user_id, [categories shown], [positions], timestamp, session_id.
- Every tile tap: log user_id, category_id, position, timestamp.
- Every order: log category_browse_path if applicable.

---

## Step 4: Data Processing & Storage

**Batch Pipeline (daily):**
- Compute user-level category affinity scores: order frequency per category (7d, 30d, 90d), click frequency per category.
- Compute category-level popularity: orders per category per (H3 zone, time_bucket).
- Build labeled training data: join impressions → clicks → orders.
- Compute category availability: how many open restaurants exist for each category in each zone right now.
- Tools: Spark, Airflow, Hive.

**Streaming Pipeline (real-time):**
- Real-time category availability: how many restaurants are currently open per category in the user's area.
- Session signals: has the user already browsed certain categories in this session?
- Trending categories: sudden spikes in orders for a category (e.g., ice cream on a hot day).
- Tools: Kafka → Flink → Redis.

**Data Quality:**
- Schema validation on impression and click logs.
- Deduplication: multiple impressions from scrolling back and forth.
- Handle missing user profiles gracefully (new users).

**Storage:**
- Raw events → S3/HDFS Data Lake.
- Processed features → Offline Feature Store (Hive) + Online Feature Store (Redis/DynamoDB).
- Training datasets → versioned snapshots.

---

## Step 5: Feature Engineering

### User Features
- **Category order distribution:** Fraction of orders per category (e.g., 35% Indian, 25% Mexican, 15% Burgers…). Rolling windows: 7d, 30d, 90d.
- **Category click distribution:** Same as above but for clicks (captures browsing interest, not just orders).
- **Top-K categories:** User's top 3 most-ordered categories.
- **Category recency:** Days since last order from each category.
- **Exploration score:** Entropy of user's category distribution (high entropy = adventurous eater).
- **Average order value per category.**
- **Total orders, account age, order frequency.**
- **User embedding:** Learned from order history (captures latent cuisine preferences).
- **Dietary flags:** Vegetarian, vegan, halal, gluten-free.

### Category Features
- **Category popularity:** Orders in last 24h, 7d in user's zone.
- **Category availability:** Number of open restaurants in this category within deliverable radius right now.
- **Average rating of restaurants in this category in user's zone.**
- **Average ETA for this category (proxy for restaurant distance/density).**
- **Average price tier of restaurants in this category.**
- **Is this a promoted category? (business/marketing push)**
- **Category embedding:** Learned from co-order patterns (users who order Indian also order Thai).
- **Category newness:** Was this category recently added to the market?

### Context Features
- **Time of day (bucketed):** Breakfast (6–10), Lunch (11–2), Afternoon (2–5), Dinner (5–9), Late Night (9–2am).
- **Day of week, is_weekend, is_holiday.**
- **Weather:** Temperature, rain, snow (impacts food preferences — soup on cold days, ice cream on hot days).
- **User location (H3 hex, resolution 7).**
- **Local events:** Concert, sports game nearby (drives specific food demand).

### User × Category Cross Features (MOST IMPORTANT)
- **User-category affinity:** Order count and frequency for this specific category.
- **User-category recency:** Days since user last ordered from this category.
- **User-category CTR:** Historical click-through rate for this user and category.
- **Preference match:** Does category match user's dietary restrictions?
- **Price match:** Does category's average price match user's typical spend?
- **Time-category match:** Does this user typically order this category at this time? (e.g., user orders "Breakfast" category on weekday mornings).

### Advanced Features
- **User embedding × Category embedding** dot product — collaborative filtering signal.
- **Sequential pattern:** What categories has the user ordered in the last 5 orders? Predict next likely category.
- **Social signal:** What are similar users (same H3 hex, similar order history) ordering right now?

### Feature Store Design
- **Offline store:** User-category affinity matrices, category popularity by zone/time → Hive, refreshed daily.
- **Online store:** Category availability (real-time), session features, user recent activity → Redis, sub-10ms.
- **Train-serve consistency:** Log features at serving time, replay for training. Same transformation code for batch and online.

---

## Step 6: Model Selection

Since the candidate set is small (~50–100 categories), we can use a single powerful model to score all candidates.

### Approach 1: Pointwise Scoring (Start Here)
- **LightGBM / XGBoost** with pointwise cross-entropy loss.
- Input: (user features, category features, cross features, context features) per user-category pair.
- Output: P(order | user, category, context).
- Score all ~100 categories, sort by score.
- **Why start here:** Fast to train and iterate, interpretable (SHAP), excellent with tabular features, low inference latency.

### Approach 2: Listwise Ranking (Scale To)
- **LambdaMART** (LightGBM with LambdaRank loss) — directly optimizes NDCG.
- Better than pointwise because it considers relative ordering, not just absolute probabilities.

### Approach 3: Deep Model (Further Scale)
- **Multi-task DNN:** Jointly predict P(click) and P(order | click) using shared bottom layers with task-specific towers (MMOE architecture).
- Can consume embeddings end-to-end.
- Combine objectives: `score = α * P(click) + β * P(order|click) * E[order_value]`.

### Approach 4: Sequential Model (Advanced)
- **Transformer / GRU** over user's recent category order sequence.
- Predicts "next category" — captures temporal patterns (user ordered Indian last 3 times → model might suggest something different for exploration, or double down if the user is loyal).

### Why this progression:
- LightGBM is the right MVP — fast to ship, easy to debug, strong baseline.
- LambdaMART fixes ranking objective mismatch.
- Deep model adds embedding power and multi-task learning.
- Sequential model captures temporal dynamics.

---

## Step 7: Training Pipeline

**Dataset Creation:**
- Each sample: (user_features, category_features, cross_features, context_features, label).
- Label: 1 if user ordered from this category after tapping it, 0.3 if clicked but didn't order, 0 if impressed but not clicked.
- One row per (user, category, impression) tuple.
- Typical dataset: tens of millions of samples per week.

**Train/Validation/Test Split:**
- **Time-based:** Train on weeks 1–4, validate on week 5, test on week 6.
- Prevents data leakage from future interactions.

**Class Imbalance:**
- ~8–12 categories shown, usually 0–1 clicked → ~90% negatives.
- Handle with: negative downsampling (keep 30% negatives), focal loss, class-weighted loss.

**Position Bias Correction:**
- Categories in positions 1–4 have inflated CTR regardless of relevance.
- **Inverse Propensity Weighting (IPW):** Weight each sample by 1/P(click | position). Position propensities estimated from randomized traffic.
- **Position as feature:** Include position during training, exclude at serving.

**Training Schedule:**
- LightGBM: retrain daily on rolling 14-day window.
- Deep model: retrain every 2–3 days (more expensive).
- Embeddings: refresh weekly.

**Hyperparameter Tuning:**
- Bayesian optimization (Optuna) on validation NDCG@8.
- Key hyperparameters: learning rate, tree depth, number of estimators, feature sampling rate.

**Experiment Tracking:**
- MLflow: log hyperparameters, offline metrics, model artifacts.
- Data versioning: each model version tied to a data snapshot.

---

## Step 8: Evaluation Metrics

### Offline Metrics

| Metric | Purpose |
|--------|---------|
| **NDCG@8** | Primary — are the categories the user would order from in the top 8 visible tiles? |
| **NDCG@12** | Extended — including scrollable tiles |
| **HitRate@4** | Is the user's eventually-ordered category in the top 4 positions? |
| **MRR** | How high is the first relevant (ordered) category? |
| **AUC-ROC** | Discrimination power of the click/order prediction |
| **Category coverage** | Are all categories getting some exposure? (diversity check) |

### Online Metrics

| Metric | Purpose |
|--------|---------|
| **Category tile CTR** | % of category impressions that get tapped (primary engagement) |
| **Category-to-order conversion** | % of category taps leading to an order (primary business) |
| **Gross bookings** | Total revenue |
| **Time-to-order** | Did personalized categories reduce browsing time? |
| **Cuisine discovery rate** | % of orders from categories the user hasn't ordered before (exploration health) |
| **User retention** | 7d/30d return rate |
| **Scroll depth** | How far users scroll the category carousel (less scrolling = better personalization) |

### Guardrail Metrics
- Latency: p50, p95, p99.
- Category coverage: % of categories getting >1% of total impressions (marketplace health).
- Per-category order rate: no category should drop >20% after model change.

---

## Step 9: Model Serving

### Real-Time Inference (Primary)

Every home screen load triggers a category ranking request. **Total latency budget: < 100ms.**

**Request Flow:**

| Stage | Latency | Details |
|-------|---------|---------|
| Feature fetch (user) | ~8ms | Batch fetch user features from Redis |
| Feature fetch (categories) | ~5ms | All ~100 category features pre-materialized in Redis, single multi-get |
| Cross-feature computation | ~3ms | Compute user × category features inline |
| Model scoring | ~10ms | Score all ~100 categories in single batch prediction |
| Post-processing | ~4ms | Diversity, business rules, exploration |
| **Total** | **~30ms** | Well within 100ms budget |

**Why this is fast:**
- Only ~100 candidates (not 100K) — single batch forward pass.
- LightGBM scores 100 samples in <5ms.
- Even deep model scores 100 samples in <15ms.

**Infrastructure:**
- Model served via gRPC microservice (CPU for tree models, GPU for deep models).
- Online feature store: Redis cluster. User features keyed by user_id. Category features keyed by (category_id, h3_zone).
- Cross features computed inline at serving time (fast — simple arithmetic on fetched features).

### Pre-computation (Batch Supplement)
- **User-category affinity matrix:** Precomputed daily for all active users. Stored in Redis.
- **Category popularity by (zone, time_bucket):** Precomputed hourly.
- **Category availability (open restaurant count):** Updated every 5 minutes via streaming.

### Fallback
- If model service is down: serve **popularity-based ranking** for the user's H3 zone and time bucket (pre-cached).
- If feature store is down: serve with context-only features (time, location) — degraded but functional.

---

## Step 10: Scaling the System

- **QPS:** Tens of millions of home screen loads/day → peak ~30K–50K QPS during mealtimes.
- **Low compute per request:** Only ~100 candidates scored per request (vs 500+ for restaurant ranking). This is a lightweight service.
- **Horizontal scaling:** Stateless pods auto-scaled on QPS. Each pod can handle ~5K–10K QPS for tree models.
- **Caching:**
  - **User features:** Cache in Redis with TTL = 1 hour (stable within session).
  - **Category features per zone:** Cache with TTL = 5 minutes (availability changes).
  - **Full ranking result:** Can cache per (user_id, h3_zone, time_bucket) with TTL = 2 minutes. Repeat opens within 2 min serve cached result. Saves 30–40% compute.
- **Multi-region:** Deploy in each major region to minimize network latency.
- **Batch pre-ranking:** For users with predictable patterns, pre-compute and cache rankings at known meal times (optional optimization).

---

## Step 11: Monitoring & Observability

### Data Monitoring
- **Impression log completeness:** Alert if home screen impressions drop below expected volume.
- **Category availability drift:** If a category suddenly has 0 open restaurants, it should be filtered — alert on unexpected changes.
- **Feature distribution drift:** Monitor user-category affinity distributions, category popularity. KL-divergence alerts on daily distributions.
- **Label pipeline health:** Monitor join rate between impressions, clicks, and orders.

### Model Monitoring
- **Prediction score distribution:** Track per-category mean scores. If "Burgers" suddenly has 0.01 average score, investigate.
- **Per-category CTR:** Track online CTR per category. If a previously popular category drops, may indicate model issue.
- **Offline-online gap:** Compare offline NDCG with online tile CTR weekly.
- **Position calibration:** Is the model's #1 ranked category actually the most clicked? Track by position.

### System Monitoring
- Latency: p50, p95, p99 per stage.
- Error rate: model serving failures, feature store timeouts.
- Cache hit rate (should be 30–40% for full-ranking cache).
- Dashboards: Grafana + PagerDuty.

---

## Step 12: Feedback Loop

**Continuous Learning Pipeline:**
1. Every home screen load logged: (user, [categories shown], [positions], [clicks], [orders], timestamp).
2. Daily ETL joins impressions → clicks → orders to generate labeled data.
3. Model retrained daily on rolling 14-day window.
4. Deployment: offline eval → shadow mode (1 day) → canary (5% traffic) → full rollout.

**Bias Mitigation:**
- **Position bias:** Tiles in positions 1–4 get disproportionate clicks. Use IPW training or include position as a feature (removed at serving).
- **Popularity bias:** Popular categories (Burgers, Pizza) dominate → get more clicks → rank higher. Mitigate with:
  - Exploration budget: randomly surface underexposed categories in 5–10% of slots.
  - Track per-category impression share as a guardrail.
- **Feedback loop starvation:** If model never shows "Healthy" to a user, it never learns whether the user might like it. Periodic random exploration (epsilon-greedy or Thompson Sampling) for each user.
- **Confirmation bias:** User clicks what's shown, reinforcing the model's choices. Diverse exploration + novelty signals break this loop.

---

## Step 13: Experimentation (A/B Testing)

**Experiment Design:**
- Randomize at **user level** for consistent experience.
- Control: current model. Treatment: new model variant.
- Duration: 2 weeks minimum (capture weekly seasonality).

**Primary Metrics:** Category tile CTR, category-to-order conversion, gross bookings.
**Secondary Metrics:** Cuisine discovery rate, scroll depth, time-to-order.
**Guardrails:** Latency p95, category coverage, per-category CTR (no single category should tank).

**Challenges & Solutions:**
- **Network effects (mild):** One user's category choice doesn't directly affect others (unlike dispatch). Standard user-level randomization is fine.
- **Novelty effect:** Users may engage more with any change. Measure beyond 1 week.
- **Metric sensitivity:** Category tile CTR is a low-frequency event (~1 tap per session). Need large sample size for statistical power. Use CUPED for variance reduction.
- **Multi-metric trade-offs:** New model might increase CTR but decrease order conversion (users click more but order less). Use a composite metric or hierarchical testing.

**Interleaving:**
- For faster signal: interleave control and treatment category rankings (alternate positions from each model) and measure which model's categories get more taps/orders.

---

## Step 14: Failure Modes & Edge Cases

| Failure Mode | Mitigation |
|-------------|------------|
| **Cold-start users** (new to Uber Eats) | Popularity-based ranking for user's zone + time. Prompt user for cuisine preferences during onboarding. Use demographic cohort-level averages. |
| **Cold-start categories** (new category added, e.g., "Bubble Tea") | Boost in exploration slots for initial data collection. Use content similarity (Bubble Tea ≈ Desserts + Asian). |
| **No restaurants open in a category** | Filter out categories with 0 available restaurants BEFORE ranking. Never show a tile that leads to empty results. |
| **Tourist / traveler** (user in a new city) | Detect location shift. Blend user's global preferences with local category popularity. Down-weight location-specific user features. |
| **Seasonal shifts** (pumpkin spice season, summer BBQ) | Temporal features + seasonal event flags. Category popularity features capture this naturally with rolling windows. |
| **Model serving failure** | Fall back to pre-cached popularity ranking by (zone, time_bucket). Circuit breaker pattern. |
| **Feature store timeout** | Serve with degraded features (context-only: time + location). Pre-define feature importance tiers. |
| **Over-personalization** (user stuck in a "Burgers" loop) | Diversity constraint: no single category can occupy >2 of top 5 positions (implicit via diversity scoring). Exploration bonus for under-explored categories. |
| **Diet change** | Recency-weighted features. Recent orders weighted 3x more than 90d-old orders. Fast adaptation to preference shifts. |

---

## Step 15: Trade-offs Discussion

| Trade-off | Decision | Rationale |
|-----------|----------|-----------|
| **Personalization vs Exploration** | 85% personalized, 15% exploration slots | Must discover new preferences and give new categories visibility. Thompson Sampling for efficient exploration. |
| **Accuracy vs Latency** | Score all ~100 categories with single model call (~10ms) | Candidate set is small enough to avoid any retrieval/ranking split. Full model on all candidates is feasible. |
| **Pointwise vs Listwise ranking** | Start pointwise (simpler), scale to LambdaMART | Pointwise is sufficient for MVP; listwise gives ~2–5% NDCG lift once pipeline is mature. |
| **User features vs Privacy** | Use behavioral signals (orders, clicks), NOT demographic data | Behavioral data is more predictive and less privacy-sensitive. Don't use age/gender/ethnicity. |
| **Global model vs Per-market** | Global model with market/zone as features | Simpler to maintain. Local patterns captured via H3-level popularity features. |
| **Conversion vs Discovery** | Multi-objective: conversion primary, discovery secondary with guardrail | Pure conversion optimization leads to stale recommendations. Discovery guardrail ensures long-term engagement. |
| **Real-time vs Cached rankings** | Real-time with short-lived cache (2-min TTL) | Context matters (time of day changes fast), but repeat opens within minutes can use cache. |
| **Feature richness vs Compute cost** | Top 30 features capture ~90% of model performance | SHAP analysis identifies diminishing returns. Drop low-impact features if latency is a concern. |

---

## Step 16: Iterative Improvements

**Phase 1 (MVP):**
- Popularity-based baseline: rank categories by (zone, time_bucket) order volume.
- LightGBM with ~20 features: user-category affinity, category popularity, time, distance.
- Establish baseline CTR and conversion metrics.

**Phase 2 (Personalization):**
- Add user-category cross features (affinity, recency, CTR).
- Upgrade to LambdaMART (optimize NDCG directly).
- Position-bias correction with IPW training.
- Epsilon-greedy exploration (10% random slots).

**Phase 3 (Deep Model + Multi-Task):**
- MMOE architecture: jointly predict click and order.
- User and category embeddings (collaborative filtering).
- Composite ranking score: α * P(click) + β * P(order|click) * E[order_value].

**Phase 4 (Sequential + Contextual):**
- Transformer over user's recent order category sequence (predict next category).
- Weather and event features for contextual sensitivity.
- Contextual bandits (Thompson Sampling) for principled exploration-exploitation.
- Personalized diversity: some users want variety, others want their favorites — detect and adapt.

**Phase 5 (Advanced):**
- **Dynamic category creation:** ML suggests new categories based on emerging trends (e.g., "Korean Fried Chicken" splits off from "Korean").
- **Cross-surface learning:** User's Uber ride destinations inform Eats category preferences (going to a gym → "Healthy" boost).
- **Visual personalization:** Not just which categories, but which representative restaurant image to show on each tile (personalized thumbnail).
- **Real-time adaptation:** Update rankings within a session based on what the user has browsed (if they scrolled past "Indian" without tapping, de-rank it for next refresh).
- **Reinforcement learning:** Optimize long-term user engagement (not just single-session conversion) using off-policy RL.

---

## Summary Table

| Aspect | Details |
|--------|---------|
| **Problem Type** | Personalized ranking over fixed category catalog (~50–100 items) |
| **Input / Output** | Input: user ID, location (H3), time of day, context → Output: ranked list of ~50 categories, top 8–12 displayed |
| **Key Features** | User-category affinity (order/click frequency, recency), category popularity per zone/time, time-of-day, category availability, user embedding × category embedding, weather, dietary match |
| **Model Choice** | MVP: LightGBM (pointwise) → LambdaMART (listwise) → MMOE deep model (multi-task click + order) → Transformer (sequential) |
| **Serving Mode** | Real-time inference (~30ms total), all ~100 categories scored in single batch call, 2-min TTL cache for repeat loads |
| **Key Metrics (Offline)** | NDCG@8, HitRate@4, MRR, AUC, Category coverage |
| **Key Metrics (Online)** | Category tile CTR, category-to-order conversion, gross bookings, cuisine discovery rate, scroll depth |
| **Latency Requirement** | < 100ms total; feature fetch ~13ms, cross-feature compute ~3ms, model scoring ~10ms, post-processing ~4ms |
