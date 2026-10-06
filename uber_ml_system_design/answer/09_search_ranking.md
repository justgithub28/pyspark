# Solution: Uber Eats Search and Ranking for Restaurants and Stores

## Step 0: Problem Clarification

**What are we building?** When a user types a query in the Uber Eats search bar (e.g., "sushi", "McDonald's", "healthy lunch"), we need to return a ranked list of relevant restaurants and stores.

**Key clarifying questions & answers:**

- **What are we predicting?** Relevance and conversion probability — P(order | user, query, restaurant/store, context).
- **Problem type:** This is a **search ranking** problem — combining information retrieval (relevance) with personalized ranking (conversion likelihood).
- **Business goal:** Maximize search-to-order conversion while maintaining result relevance and user satisfaction.
- **Users:** Eaters searching for specific food, cuisines, restaurants, grocery items, or convenience store products.
- **Query types:** Navigational ("McDonald's"), categorical ("Thai food"), item-level ("pepperoni pizza"), exploratory ("cheap eats nearby").
- **Scale:** Hundreds of millions of searches/day. Hundreds of thousands of restaurants + stores per market. Latency < 150ms end-to-end.
- **Input:** Query string, user ID, location, time, device context.
- **Output:** Ranked list of restaurants/stores (top ~50 rendered, with pagination).
- **Key difference from home feed:** User has expressed explicit intent via a query — relevance to that intent is critical.

**Success Metrics:**
- **Business:** Search conversion rate, gross bookings from search, null-result rate, time-to-order.
- **ML:** NDCG@10, MRR, AUC on click/order prediction.

---

## Step 1: Problem Formulation

This is a **Learning to Rank** problem with a retrieval + ranking pipeline.

- **Supervised learning** trained on historical (query, user, restaurant, outcome) tuples.
- **Multi-stage pipeline:**
  - **Stage 1 (Retrieval):** Given a query, retrieve a candidate set of relevant restaurants/stores. This is an information retrieval problem.
  - **Stage 2 (Ranking):** Given candidates, rank by a combination of relevance and conversion probability. This is a ranking problem.
- **Pointwise formulation** for scoring: predict P(order | query, user, restaurant, context).
- **Listwise loss** (LambdaLoss, ApproxNDCG) can be used to directly optimize NDCG.
- **Multi-objective:** Relevance (does this match what the user searched for?) × Utility (will the user actually order?) × Business value (order value, promoted placement).
- **Online inference** — every keystroke or search submission triggers a ranking request.

---

## Step 2: System Overview (High-Level Architecture)

```
User Query ("sushi near me")
        │
        ▼
┌────────────────┐
│  Query          │ → spell correction, expansion, intent classification
│  Understanding  │
└───────┬────────┘
        ▼
┌────────────────┐     ┌──────────────────────┐
│  Retrieval (L0) │────▶│ Inverted Index        │
│  Candidate Gen  │     │ (Elasticsearch)       │
│                 │────▶│ Embedding ANN (FAISS) │
└───────┬────────┘     └──────────────────────┘
        │  ~500 candidates
        ▼
┌────────────────┐     ┌─────────────────┐
│  Ranking (L1)   │────▶│ Feature Store    │
│  ML Model       │     │ (Online)         │
└───────┬────────┘     └─────────────────┘
        │  ~50 scored
        ▼
┌────────────────┐
│  Re-Ranking     │  ← diversity, ads, business rules, freshness
│  (L2)           │
└───────┬────────┘
        ▼
   Search Results
```

**Key distinction from home feed recommendations:** Here we have a query understanding layer that must interpret user intent before retrieval.

---

## Step 3: Data Collection

**Data Sources:**

| Source | Examples |
|--------|----------|
| **Search logs** | Query text, impressions, clicks, add-to-cart, orders, position, timestamp |
| **User data** | Order history, cuisine preferences, dietary restrictions, saved restaurants, search history |
| **Restaurant/Store data** | Name, cuisine tags, menu items (names + descriptions), price range, ratings, prep time, operating hours |
| **Menu data** | Item names, descriptions, categories, prices, popularity, availability |
| **Contextual data** | User location, time of day, day of week, weather, device |
| **Delivery data** | ETA, delivery fee, driver availability in area |

**Label Definition:**
- **Strong positive:** User ordered from this restaurant after this search (label = 2).
- **Weak positive:** User clicked on the restaurant but didn't order (label = 1).
- **Negative:** Restaurant was impressed but not clicked (label = 0).
- **Attribution window:** 15 minutes from search to order.
- **Position bias handling:** Log position for every impression — critical for debiasing.

**Logging Requirements:**
- Every search request: query, user_id, location, timestamp, session_id.
- Every impression: restaurant_id, position, features used for scoring.
- Every interaction: click, add_to_cart, order, with timestamps.

---

## Step 4: Data Processing & Storage

**Batch Pipeline (daily/hourly):**
- Build labeled training data: join search logs → impression logs → order events.
- Compute aggregate features: query-restaurant CTR, restaurant popularity by time slot, user search patterns.
- Update restaurant and menu text indices (names, descriptions, tags).
- Tools: Spark, Airflow, Hive.

**Streaming Pipeline (real-time):**
- Restaurant availability updates (open/closed, menu item sold out).
- Real-time prep time and delivery ETA updates.
- Session-level signals (what the user has already seen/clicked in this session).
- Tools: Kafka → Flink → Online Feature Store (Redis).

**Search Index Updates:**
- Restaurant catalog changes (new restaurants, menu updates) indexed into Elasticsearch near-real-time.
- Embedding index (FAISS) rebuilt hourly or with incremental updates.

**Storage:**
- Raw logs → S3/HDFS Data Lake.
- Processed features → Offline Feature Store (Hive) + Online Feature Store (Redis/DynamoDB).
- Search index → Elasticsearch cluster.
- Embedding index → FAISS/ScaNN sharded service.

---

## Step 5: Feature Engineering

### Query Features
- Query length, number of tokens
- Query intent class (navigational, categorical, item-level, exploratory)
- Query embedding (from fine-tuned BERT/sentence-transformer)
- Is query a restaurant name? cuisine? specific dish?
- Spell-corrected query
- Query frequency (popular vs rare query)

### Restaurant/Store Features
- Name, cuisine tags (tokenized, embedded)
- Menu item names and descriptions (embedded)
- Average rating, number of ratings
- Price tier (1–4)
- Average prep time, current real-time prep time
- Popularity score (orders in last 24h, 7d)
- Operating hours, currently open
- Promotion active (boolean, discount %)
- Restaurant embedding (from collaborative filtering)
- Store type: restaurant vs grocery vs convenience

### Query-Restaurant Matching Features (CRITICAL)
- **Text match score:** BM25 score of query against restaurant name + cuisine tags + menu items
- **Semantic similarity:** Cosine similarity between query embedding and restaurant embedding
- **Historical query-restaurant CTR:** What fraction of users who searched this query clicked/ordered this restaurant
- **Menu item match:** Does any menu item name fuzzy-match the query?
- **Cuisine match:** Does the query map to a cuisine that this restaurant serves?

### User Features
- Past order history (cuisines, restaurants, price range)
- Search history (recent queries)
- User embedding
- User-query affinity (has user searched similar queries before?)
- Dietary preferences

### Context Features
- Time of day (breakfast/lunch/dinner/late-night)
- Day of week, is_weekend, is_holiday
- User location (H3 hex, resolution 7)
- Distance to restaurant
- Current ETA estimate
- Current delivery fee
- Weather conditions

### Cross Features
- User-restaurant affinity (order count, recency)
- User-cuisine match score
- Query-user relevance (user typically searches for this type of food at this time?)

### Feature Store Design
- **Offline:** Query-restaurant CTR aggregates, user-level aggregates → Hive, refreshed daily.
- **Online:** Restaurant availability, real-time ETA, session features → Redis, sub-10ms reads.
- **Train-serve consistency:** Shared feature transformation code; log features at serving time and replay for training to guarantee consistency.

---

## Step 6: Model Selection

### Query Understanding Layer (Pre-retrieval)
- **Spell correction:** Character-level edit distance + frequency-based candidates. Can use a seq2seq model for complex corrections.
- **Query intent classification:** Lightweight classifier (logistic regression or small BERT) → {navigational, cuisine, dish, exploratory}.
- **Query expansion:** Add synonyms (e.g., "sushi" → "Japanese", "rolls"). Use query-click graph mining to discover expansions.

### Stage 0 — Retrieval (L0)
Retrieve ~500 candidates from potentially 100K+ restaurants in the market.

**Multi-channel retrieval:**
1. **Lexical retrieval (Elasticsearch):** BM25 match against restaurant name, cuisine tags, menu item names. Handles exact-match and navigational queries well.
2. **Semantic retrieval (Two-Tower + ANN):** Query tower (query text → embedding) and restaurant tower (restaurant metadata → embedding). Precompute restaurant embeddings, use FAISS for ANN lookup. Handles intent-matching ("healthy lunch" → salad places) even without keyword overlap.
3. **Personalized retrieval:** User's frequently ordered/clicked restaurants filtered by query relevance. Captures "I always order sushi from this place."
4. **Popularity-based retrieval:** Top restaurants for this query in this H3 zone (precomputed from historical data).

Merge candidates from all channels, deduplicate, enforce geo-filter (deliverable radius) and availability (open now).

### Stage 1 — Ranking (L1)
Score ~500 candidates with a powerful model.

- **Start simple:** LambdaMART (XGBoost/LightGBM with LambdaRank loss).
  - Fast inference (~10ms for 500 candidates).
  - Highly interpretable (SHAP values for debugging).
  - Strong baseline that's hard to beat with small data.
  
- **Scale to:** Deep Cross Network v2 (DCN-v2) or a Transformer-based ranker.
  - Better at capturing complex feature interactions (query-restaurant-user).
  - Can consume raw text embeddings end-to-end.
  - Wide component for memorization (this user always orders from this restaurant when searching "pizza").

- **Loss function:** LambdaLoss (optimizes NDCG directly) or pointwise cross-entropy on order labels with graded relevance.

### Stage 2 — Re-Ranking (L2)
- Inject business rules: boost promoted restaurants (ads), ensure diversity (don't show 10 burger joints), penalize long ETAs.
- Apply fairness constraints: new restaurant exposure.
- Filter: remove closed restaurants, out-of-stock items (final safety check).

---

## Step 7: Training Pipeline

**Dataset Creation:**
- Each sample: (query, user_features, restaurant_features, match_features, context_features, label).
- Labels: order = 1.0, click-no-order = 0.3, impression-no-click = 0.0 (graded relevance).
- Dataset size: billions of samples per month.

**Train/Validation/Test Split:**
- **Time-based split:** Train on weeks 1–4, validate on week 5, test on week 6.
- Never leak future data into training.

**Class Imbalance:**
- Search → order conversion is ~3–8%. Significant imbalance.
- Negative downsampling (keep 20% of negatives) + recalibrate predictions.

**Training Schedule:**
- L1 ranking model: retrain daily on rolling 14-day window.
- Two-tower retrieval model: retrain weekly (embeddings need stability for ANN index).
- Query understanding models: retrain monthly (language patterns change slowly).

**Infrastructure:**
- Distributed training: XGBoost on Spark; deep models on GPU clusters with Horovod/DeepSpeed.
- Experiment tracking: MLflow — log hyperparameters, metrics, model artifacts per run.
- Data + model versioning: each model version tied to a data snapshot.

---

## Step 8: Evaluation Metrics

### Offline Metrics

| Metric | Purpose |
|--------|---------|
| **NDCG@5, NDCG@10** | Primary — are ordered restaurants ranked at the top? |
| **MRR** | How high is the first relevant (ordered) result? |
| **AUC-ROC** | Discrimination power for order prediction |
| **Precision@5** | Are the top-5 results all relevant? |
| **Null result rate** | % queries returning 0 results (should minimize) |
| **Query-level recall** | For known-item queries, is the target restaurant retrieved at all? |

### Online Metrics

| Metric | Purpose |
|--------|---------|
| **Search conversion rate** | % searches leading to an order (primary) |
| **Gross bookings from search** | Revenue driven by search (primary) |
| **Click-through rate** | % impressions clicked |
| **Time to first click** | How fast users find what they want |
| **Null result rate** | % queries with no results (critical UX metric) |
| **Reformulation rate** | % users who search again immediately (lower is better) |
| **User retention** | 7d/30d return rate for search users |

### Guardrail Metrics
- Latency: p50, p95, p99.
- Restaurant coverage from search (marketplace health).
- Cancellation rate on orders from search.

---

## Step 9: Model Serving

### Real-Time Inference (Primary Path)

Every search request triggers the full pipeline. **Total latency budget: < 150ms.**

**Request Flow:**

| Stage | Latency | Details |
|-------|---------|---------|
| Query understanding | ~10ms | Spell correction, intent classification, query embedding |
| Retrieval (L0) | ~20ms | Parallel: Elasticsearch BM25 + ANN lookup + personalized candidates |
| Feature fetch | ~15ms | Batch read from online feature store (Redis) |
| Ranking (L1) | ~30ms | Score 500 candidates in single batch forward pass |
| Re-ranking (L2) | ~5ms | Business rules, diversity |
| Response assembly | ~10ms | Attach restaurant metadata, images |
| **Total** | **~90ms** | Well within 150ms budget |

**Infrastructure:**
- Query understanding: lightweight gRPC service (CPU).
- Retrieval: Elasticsearch cluster (BM25) + FAISS service (ANN), called in parallel.
- Ranking model: served via TensorFlow Serving / Triton (GPU for deep models) or custom C++ service (tree models).
- Online feature store: Redis cluster with read replicas, batched multi-get for all 500 candidates.

### Pre-computation (Batch)
- Restaurant embeddings: computed daily, indexed in FAISS hourly.
- Query-restaurant CTR aggregates: computed daily in Spark.
- Popular restaurant lists per (H3 zone, time_bucket, query_cluster): computed daily, cached in Redis.

### Typeahead / Auto-suggest
- As user types, suggest query completions from a trie of popular queries.
- Can also show restaurant name suggestions (navigational shortcut).
- Served from a separate lightweight service with < 50ms latency.

---

## Step 10: Scaling the System

- **QPS:** Peak search QPS during meal times can exceed 100K. Must handle bursty traffic.
- **Elasticsearch scaling:** Shard index by city/region. Replicate for read throughput. Dedicated coordinating nodes.
- **FAISS scaling:** Shard embedding index across nodes by restaurant ID range. Each shard fits in GPU/CPU memory.
- **Model serving scaling:** Stateless pods, auto-scaled on CPU/GPU utilization. Pre-warm models on startup.
- **Caching strategy:**
  - Cache popular query results (e.g., "pizza" in NYC) with short TTL (2–3 min) and invalidate on restaurant status change.
  - Cache restaurant features (TTL = 5 min).
  - Do NOT cache personalized rankings — too user-specific.
- **Geo-sharding:** Index and serve per city/metro. Reduces candidate pool and latency.
- **Connection pooling:** Reuse connections to Elasticsearch, Redis, model serving to minimize overhead.

---

## Step 11: Monitoring & Observability

### Data Monitoring
- **Search log completeness:** Are all searches being logged? Alert on volume drops.
- **Feature drift:** Monitor distributions of key features (query-restaurant match score, CTR aggregates). KL-divergence alerts.
- **Index freshness:** Alert if Elasticsearch index or FAISS embeddings haven't updated within SLA.
- **Label pipeline health:** Monitor join rates between searches and orders. Drops indicate logging issues.

### Model Monitoring
- **Prediction score distribution:** Track mean/variance of ranking scores. Sudden shifts indicate data or model issues.
- **Per-query-type performance:** Monitor NDCG/conversion separately for navigational vs categorical vs dish queries.
- **Offline-online gap:** Weekly comparison of offline NDCG vs online search conversion. Growing gap signals train-serve skew.
- **Segment analysis:** Performance by city, time of day, new vs returning users.

### System Monitoring
- Per-stage latency: query understanding, retrieval, feature fetch, ranking, re-ranking.
- Error rates: model timeouts, feature store failures, Elasticsearch errors.
- Null result rate in real-time (operational metric).
- Dashboards: Grafana with real-time alerting via PagerDuty.

---

## Step 12: Feedback Loop

**Continuous Training:**
1. Every search session logged: (query, user, [restaurants shown], positions, clicks, orders).
2. Daily ETL generates fresh labeled training data.
3. Model retrained daily on rolling 14-day window.
4. Deployment: offline eval → shadow mode (1 day) → canary (5% traffic, 1 day) → full rollout.

**Bias Mitigation:**
- **Position bias:** Users click top results regardless of quality. Mitigation:
  - Log position for every impression.
  - Use Inverse Propensity Weighting (IPW) — weight samples inversely to their position's click propensity.
  - Include position as a training feature, exclude at serving time.
- **Presentation bias:** Restaurant with a better thumbnail gets more clicks irrespective of relevance. Control for visual features in training.
- **Popularity bias:** Popular restaurants dominate search → get more data → rank higher. Mitigation:
  - Exploration slots (5–10% of results randomized).
  - Track long-tail restaurant coverage.
- **Query-dependent feedback loops:** If "sushi" always returns the same top-3, we never learn about other sushi places. Periodic randomized exploration for popular queries.

---

## Step 13: Experimentation (A/B Testing)

**Experiment Design:**
- Randomize at **user level** — consistent experience across sessions.
- Control: current production model. Treatment: new model/feature/architecture.
- Duration: 2 weeks minimum (capture weekday + weekend patterns).

**Metrics Hierarchy:**
1. Primary: search conversion rate, gross bookings from search.
2. Secondary: CTR, reformulation rate, time-to-order.
3. Guardrails: latency p95, null result rate, cancellation rate.

**Challenges & Solutions:**
- **Network effects:** One user's order can increase a restaurant's prep time, affecting other users' experience. Use **switchback experiments** (alternate control/treatment in time windows) or **geo-based splits** for marketplace-level effects.
- **Query diversity:** Aggregate metrics can hide regressions on specific query types. Slice results by query intent (navigational, categorical, dish, exploratory) and check each.
- **Statistical power:** Search conversion rate is low (~5%). Need large sample sizes. Use variance reduction techniques (CUPED).

**Interleaving:**
- For faster signal detection, use **Team Draft interleaving**: merge control and treatment rankings, observe which model's results get more clicks/orders. 10x more sensitive than A/B for ranking.

---

## Step 14: Failure Modes & Edge Cases

| Failure Mode | Mitigation |
|-------------|------------|
| **Null results** ("açaí bowl" in a small market) | Query relaxation: broaden match (fuzzy, synonym expansion). Show "similar" results. Never return empty — show popular nearby alternatives with "Did you mean..." |
| **Misspelled queries** ("macdonalds") | Spell correction layer with edit-distance + learned corrections from query-click logs. |
| **Ambiguous queries** ("wings" = chicken wings or Buffalo Wild Wings?) | Return blended results: both restaurant matches and dish matches. Use click feedback to learn dominant intent. |
| **Cold-start users** | Default to relevance-weighted + popularity ranking. No personalization signals → lean on query-restaurant match features. |
| **Cold-start restaurants** | Content-based matching (cuisine tags, menu text). Boost in exploration slots. Transfer features from similar restaurants. |
| **Model serving failure** | Fallback to Elasticsearch BM25 ranking (text relevance only). Circuit breaker pattern: if model latency > 100ms, bypass ranking and serve retrieval order. |
| **Feature store timeout** | Serve with degraded feature set (only query-restaurant match features computable inline). Pre-define feature importance tiers. |
| **Adversarial: keyword stuffing** | Restaurants adding irrelevant keywords to menu items for visibility. Detect via click-through rate anomaly (high impressions, low clicks). Penalize in ranking. |
| **Stale index** | Alert on index age. Serve stale results with warning rather than fail. Automated index rebuild with rollback. |
| **Multi-language queries** | Language detection → route to language-specific index or cross-lingual embeddings (multilingual BERT). |

---

## Step 15: Trade-offs Discussion

| Trade-off | Decision | Rationale |
|-----------|----------|-----------|
| **Relevance vs Personalization** | 70% relevance, 30% personalization weight. For navigational queries, relevance dominates. For exploratory, personalization matters more. | Users searching "McDonald's" expect McDonald's #1 regardless of their history. But "dinner" should be personalized. |
| **Lexical vs Semantic retrieval** | Use both in parallel, merge candidates | Lexical catches exact matches ("Chipotle"). Semantic catches intent ("healthy quick lunch" → salad places). |
| **Accuracy vs Latency** | Cap candidates at 500; use tree model until deep model proves >2% NDCG lift | Diminishing returns beyond 500; deep model must justify its latency cost. |
| **Global vs Per-city model** | Single global model with city features | Simpler to maintain. City-specific patterns captured via H3 embeddings and city-level aggregates. |
| **Real-time vs Batch features** | Hybrid | Static features (restaurant metadata, user history) batch; volatile features (availability, ETA, session context) real-time. |
| **Caching vs Freshness** | Cache popular query results with 2-min TTL | "Pizza in NYC" is asked thousands of times; results are similar. But must invalidate on restaurant closure. |
| **Precision vs Recall in retrieval** | Optimize for recall at L0 (don't miss relevant restaurants), precision at L1 (rank the best ones high) | Missing a great restaurant at retrieval is unrecoverable. Ranking can fix order but not add candidates. |

---

## Step 16: Iterative Improvements

**Phase 1 (MVP):**
- Elasticsearch BM25 retrieval + simple LambdaMART ranker with 20 features (text match, distance, rating, popularity).
- Basic spell correction (edit distance).
- Establish baseline search conversion rate.

**Phase 2 (Semantic + Personalization):**
- Add two-tower semantic retrieval (query-restaurant embeddings via ANN).
- Add user features and user-restaurant cross features to the ranker.
- Query intent classifier to handle navigational vs categorical differently.
- Multi-channel retrieval merging.

**Phase 3 (Deep Ranking):**
- Upgrade L1 to DCN-v2 or Transformer ranker.
- End-to-end query/restaurant text encoding (no separate embedding step).
- Multi-task learning: jointly predict click + order + add-to-cart.
- Position-debiased training with IPW.

**Phase 4 (Advanced NLU):**
- Conversational/compositional queries: "spicy Thai food under $15 with fast delivery."
- Fine-tuned LLM for query understanding (intent + entity extraction + query rewriting).
- Attribute-level filtering integrated into the ranking (price, dietary, cuisine constraints parsed from query).

**Phase 5 (Optimization & Beyond):**
- Contextual bandits for exploration-exploitation in search results.
- Personalized query suggestions (predict what user wants to search before they type).
- Cross-surface learning: use home feed interactions to improve search ranking and vice versa.
- Menu-item-level search ranking (rank individual dishes, not just restaurants).
- Real-time model updates with online learning for trending queries (e.g., during a sporting event).

---

## Summary Table

| Aspect | Details |
|--------|---------|
| **Problem Type** | Learning to Rank (multi-stage: retrieval → ranking → re-ranking) with query understanding |
| **Input / Output** | Input: query string, user ID, location, time, context → Output: ranked list of ~50 restaurants/stores |
| **Key Features** | BM25 text match, semantic similarity (query-restaurant embeddings), query-restaurant historical CTR, distance, ETA, user-restaurant affinity, price match, ratings, popularity |
| **Model Choice** | Query understanding: BERT-based intent classifier; L0: Elasticsearch BM25 + Two-tower ANN; L1: LambdaMART → DCN-v2; L2: Rule-based re-ranking |
| **Serving Mode** | Real-time inference (< 150ms end-to-end) with batch-precomputed embeddings and cached popular query results |
| **Key Metrics (Offline)** | NDCG@5, NDCG@10, MRR, AUC, Null result rate |
| **Key Metrics (Online)** | Search conversion rate, gross bookings from search, CTR, reformulation rate, time-to-order |
| **Latency Requirement** | < 150ms total; query understanding ~10ms, retrieval ~20ms, feature fetch ~15ms, ranking ~30ms, re-ranking ~5ms |
