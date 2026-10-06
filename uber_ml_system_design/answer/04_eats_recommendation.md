# Solution: Uber Eats Restaurant Recommendation System

## Step 0: Problem Clarification

**What are we predicting?** Given a user opening Uber Eats, we need to recommend a ranked list of restaurants they are most likely to order from.

**Key clarifying questions:**
- **Business goal:** Maximize order conversion rate and gross bookings while maintaining user satisfaction (repeat orders).
- **Users:** Eaters (consumers) browsing the Uber Eats app.
- **Scale:** Tens of millions of users, hundreds of thousands of restaurants, millions of orders/day globally.
- **Constraints:** Latency < 200ms end-to-end for the feed. Restaurants must be within deliverable radius. Must respect restaurant operating hours, menu availability, and delivery capacity.
- **Input:** User ID, location, time, device context, optional search query.
- **Output:** Ranked list of ~50–100 restaurants displayed in the home feed.
- **Success metrics (business):** Conversion rate (browse → order), gross bookings, average order value (AOV), user retention, restaurant partner satisfaction.
- **Success metrics (ML):** NDCG, MAP, AUC on click/order prediction.

---

## Step 1: Problem Formulation

This is a **Learning to Rank** problem with a multi-stage retrieval-and-ranking architecture.

- **Supervised learning** — trained on historical user-restaurant interactions (impressions, clicks, orders).
- **Pointwise formulation** for candidate scoring: predict P(order | user, restaurant, context). Can also use **listwise** loss (e.g., ListNet, LambdaMART) for the ranking stage.
- **Online inference** — recommendations must be generated in real time per request.
- **Multi-objective:** We care about click probability, order probability, and expected order value. The final ranking score can be a weighted combination: `score = w1 * P(click) + w2 * P(order) + w3 * E[order_value]`.

---

## Step 2: System Overview (High-Level Architecture)

```
User Request
     │
     ▼
┌──────────────┐
│  API Gateway  │
└──────┬───────┘
       ▼
┌──────────────────┐     ┌─────────────────┐
│ Candidate         │────▶│  Geo-Index       │
│ Generation (L1)   │     │  (H3 + PostGIS)  │
└──────┬───────────┘     └─────────────────┘
       ▼
┌──────────────────┐     ┌─────────────────┐
│  Ranking (L2)     │────▶│  Feature Store    │
│  (ML Model)       │     │  (Online)         │
└──────┬───────────┘     └─────────────────┘
       ▼
┌──────────────────┐
│  Re-Ranking (L3)  │  ← Business rules, diversity, ads
└──────┬───────────┘
       ▼
   Ranked Feed
```

**Components:**
- **Data Sources** → event logs, restaurant catalog, user profiles, external signals
- **Data Processing** → batch (Spark) + streaming (Kafka/Flink)
- **Feature Store** → offline (training) + online (serving)
- **Model Training Pipeline** → offline, daily/weekly retraining
- **Model Serving** → real-time microservice (L1 → L2 → L3 cascade)
- **Monitoring + Feedback Loop** → logging impressions, clicks, orders for continuous learning

---

## Step 3: Data Collection

**Data Sources:**

| Source | Examples |
|--------|----------|
| User data | Profile (dietary preferences, saved restaurants), order history, ratings, search history |
| Restaurant data | Cuisine type, menu items, price range, ratings, prep time, operating hours, promotions |
| Interaction data | Impressions, clicks, add-to-cart, orders, cancellations, reviews |
| Contextual data | Time of day, day of week, user GPS location, weather, local events |
| Delivery data | Estimated delivery time (ETA), delivery fee, driver availability in zone |
| External data | Weather API, local events calendar, holidays |

**Label Definition:**
- **Positive label:** User placed an order from the restaurant within the session.
- **Negative label:** Restaurant was impressed but not ordered from.
- **Delayed labels:** Orders may take minutes after impression. Use a 30-minute attribution window.
- **Implicit signals:** Clicks, time spent on restaurant page, add-to-cart as soft labels for click-prediction model.

**Logging:** Every impression (restaurant shown to user) must be logged with position, timestamp, and session ID for unbiased training.

---

## Step 4: Data Processing & Storage

**Batch Pipeline (daily):**
- Aggregate user-level features: order frequency, cuisine preference distribution, average spend, favorite restaurants.
- Aggregate restaurant-level features: average rating, order volume, cancellation rate, prep time stats.
- Join impression logs with order events to generate labeled training data.
- Tools: Spark on HDFS/S3, scheduled via Airflow.

**Streaming Pipeline (real-time):**
- Track real-time restaurant status: open/closed, menu availability, current prep time, surge in orders.
- Update user session features: recent searches, recent clicks within current session.
- Tools: Kafka → Flink → Online Feature Store.

**Data Quality:**
- Schema validation on event streams (e.g., Great Expectations).
- Deduplication of impression/click events.
- Handle missing values: impute restaurant ratings with cuisine-level averages; default new user features to population medians.

**Storage:**
- Raw events → Data Lake (S3/HDFS)
- Processed features → Feature Store (offline: Hive; online: Redis/DynamoDB)
- Training datasets → versioned in data warehouse

---

## Step 5: Feature Engineering

### User Features
- Order frequency (last 7d, 30d, 90d)
- Cuisine preference distribution (e.g., 40% Indian, 30% Mexican, 20% Italian, 10% other)
- Average order value
- Preferred price range
- Time-of-day ordering patterns
- Dietary tags (vegetarian, halal, etc.)
- Days since last order
- User embedding (learned from order history via collaborative filtering)

### Restaurant Features
- Cuisine type (one-hot or embedding)
- Average rating, number of ratings
- Price tier (1–4)
- Average prep time
- Popularity score (orders in last 24h)
- Promotion active (boolean + discount %)
- Menu diversity score
- Restaurant age on platform
- Restaurant embedding (learned from co-order patterns)

### Context Features
- Time of day (bucketed: breakfast/lunch/dinner/late-night)
- Day of week, is_weekend, is_holiday
- User current H3 hex (resolution 7–8)
- Weather (temperature, rain)
- Distance from user to restaurant (Haversine or road-network)
- Current estimated delivery time (from ETA model)
- Current delivery fee

### Cross Features
- User-restaurant affinity (has user ordered from this restaurant before? how many times?)
- User-cuisine match score (user's cuisine distribution × restaurant cuisine)
- User-price match (user's avg spend vs restaurant's avg price)
- Historical user rating for this restaurant

### Advanced Features
- **User embedding × Restaurant embedding** dot product (collaborative filtering signal)
- **Sequence features:** Last 5 restaurants ordered from (for sequential recommendation models)
- **H3-level demand signals:** What's trending in this hex cell right now

### Feature Store Design
- **Offline store:** Hive/S3 — used for training data generation. Features computed in batch.
- **Online store:** Redis/DynamoDB — sub-10ms lookups. User and restaurant features pre-materialized. Context features computed at request time.
- **Feature consistency:** Same feature transformation code shared between batch and online pipelines to prevent train-serve skew.

---

## Step 6: Model Selection

### Multi-Stage Approach

**Stage 1 — Candidate Generation (L1):**
- Retrieve ~500 restaurants from ~10K+ within delivery radius.
- Methods:
  - **Geo-filtering:** H3 hexagonal index to find restaurants within deliverable range.
  - **Two-tower model:** User tower (user features → user embedding) and restaurant tower (restaurant features → restaurant embedding). Precompute restaurant embeddings, use ANN (FAISS/ScaNN) for fast retrieval.
  - **Popularity-based retrieval:** Top restaurants by recent order volume in user's zone.
  - **Collaborative filtering retrieval:** Restaurants ordered by similar users.
- Merge candidates from multiple retrieval channels and deduplicate.

**Stage 2 — Ranking (L2):**
- Score each candidate with a more powerful model.
- **Start simple:** LambdaMART (XGBoost with ranking loss) — fast, interpretable, strong baseline.
- **Scale to:** Deep ranking model (Wide & Deep or DCN-v2). Wide component captures memorization (user × restaurant interactions), deep component captures generalization.
- Input: All features from Section 5 concatenated.
- Output: P(order | user, restaurant, context).

**Stage 3 — Re-Ranking (L3):**
- Apply business rules and diversity constraints:
  - Boost promoted restaurants (ads revenue).
  - Ensure cuisine diversity in top-10 (don't show 10 pizza places).
  - Penalize restaurants with very long current ETAs.
  - Apply fairness: ensure new restaurants get exposure (exploration).
  - Filter closed restaurants, sold-out items.

**Why this progression:**
- L1 is optimized for **recall** (don't miss good candidates) with low latency (~10ms for ANN lookup).
- L2 is optimized for **precision** (rank the best ones highest) with moderate latency (~50ms).
- L3 handles **business logic** that ML shouldn't bake in directly.

---

## Step 7: Training Pipeline

**Dataset Creation:**
- Join impression logs with order labels (30-min attribution window).
- Each sample: (user_features, restaurant_features, context_features, label ∈ {0,1}).
- Typical dataset: hundreds of millions of samples per week.

**Train/Validation/Test Split:**
- **Time-based split** (not random): Train on weeks 1–4, validate on week 5, test on week 6. Prevents data leakage.

**Class Imbalance:**
- Orders are ~2–5% of impressions → highly imbalanced.
- Handle via: negative downsampling (keep 10–20% of negatives), calibrate predictions post-training.

**Training Schedule:**
- L2 ranking model: retrain daily with last 14 days of data.
- Two-tower model: retrain weekly (embeddings are more stable).

**Distributed Training:**
- Use parameter servers or AllReduce (Horovod) for deep models.
- XGBoost/LightGBM: distributed mode on Spark.

**Experiment Tracking:**
- MLflow or internal equivalent for tracking hyperparameters, metrics, model artifacts.
- Data versioning: snapshot training data with each model version.

---

## Step 8: Evaluation Metrics

### Offline Metrics
| Metric | Purpose |
|--------|---------|
| **NDCG@10, NDCG@25** | Primary ranking quality metric — are ordered restaurants ranked high? |
| **MAP** | Mean average precision across sessions |
| **AUC-ROC** | Discrimination ability of order prediction |
| **Calibration** | Is P(order) = 0.05 actually resulting in 5% orders? |
| **HitRate@K** | Is the restaurant user eventually ordered from in top-K? |

### Online Metrics
| Metric | Purpose |
|--------|---------|
| **Conversion rate** | % sessions → order (primary) |
| **Gross bookings** | Total revenue (primary) |
| **CTR** | Click-through rate on restaurants |
| **Average order value** | Revenue per order |
| **Time to order** | How quickly users find what they want |
| **User retention** | 7-day, 30-day return rate |
| **Restaurant coverage** | % of restaurants receiving orders (health of marketplace) |

### Guardrail Metrics
- Latency p50, p95, p99
- Cancellation rate (don't optimize for orders that get cancelled)
- Customer support tickets related to recommendations

---

## Step 9: Model Serving

### Real-Time Inference (Primary)
This is a **real-time serving** system — every app open generates a recommendation request.

**Request Flow (< 200ms total):**
1. **Geo-filter + L1 retrieval** (~20ms): H3 index lookup + ANN search → ~500 candidates.
2. **Feature fetch** (~15ms): Batch fetch user features + restaurant features from online feature store (Redis). Context features computed inline.
3. **L2 scoring** (~30ms): Score 500 candidates through ranking model. Batch inference for efficiency.
4. **L3 re-ranking** (~5ms): Apply business rules, diversity.
5. **Response assembly** (~10ms): Construct response with restaurant metadata.

**Infrastructure:**
- Model served via gRPC microservice (TensorFlow Serving / Triton for deep models, custom service for tree models).
- Online feature store: Redis cluster with read replicas.
- Model cached in memory on serving nodes.

### Batch Pre-computation (Supplementary)
- Pre-compute user embeddings daily (batch).
- Pre-compute restaurant embeddings and index them in ANN (FAISS) — updated hourly.
- Pre-compute restaurant popularity scores per H3 zone per time bucket.

### Optimization
- **Model quantization:** FP32 → FP16 for deep models (~2x speedup).
- **Model distillation:** Train a smaller student model from the deep ranking teacher for serving.
- **Batched inference:** Score all 500 candidates in a single forward pass, not 500 individual calls.

---

## Step 10: Scaling the System

- **QPS:** Millions of recommendation requests per day, peak ~50K+ QPS during meal times.
- **Horizontal scaling:** Stateless model serving pods, auto-scaled based on QPS.
- **Load balancing:** Round-robin across serving replicas with health checks.
- **Caching:**
  - Cache restaurant features (change infrequently) with TTL = 5 min.
  - Cache user features with TTL = 1 min.
  - Do NOT cache final rankings (highly context-dependent).
- **ANN index:** Sharded FAISS index across multiple nodes for two-tower retrieval. Rebuild hourly.
- **Geo-sharding:** Partition restaurant index by city/region to reduce search space.
- **Feature computation cost:** Pre-compute expensive features (e.g., user-restaurant affinity) offline; serve from cache.

---

## Step 11: Monitoring & Observability

### Data Monitoring
- **Feature drift:** Monitor distribution of key features (e.g., avg order value, restaurant popularity) daily. Alert on KL-divergence > threshold.
- **Label distribution:** Track order rate per impression. Sudden drops may indicate logging bugs.
- **Data freshness:** Alert if feature store hasn't been updated within SLA.

### Model Monitoring
- **Prediction distribution:** Monitor mean and variance of P(order) scores. Drift signals model staleness.
- **Online-offline metric gap:** Compare offline NDCG with online conversion. Large gaps indicate train-serve skew.
- **Segment-level tracking:** Monitor metrics for new users, new restaurants, different cities separately.

### System Monitoring
- Latency: p50, p95, p99 per stage (L1, feature fetch, L2, L3).
- Error rate: model serving failures, feature store timeouts.
- Throughput: requests per second per pod.
- Dashboards: Grafana/Datadog with real-time alerts.

---

## Step 12: Feedback Loop

**Continuous Learning Pipeline:**
1. Every recommendation session is logged: (user, [restaurants shown], positions, clicks, orders, timestamps).
2. Daily ETL joins impressions with outcomes to generate fresh training data.
3. Model retrained daily on a rolling 14-day window.
4. New model evaluated offline → shadow mode → canary → full rollout.

**Avoiding Feedback Loops / Bias:**
- **Position bias:** Restaurants shown higher get more clicks regardless of quality. Mitigate with:
  - Inverse propensity weighting (IPW) in training loss.
  - Position as a feature during training, removed at serving.
- **Popularity bias:** Popular restaurants get more impressions → more orders → ranked higher. Mitigate with:
  - Exploration budget: randomly boost 5–10% of lesser-known restaurants.
  - Explicitly track restaurant coverage as a metric.
- **Selection bias:** We only observe outcomes for shown restaurants. Use causal inference techniques or randomized exploration for unbiased evaluation.

---

## Step 13: Experimentation (A/B Testing)

**Experiment Setup:**
- Randomize at the **user level** (not session level) to avoid inconsistent experience.
- Control: current production model. Treatment: new model variant.
- Run for 1–2 weeks minimum to capture weekly seasonality.

**Primary Metrics:** Conversion rate, gross bookings.
**Guardrails:** Latency, cancellation rate, customer support tickets.

**Challenges & Solutions:**
- **Network effects:** One user's order affects restaurant prep time for others. Use **geo-based splitting** (different cities for control vs treatment) or **time-based switchback** experiments for supply-side effects.
- **Novelty effects:** Users may initially engage more with any change. Measure long-term retention (2+ weeks).
- **Multiple comparisons:** Use Bonferroni correction or false discovery rate control when testing multiple metrics.

**Interleaving Experiments:**
- For faster signal, interleave control and treatment rankings in the same feed and measure which model's recommendations get more orders (Team Draft interleaving).

---

## Step 14: Failure Modes & Edge Cases

| Failure Mode | Mitigation |
|-------------|------------|
| **Cold-start users** (new to Uber Eats) | Use popularity-based recommendations + onboarding cuisine preferences. Fall back to location + time-based trending restaurants. |
| **Cold-start restaurants** (new on platform) | Boost in exploration slots. Use content-based features (cuisine, price, menu) since no interaction data exists. |
| **All restaurants closed** (late night) | Show "opens at X" restaurants, pre-order options, or 24h convenience stores. |
| **Model serving failure** | Fallback to a cached popularity-based ranking per H3 zone + time bucket. Circuit breaker pattern. |
| **Feature store timeout** | Serve with degraded features (context-only features computed inline). Pre-define feature importance tiers. |
| **Stale features** | TTL-based invalidation. Monitoring alerts on feature freshness. |
| **Data leakage** | Strict time-based train/test splits. Never use future information (e.g., "this restaurant will run a promo tomorrow"). |
| **Adversarial behavior** | Fake reviews/ratings inflation → feed into fraud detection pipeline. Don't solely rely on ratings as features. |
| **Sparse data in new cities** | Transfer learning from similar cities. Lean on content-based features until enough interaction data accumulates. |

---

## Step 15: Trade-offs Discussion

| Trade-off | Decision | Rationale |
|-----------|----------|-----------|
| **Accuracy vs Latency** | Cap L2 scoring at 500 candidates; use simpler model if latency budget exceeded | User experience degrades after 200ms; diminishing returns scoring beyond 500 |
| **Personalization vs Exploration** | 90% personalized, 10% exploration slots | Need to discover user preferences and give new restaurants a chance |
| **Batch vs Real-time features** | Hybrid — stable features batch, volatile features streaming | Balance freshness with compute cost |
| **Complex model vs Simple model** | Start with LambdaMART, graduate to deep model per city based on data volume | Tree models are faster to iterate; deep models need sufficient data |
| **Revenue optimization vs User satisfaction** | Multi-objective with guardrails on user metrics | Short-term revenue push can hurt long-term retention |
| **Feature richness vs Serving cost** | Tier features by importance; drop low-impact features if latency budgets tight | Top 20 features usually capture 80% of model performance |
| **Global model vs Per-city model** | Single global model with city/region as features | Easier to maintain; city-specific patterns captured by geo features and embeddings |

---

## Step 16: Iterative Improvements

**Phase 1 (MVP):**
- Geo-filtering + popularity-based ranking + simple LambdaMART with 20–30 features.
- Baseline conversion rate established.

**Phase 2 (Personalization):**
- Add user and restaurant embeddings (two-tower model for retrieval).
- Upgrade L2 to Wide & Deep model.
- Add collaborative filtering signals.

**Phase 3 (Context-Awareness):**
- Incorporate real-time signals: weather, events, restaurant busyness.
- Sequence-aware recommendations (RNN/Transformer on user's order history).
- Time-aware embeddings.

**Phase 4 (Advanced):**
- Multi-task learning: jointly predict click, order, rating, reorder.
- Reinforcement learning for long-term user engagement optimization (beyond single-session conversion).
- Contextual bandits for exploration-exploitation.
- Menu-level recommendations (recommend dishes, not just restaurants).
- Graph neural networks on user-restaurant-cuisine interaction graph.

**Phase 5 (Optimization):**
- Model distillation for faster serving.
- Personalized re-ranking with user-specific diversity preferences.
- Cross-platform signals (Uber rides → Eats recommendations: user just arrived at airport → suggest nearby delivery).

---

## Summary Table

| Aspect | Details |
|--------|---------|
| **Problem Type** | Learning to Rank (multi-stage: retrieval → ranking → re-ranking) |
| **Input / Output** | Input: user ID, location, time, context → Output: ranked list of ~50–100 restaurants |
| **Key Features** | User order history & embeddings, restaurant popularity & embeddings, cuisine match, distance, ETA, time-of-day, price match, weather |
| **Model Choice** | L1: Two-tower + ANN retrieval; L2: LambdaMART → Wide & Deep / DCN-v2; L3: Rule-based re-ranking |
| **Serving Mode** | Real-time inference (< 200ms end-to-end) with batch-precomputed embeddings |
| **Key Metrics (Offline)** | NDCG@10, NDCG@25, AUC, HitRate@K, Calibration |
| **Key Metrics (Online)** | Conversion rate, gross bookings, AOV, user retention, restaurant coverage |
| **Latency Requirement** | < 200ms total; L1 ~20ms, feature fetch ~15ms, L2 ~30ms, L3 ~5ms |
