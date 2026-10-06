# Solution: Dish Recommendation — Homepage Personalization & Push Notifications

---

## Step 0: Problem Clarification

**What are we solving?**
Two connected problems on Uber Eats:
1. **Homepage dish recommendation:** When a user opens the Uber Eats app, recommend specific dishes (not just restaurants) that they are most likely to order.
2. **Push notification personalization:** Use the same recommendation signal to send targeted push notifications (e.g., "Craving Pad Thai? Order from Thai Orchid 🍜") that drive re-engagement and conversion.

**Clarifying questions:**
- **What are we predicting?** The probability that a user will order a specific dish, given context (time, location, history).
- **Problem type?** Ranking / recommendation — rank candidate dishes by likelihood of order (conversion).
- **Business goal?** Increase order conversion rate (homepage), increase re-engagement and order rate (notifications), grow gross bookings and order frequency.
- **Users?** Uber Eats consumers — both active and lapsed users.
- **Constraints?**
  - Homepage: real-time, < 200ms latency. Must render personalized dish cards as soon as app opens.
  - Notifications: batch/near-real-time. Must respect notification frequency caps and user opt-in preferences.
  - Dishes must come from restaurants that can actually deliver to the user (geo-availability + restaurant open status).
- **Scale:** ~100M+ Uber Eats users globally, millions of dishes across hundreds of thousands of restaurants, ~10K–50K QPS for homepage, batch notification sends of 10M–50M per campaign.

**Input → Output:**
- Input: user ID, location, time, device context
- Output: ranked list of (dish, restaurant) pairs with predicted order probability

**Success metrics:**
- Business: order conversion rate, notification click-through rate (CTR), orders per user per week, gross bookings, user retention
- ML: AUC, NDCG@K, Precision@K, Recall@K

---

## Step 1: Problem Formulation

This is a **personalized recommendation and ranking** problem.

**Decomposition into stages:**
1. **Candidate Generation:** Retrieve a manageable set of candidate dishes (hundreds) from millions available, filtered by geo-availability and restaurant open status.
2. **Ranking:** Score each candidate dish for the user using a learned ranking model. Optimize for P(order | user, dish, context).
3. **Re-ranking / Business Logic:** Apply diversity rules, promotion boosts, freshness, and business constraints.

**Learning paradigm:**
- **Supervised learning** — train on historical (user, dish, context) → ordered (1) / not ordered (0) data
- **Pointwise** for candidate generation (binary classification), **listwise/pairwise** for ranking stage
- Offline training, online serving

**For notifications:**
- Additional model: P(engage | user, notification_content, time_sent) — predict whether the user will open the notification and place an order
- Layered on top of dish recommendation: pick the best dish to feature in the notification

---

## Step 2: System Overview (High-Level Architecture)

```
┌─────────────┐     ┌───────────────┐     ┌──────────────────┐
│ Event Stream │────▶│ Data Pipeline  │────▶│  Feature Store    │
│ (Kafka)      │     │ (Spark/Flink)  │     │ (Online+Offline)  │
└─────────────┘     └───────────────┘     └───────┬──────────┘
                                                   │
                    ┌──────────────────────────────┘
                    ▼
     ┌──────────────────────┐
     │ Candidate Generation  │ (Embedding retrieval / rule-based)
     │  Service              │
     └──────────┬───────────┘
                │ ~500 candidates
                ▼
     ┌──────────────────────┐
     │   Ranking Model       │ (DNN / GBDT)
     │   Service             │
     └──────────┬───────────┘
                │ top-K scored
                ▼
     ┌──────────────────────┐
     │  Re-ranking &         │ (diversity, promotions, business rules)
     │  Business Logic       │
     └──────────┬───────────┘
                │
       ┌────────┴────────┐
       ▼                 ▼
 ┌───────────┐   ┌────────────────┐
 │ Homepage  │   │ Notification   │
 │ API       │   │ Service (batch)│
 └───────────┘   └────────────────┘
       │                 │
       ▼                 ▼
 ┌───────────┐   ┌────────────────┐
 │ User App  │   │ Push / Email   │
 └───────────┘   └────────────────┘
       │                 │
       └────────┬────────┘
                ▼
     ┌──────────────────────┐
     │ Monitoring + Feedback │
     │ Loop                  │
     └──────────────────────┘
```

---

## Step 3: Data Collection

**Data sources:**

| Source | Examples |
|--------|----------|
| Order history | User × dish × restaurant × timestamp × order value × rating |
| Browse/click events | Dish impressions, clicks, add-to-cart, cart abandonment |
| User profiles | Dietary preferences, cuisine preferences (explicit or inferred), account age, order frequency |
| Restaurant/dish catalog | Dish name, description, category, cuisine, price, photo quality score, ratings, ingredients |
| Contextual data | Time of day, day of week, weather, user location, device type |
| Notification history | Past notifications sent, opened, clicked, converted, unsubscribed |
| External | Trending dishes, seasonal items, holidays, local events |

**Label generation:**
- **Homepage ranking:** Positive label = user ordered the dish; Negative = dish was shown but not ordered (impression-level). Use implicit feedback (orders, clicks, add-to-cart) as positive signals.
- **Notification:** Positive = user clicked notification AND placed an order within 2 hours. Negative = notification sent but no engagement.

**Delayed labels:** Orders are confirmed within minutes, but notification-to-order delay can be up to a few hours. Use a 2-hour attribution window.

**Data privacy:** Anonymize PII, comply with GDPR/CCPA for notification opt-in, respect user dietary disclosure preferences.

---

## Step 4: Data Processing & Storage

**Batch pipeline (Spark):**
- Daily aggregation of order histories, user-dish interaction matrices
- Feature computation: user-level stats (order frequency, avg spend, cuisine distribution), dish-level stats (popularity, rating, reorder rate)
- Training dataset generation with negative sampling

**Streaming pipeline (Flink/Kafka):**
- Real-time event tracking: app opens, dish views, clicks, add-to-cart
- Update user session features in online feature store
- Real-time restaurant availability (open/closed, menu changes, out-of-stock items)

**Storage:**
- Raw events → Data Lake (S3/HDFS)
- Processed features → Feature Store (offline: Hive; online: Redis/DynamoDB)
- Dish/restaurant catalog → Elasticsearch (for candidate retrieval) + Redis (for fast lookups)
- User-dish embeddings → Vector store (Milvus/Pinecone) for ANN retrieval

**Data quality:** Schema validation on catalog data, deduplication of click events, filter bot/test traffic, validate impression logging completeness.

---

## Step 5: Feature Engineering

### User Features

| Feature | Description |
|---------|-------------|
| Order history embedding | Dense vector from user's past ordered dishes |
| Cuisine preference distribution | % of orders per cuisine (Indian, Thai, Mexican…) |
| Price sensitivity | Average order value, price range preference |
| Order frequency | Orders per week, days since last order |
| Time-of-day pattern | Breakfast/lunch/dinner ordering distribution |
| Dietary signals | Vegetarian, vegan, gluten-free (inferred from past orders) |
| Reorder rate | Fraction of orders that are repeat dishes |

### Dish/Item Features

| Feature | Description |
|---------|-------------|
| Dish embedding | Dense vector from dish name + description (NLP) + image (CNN) |
| Popularity score | Order count, trending score (recent velocity) |
| Average rating | Star rating, sentiment from reviews |
| Price | Absolute price + relative to category average |
| Photo quality score | CNN-based image quality assessment |
| Category/cuisine | One-hot or embedding of cuisine type |
| Reorder rate | % of customers who reorder this dish |

### Context Features

| Feature | Description |
|---------|-------------|
| Time of day | Meal period (breakfast/lunch/dinner/late-night), sin/cos encoding |
| Day of week | Weekday vs weekend |
| Weather | Temperature, rain (rainy days → more delivery orders) |
| User location | H3 hex, distance to restaurant |
| Device type | iOS/Android, screen size |

### Cross Features

| Feature | Description |
|---------|-------------|
| User-cuisine affinity | User's historical order rate for this dish's cuisine |
| User-price match | How close is dish price to user's typical spending |
| User-restaurant history | Has user ordered from this restaurant before? How many times? |
| Dish-time relevance | Is this a breakfast item at breakfast time? |

### Notification-Specific Features

| Feature | Description |
|---------|-------------|
| Hours since last notification | Avoid notification fatigue |
| Historical notification CTR | User's past engagement with notifications |
| Optimal send time | User's typical app-open / order times |
| Days since last order | Re-engagement urgency |

**Feature Store:**
- Offline: user embeddings, dish embeddings, aggregated stats (refreshed daily)
- Online: real-time session context, restaurant availability, user's recent browsing (refreshed per request)

**Train-serve consistency:** Use the log-and-wait pattern — features computed at serving time are logged and later joined with labels for training. This eliminates train-serve skew.

---

## Step 6: Model Selection

### Candidate Generation

**Start simple:**
- **Popularity-based:** Top dishes in user's area, filtered by cuisine preference
- **Collaborative filtering:** User-dish interaction matrix → ALS / matrix factorization

**Scale up:**
- **Two-tower model:** User tower (user features → user embedding) + Dish tower (dish features → dish embedding). Retrieve top-K by approximate nearest neighbor (ANN) search on dot product of embeddings.
- Trained on (user, ordered_dish) positive pairs with in-batch negatives
- **Why two-tower?** Enables pre-computation of dish embeddings and fast ANN retrieval at serving time (~10ms for millions of dishes)

### Ranking Model

**Start simple:**
- **LightGBM / XGBoost:** Pointwise binary classification on (user, dish, context) → P(order)
- Fast to iterate, interpretable (SHAP values), strong baseline

**Scale up:**
- **Deep ranking model (DNN):** Wide & Deep or DCN (Deep & Cross Network)
  - Wide component: memorizes specific user-dish interactions
  - Deep component: generalizes via learned feature interactions
- **Multi-task learning:** Jointly predict P(click), P(add-to-cart), P(order) with shared bottom layers. Final score = weighted combination.
- **Why multi-task?** Order events are sparse; click/add-to-cart signals are denser and help learn better representations.

### Notification Model

- **Logistic regression or LightGBM:** P(open_and_order | user, dish, send_time, context)
- **Send-time optimization:** Small model or heuristic to pick optimal notification send time per user (based on historical app-open patterns)

**Justification:** Start with collaborative filtering + LightGBM for fast MVP. Migrate to two-tower + Deep ranking for production quality. Multi-task learning addresses label sparsity.

---

## Step 7: Training Pipeline

**Dataset creation:**
- Positive samples: (user, dish, context) where user ordered the dish
- Negative sampling: random dishes from the same area that were available but not ordered. Use impression logs where possible (more realistic negatives).
- Sample ratio: ~1:10 to 1:20 positive:negative

**Train/val/test split:**
- Temporal split: train on weeks 1–6, validate on week 7, test on week 8. Never random split (data leakage via time).

**Class imbalance:**
- Order rate is low (~1–3% of impressions). Use focal loss or weighted cross-entropy. Calibrate predicted probabilities post-training.

**Training schedule:**
- Ranking model: retrained daily with the latest 8 weeks of data
- Embeddings (two-tower): retrained weekly (more stable)
- Notification model: retrained weekly

**Infrastructure:**
- Distributed training on GPU cluster for DNN models
- Experiment tracking: MLflow with model registry
- Hyperparameter tuning: Bayesian optimization (Optuna)
- Data + model versioning for reproducibility

---

## Step 8: Evaluation Metrics

### Offline Metrics

| Metric | Purpose |
|--------|---------|
| AUC-ROC | Overall ranking quality |
| NDCG@10 | Quality of top-10 dish recommendations |
| Precision@5 | Are top-5 dishes relevant? |
| Recall@50 (candidate gen) | Does candidate set include dishes user would order? |
| Log loss | Calibration of predicted probabilities |
| Hit Rate@K | % of sessions where ordered dish appears in top-K |

### Online Metrics

| Metric | Purpose |
|--------|---------|
| Order conversion rate | % of homepage sessions → order (primary) |
| Notification CTR | % of notifications clicked |
| Notification-to-order rate | % of notifications → order within 2h |
| Orders per user per week | Engagement / frequency |
| Gross bookings | Revenue impact |
| Average order value | Basket size impact |
| User retention (D7, D30) | Long-term engagement |
| Notification unsubscribe rate | Guardrail — must not increase |

**Offline ≠ Online:** A model with higher NDCG may not lift conversion if it over-indexes on popular items. Online A/B tests are the ground truth.

---

## Step 9: Model Serving (CRITICAL)

### Homepage — Real-Time Serving (< 200ms end-to-end)

**Request flow:**
1. User opens app → API call with (user_id, location, timestamp)
2. **Geo-filter:** Get restaurants delivering to user's location that are currently open (~100–500 restaurants)
3. **Candidate generation (~20ms):**
   - Fetch user embedding from cache
   - ANN lookup against dish embedding index → top 500 candidate dishes
   - Merge with popularity-based and trending candidates
4. **Feature assembly (~30ms):**
   - Fetch user features from online feature store (Redis)
   - Fetch dish/restaurant features (Redis)
   - Compute cross features
5. **Ranking (~50ms):**
   - Score 500 candidates through ranking model (batched GPU inference or optimized CPU)
6. **Re-ranking (~10ms):**
   - Apply diversity (don't show 5 pizzas), promotion boosts, new restaurant exploration
   - Enforce business rules (sponsored placements, minimum rating threshold)
7. **Return top 20–30 dishes** with restaurant info, images, prices

**Latency budget:** 20 + 30 + 50 + 10 = ~110ms model path + ~50ms network = ~160ms total

### Notifications — Batch + Near-Real-Time

**Batch pipeline (daily):**
1. For each eligible user (opted-in, not recently notified, days since last order > threshold):
   - Run candidate generation + ranking → pick top-1 dish
   - Score P(engage | user, dish, send_time) for candidate send times
   - Select optimal (dish, send_time) pair
2. Queue notifications in notification service with scheduled delivery time

**Near-real-time triggers:**
- User browses but doesn't order (cart abandonment) → send notification within 1–2 hours featuring abandoned dish
- Restaurant near user starts a promotion → trigger deal-based notification

**Serving infrastructure:**
- Ranking model: TensorFlow Serving / ONNX Runtime behind gRPC
- Candidate ANN index: Milvus / FAISS, updated daily
- Feature store: Redis cluster with read replicas
- Notification service: internal queue with rate limiting and frequency capping

---

## Step 10: Scaling the System

- **Geo-sharding:** Partition by city/region. Each region has its own dish catalog index and restaurant availability data.
- **QPS handling:** Homepage API ~10K–50K QPS globally. Stateless API servers behind load balancer, horizontally scaled.
- **ANN index:** FAISS with IVF-PQ for millions of dish embeddings. Sub-10ms retrieval. Index rebuilt daily, loaded in-memory.
- **Model serving:** Batch multiple user requests through the ranking model. GPU inference servers with auto-scaling based on QPS.
- **Caching:**
  - User embeddings: cached in Redis (updated daily)
  - Dish features: cached per restaurant (invalidated on menu update)
  - Popular dish lists: cached per H3 hex per time-of-day (5-min TTL)
- **Notification batching:** Stagger sends across time zones and optimal windows. Rate-limit to ~1M sends/hour to avoid overwhelming downstream systems.
- **Model optimization:** Quantize ranking model (FP16), use ONNX Runtime for CPU inference. Consider model distillation if latency is tight.

---

## Step 11: Monitoring & Observability

**Data monitoring:**
- Feature distribution drift (e.g., average order value shifting, new cuisine categories appearing)
- Impression logging completeness (are all shown dishes being logged?)
- Catalog freshness (are menu updates propagating?)

**Model monitoring:**
- Predicted score distribution per day (detect shift in model confidence)
- AUC on sliding window of recent data
- Calibration plot: predicted P(order) vs actual order rate
- Per-cuisine and per-price-segment performance breakdown

**System monitoring:**
- API latency: p50 < 100ms, p95 < 200ms, p99 < 300ms
- ANN retrieval latency
- Feature store read latency and hit rates
- Error rates, timeout rates, cache miss rates

**Notification monitoring:**
- Delivery rate (push infra reliability)
- Open rate, CTR, conversion rate — by user segment and time-of-day
- Unsubscribe rate — critical guardrail (alert if >0.1% per campaign)
- Fatigue metrics: notification frequency vs engagement decay

**Alerting:** Automated alerts on latency SLA breaches, conversion rate drops > 5%, notification unsubscribe spikes.

---

## Step 12: Feedback Loop

**Closed loop:**
1. User sees recommended dishes → clicks / orders / ignores
2. All interactions logged with recommendation context (model version, position, features)
3. Labels generated: order = 1, impression-only = 0
4. Flows back to training dataset
5. Model retrained daily

**Notification feedback:**
1. Notification sent → opened → clicked → ordered (or not)
2. Attribution window: 2 hours post-notification
3. Feeds back into notification model training

**Continuous improvement:**
- Dish embeddings updated weekly to capture new menu items
- User embeddings refreshed daily to reflect latest orders
- Trending/popularity scores updated hourly

**Bias risks & mitigation:**
- **Popularity bias:** Popular dishes shown more → get more orders → become more popular. Mitigation: add exploration slots (10–15% of recommendations are exploration candidates using Thompson Sampling).
- **Position bias:** Top-ranked dishes get more clicks regardless of relevance. Mitigation: use position-debiased training (inverse propensity weighting by position) or unbiased learning-to-rank.
- **Notification selection bias:** We only observe outcomes for notified users. Use causal methods (uplift modeling) to estimate incremental effect of notification.

---

## Step 13: Experimentation (A/B Testing)

**Homepage recommendation:**
- Standard user-level A/B test (random 50/50 split)
- Primary metric: order conversion rate
- Secondary: NDCG (measured via engagement proxy), orders per user, gross bookings
- Guardrails: app load time (must not regress), crash rate
- Duration: 2 weeks minimum to capture weekly seasonality

**Notification experiments:**
- User-level randomization for notification content (which dish to feature)
- Holdout group (no notification) to measure incremental lift
- Factorial design: test content × send-time × frequency independently

**Challenges:**
- **Novelty effect:** Users may click more on a new recommendation UI initially. Run experiment for 3+ weeks and check for decay.
- **Network effects:** Minimal for dish recommendation (unlike marketplace experiments). Standard user-level randomization is fine.
- **Multiple testing:** Running many experiments simultaneously — use Bonferroni correction or control FDR.

**Statistical rigor:**
- Use CUPED for variance reduction (covariate: user's historical order rate)
- Require 95% confidence and minimum detectable effect of 1% relative lift in conversion

---

## Step 14: Failure Modes & Edge Cases

| Failure Mode | Mitigation |
|-------------|------------|
| **Cold-start user (new user, no history)** | Fall back to popularity-based recommendations in user's area, filtered by time-of-day (breakfast items in morning). Ask dietary preferences during onboarding. |
| **Cold-start dish (new menu item)** | Use content-based features (dish name embedding, cuisine, price, photo) to place in embedding space. Boost new items slightly for exploration. |
| **Restaurant goes offline mid-session** | Real-time availability check before rendering. If restaurant closes after recommendation shown, handle gracefully in order flow. |
| **Dish out of stock** | Real-time menu sync via streaming pipeline. Filter unavailable dishes at serving time. |
| **Notification fatigue** | Strict frequency cap (max 1 push/day, 3/week). Monitor unsubscribe rate. Implement send-time optimization. |
| **Dietary mismatch** | Track inferred dietary constraints. Never recommend meat dishes to a user who has only ordered vegetarian. Build hard constraint filters. |
| **Data pipeline delay** | Feature store serves stale features. Set TTL on features. Degrade gracefully — popularity-based fallback if user features are stale. |
| **Model serving failure** | Circuit breaker pattern. Fall back to cached popular dishes per area + time. Shadow mode for new models before cutover. |
| **Spam/fake reviews inflating dish scores** | Anomaly detection on review patterns. Use review quality model to weight ratings. |

**Deployment safety:**
- Shadow mode: new model runs alongside production model, predictions logged but not served, for 1 week
- Canary release: serve new model to 5% of traffic, monitor metrics for 24h before full rollout

---

## Step 15: Trade-offs Discussion

| Trade-off | Analysis |
|-----------|----------|
| **Personalization vs Popularity** | Over-personalizing can create filter bubbles (user never discovers new cuisines). Mix 80% personalized + 20% exploration/trending. |
| **Accuracy vs Latency** | Deep ranking model is more accurate but slower. Use model distillation or limit candidate set size to stay within 200ms budget. |
| **Notification frequency vs Engagement** | More notifications → more orders short-term but higher unsubscribe rate long-term. Optimize for LTV, not single-order conversion. |
| **Recall vs Precision in candidates** | Wider candidate funnel (1000 dishes) → higher recall but more ranking compute. Narrower (200 dishes) → faster but may miss good candidates. Tune based on latency budget. |
| **Dish-level vs Restaurant-level recs** | Dish-level is more actionable ("try this Pad Thai") but harder (menu data quality issues). Restaurant-level is safer but less engaging. Use dish-level with restaurant as fallback when dish data is poor. |
| **Batch vs Real-time for notifications** | Batch is simpler and cost-efficient. Real-time enables event-triggered notifications (cart abandonment). Use both: batch for daily re-engagement, real-time for high-intent triggers. |
| **Simplicity vs Multi-task** | Single P(order) model is simpler but has sparse labels. Multi-task (click + cart + order) is more complex but learns better from denser signals. Worth the complexity in production. |
| **Explore vs Exploit** | Pure exploitation maximizes short-term conversion but causes stale recommendations. Thompson Sampling or ε-greedy exploration maintains long-term user engagement and discovers new dish preferences. |

---

## Step 16: Iterative Improvements

**Phase 1 (MVP):**
- Popularity-based dish recommendations per area + time-of-day
- Collaborative filtering for personalization
- Basic notification: "Order again from [last restaurant]?"

**Phase 2 (Personalized Ranking):**
- Two-tower candidate generation + LightGBM ranker
- Personalized notifications with dish image + name
- Send-time optimization

**Phase 3 (Deep Learning):**
- Deep ranking model (Wide & Deep / DCN)
- Multi-task learning (click + cart + order)
- Position debiasing in training
- Cart abandonment real-time notifications

**Phase 4 (Advanced Personalization):**
- Sequence-aware model: use Transformer over user's order history to capture temporal dish preferences (e.g., user orders salads on weekdays, pizza on weekends)
- Contextual bandits for exploration with Thompson Sampling
- Uplift modeling for notifications: only send if incremental lift is positive
- Cross-sell / complementary dish suggestions ("People who ordered X also added Y")
- Visual-aware ranking: leverage dish photo embeddings (CNN features) for users who respond to visual content
- Multi-objective optimization: balance conversion, order value, restaurant diversity, and user satisfaction

**Other improvements:**
- **Seasonal menu awareness:** Boost seasonal items (pumpkin spice in fall, cold drinks in summer)
- **Social signals:** "Popular near you," "Trending this week"
- **Health-conscious features:** Calorie estimates, healthy option badges
- **Group ordering support:** Recommend dishes that satisfy multiple dietary preferences
- **LLM-powered dish descriptions:** Generate personalized dish descriptions based on user preferences

---

## Summary Table

| Aspect | Details |
|--------|---------|
| **Problem Type** | Recommendation + Ranking (candidate generation → ranking → re-ranking) |
| **Input / Output** | Input: user ID, location, time, context → Output: ranked list of (dish, restaurant) pairs with P(order) |
| **Key Features** | User order history embedding, dish embedding, cuisine affinity, price sensitivity, time-of-day, dish popularity, photo quality, user-restaurant history |
| **Model Choice** | Two-tower (candidate gen) + LightGBM/Deep ranking (scoring) + multi-task learning; LR/LightGBM for notification engagement |
| **Serving Mode** | Homepage: real-time (< 200ms) with ANN retrieval + ranking. Notifications: batch (daily) + real-time triggers (cart abandonment) |
| **Key Metrics (Offline)** | AUC, NDCG@10, Precision@5, Recall@50 (candidate gen), log loss |
| **Key Metrics (Online)** | Order conversion rate, notification CTR, notification-to-order rate, orders/user/week, gross bookings, unsubscribe rate (guardrail) |
| **Latency Requirement** | Homepage: < 200ms end-to-end; Notifications: batch (no real-time constraint) |
