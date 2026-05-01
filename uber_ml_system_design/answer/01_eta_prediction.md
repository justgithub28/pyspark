# Solution: Design an ETA Prediction System for Uber Rides

## Step 0: Problem Clarification

Before designing, let's clarify the scope:

- **What are we predicting?** The estimated time of arrival (in minutes/seconds) from a rider's pickup location to their dropoff location, displayed *before* the trip starts and updated *during* the trip.
- **Problem type:** Regression (predicting a continuous value — travel time).
- **Business goal:** Accurate ETAs drive rider trust, enable surge pricing, power dispatch optimization, and set correct driver-rider expectations. Even a 1-minute improvement in ETA accuracy can significantly impact rider satisfaction and marketplace efficiency.
- **Users:** Riders (see ETA before booking), drivers (route guidance), internal systems (dispatch, pricing, logistics).
- **Constraints:**
  - **Latency:** < 100ms for real-time serving (ETA shown on app in search results).
  - **Scale:** Millions of ride requests per day across hundreds of cities; peak QPS can reach tens of thousands.
  - **Freshness:** Must account for real-time traffic, weather, and events.
- **Input:** Pickup location, dropoff location, time of request, route information.
- **Output:** Predicted travel time (seconds/minutes).
- **Success metrics:**
  - *ML:* MAE, MAPE, RMSE between predicted and actual trip duration.
  - *Business:* Rider satisfaction (NPS), booking conversion rate, reduction in rider complaints about inaccurate ETAs.

---

## Step 1: Problem Formulation

- **ML Problem Type:** Supervised regression — predict a continuous target (trip duration in seconds).
- **Learning paradigm:** Offline training with periodic retraining (daily or more frequent), with online feature updates for real-time context.
- **Label:** Actual trip duration (pickup timestamp to dropoff timestamp), available after trip completion (delayed label, but delay is short — typically minutes to an hour).
- **Decomposition strategy:** ETA can be decomposed into **segment-level predictions** aggregated over a route:
  - Route planning layer (graph-based shortest path) provides a sequence of road segments.
  - ML model predicts travel time per segment (or per route), adjusting for real-time conditions.
  - This decomposition allows the model to generalize across routes by learning segment-level patterns.

---

## Step 2: System Overview (High-Level Architecture)

```
[Rider App] --> [API Gateway] --> [ETA Service]
                                      |
                        +-------------+-------------+
                        |             |             |
                  [Routing Engine] [Feature Store] [ML Model Service]
                        |          (Online)         |
                  [Map Data /      |          [Model Registry]
                   Graph Engine]   |               |
                        +----------+----------+----+
                                   |
                          [Prediction Response]

Offline:
[Trip Logs] --> [Data Pipeline (Spark)] --> [Feature Engineering] --> [Training Pipeline]
                                                    |                        |
                                              [Feature Store           [Model Registry]
                                               (Offline)]
                                                    |
                                          [Monitoring & Evaluation Dashboard]
```

Key components: Routing engine (graph-based), feature store (online + offline), ML model service, training pipeline, monitoring system, feedback loop.

---

## Step 3: Data Collection

**Primary data sources:**

- **Historical trip data:** Pickup/dropoff coordinates, timestamps, actual duration, route taken (GPS traces), distance.
- **Road network / map data:** Road segments, speed limits, road types, number of lanes, intersections, turn restrictions.
- **Real-time traffic data:** Current speeds on road segments (from driver GPS pings aggregated in real time), congestion levels.
- **Contextual data:** Time of day, day of week, holidays, local events (concerts, sports), school schedules.
- **Weather data:** Rain, snow, visibility (from external weather APIs).
- **Supply-demand data:** Current rider demand and driver supply in the area (affects pickup time, indirectly correlates with congestion).

**Label generation:**

- Label = `dropoff_timestamp - pickup_timestamp` (actual trip duration).
- Filter out outliers: excessively long trips (rider stopped mid-trip), cancelled trips, GPS errors.
- Labels are available shortly after trip completion — low delay.

**Data privacy:** Aggregate GPS traces; do not store individual rider movement patterns beyond what's needed. Comply with GDPR/CCPA.

---

## Step 4: Data Processing & Storage

**Batch processing (daily):**

- Aggregate historical trips using **Spark** on the data lake (S3/HDFS).
- Compute segment-level historical travel times, time-of-day profiles, day-of-week patterns.
- Build training datasets by joining trip data with weather, events, and map features.

**Streaming (real-time):**

- **Kafka** ingests live GPS pings from drivers.
- **Flink** aggregates real-time segment speeds (rolling averages over last 5/15/30 minutes).
- Real-time traffic features are pushed to the **online feature store** (e.g., Redis/DynamoDB).

**Data quality:**

- Filter GPS noise (jumps, tunnels).
- Remove trips with implausible durations (< 30 seconds or > 6 hours for standard rides).
- Handle missing values: impute segment speeds from historical averages when real-time data is sparse.

**Storage:**

- Raw data: Data lake (S3/HDFS).
- Processed features: Feature store (offline: Hive/Parquet tables; online: Redis/DynamoDB).
- Model artifacts: Model registry (MLflow or internal equivalent).

---

## Step 5: Feature Engineering

### Route-level features:
- Total route distance (from routing engine)
- Number of road segments
- Number of turns, traffic signals, highway segments
- Route complexity score

### Segment-level features:
- Segment length, road type, speed limit, number of lanes
- Historical average speed on this segment (by hour-of-day, day-of-week)
- **Real-time speed** on this segment (from live GPS aggregation)
- Congestion ratio: real-time speed / free-flow speed

### Temporal features:
- Hour of day, day of week, is_weekend, is_holiday
- Minutes since midnight (cyclical encoding: sin/cos)
- Is rush hour (binary)
- Proximity to known events

### Weather features:
- Current precipitation, temperature, visibility
- Is_raining, is_snowing (binary)

### Geo-spatial features:
- Pickup/dropoff **H3 hexagon** indices (Uber's geo-indexing system) at multiple resolutions
- H3 hex embeddings learned from historical trip patterns
- Region-level average ETA error (captures systematic local biases)

### Supply-demand features:
- Current rider demand in pickup H3 hex
- Driver density in the area

### Cross features:
- Route distance x time_of_day
- Road type x weather condition
- H3 hex x hour_of_day

**Feature store:**
- **Offline store:** All features materialized for training (Hive/Parquet).
- **Online store:** Real-time traffic speeds, weather, supply-demand signals served from Redis with < 10ms latency.
- **Feature consistency:** Same feature computation logic for offline and online (shared feature definitions) to avoid train-serve skew.

---

## Step 6: Model Selection

**Start simple, then iterate:**

1. **Baseline:** Graph-based shortest path ETA (distance / historical average speed). No ML. Useful as a sanity check.
2. **V1 — Gradient Boosted Trees (XGBoost/LightGBM):**
   - Works well with tabular features.
   - Fast inference (< 5ms).
   - Highly interpretable (SHAP values).
   - Handles heterogeneous features naturally.
   - **This is the recommended production starting point.**
3. **V2 — Deep Learning (DNN with embeddings):**
   - Learn H3 hex embeddings, road segment embeddings.
   - Capture complex non-linear interactions.
   - Can incorporate sequence of segments (using an RNN/Transformer over the route).
   - Higher accuracy for complex routes, but higher latency and less interpretable.
4. **V3 — Ensemble / model cascading:**
   - Use GBT for simple routes (short, well-known), DNN for complex routes.
   - Blend predictions for best accuracy.

**Why GBT first:** At Uber's scale, serving latency matters. GBT models are compact, fast, and achieve strong results with well-engineered features. The deep model is a later iteration once the pipeline is mature.

---

## Step 7: Training Pipeline

- **Dataset:** Last 3-6 months of completed trips, sampled to balance across cities, times, and route complexities.
- **Split:** Time-based split (not random) — train on older data, validate on recent data. This simulates real-world deployment where we predict future trips.
  - Train: months 1-4, Validation: month 5, Test: month 6.
- **Class imbalance:** Not applicable (regression), but handle long-tail of trip durations — use weighted loss or separate models for short vs. long trips.
- **Hyperparameter tuning:** Bayesian optimization (Optuna) over learning rate, tree depth, number of estimators, regularization.
- **Training schedule:** Retrain daily to capture evolving traffic patterns and road changes.
- **Distributed training:** Use Spark-based distributed XGBoost for large datasets; PyTorch DDP for deep models.
- **Experiment tracking:** MLflow for tracking experiments, parameters, and metrics.
- **Versioning:** Version both data snapshots and model artifacts. Each model tagged with training data date range.

---

## Step 8: Evaluation Metrics

### Offline metrics:
- **MAE** (Mean Absolute Error): Primary metric — average error in seconds. Easy to interpret.
- **MAPE** (Mean Absolute Percentage Error): Relative error — important because a 2-min error on a 5-min trip is worse than on a 60-min trip.
- **RMSE:** Penalizes large errors more heavily.
- **P50/P90 absolute error:** Distribution of errors — ensure tail errors are bounded.
- **Segment-level error analysis:** Break down by city, time of day, route length, road type.

### Online metrics:
- **ETA accuracy:** % of trips where actual duration is within X% of predicted ETA.
- **Rider satisfaction:** NPS scores, complaint rates related to ETA.
- **Booking conversion rate:** Do more accurate ETAs lead to more ride bookings?
- **Driver idle time:** Better ETAs improve dispatch, reducing idle time.
- **Latency:** p50, p95, p99 of ETA service response time (target: p99 < 100ms).

### Offline != Online:
- A model can have low MAE offline but poor online experience due to feature freshness issues, traffic spikes, or serving bugs. A/B testing is essential.

---

## Step 9: Model Serving (CRITICAL)

**Serving mode: Real-time inference** (ETA must be computed per request).

**Request flow:**
1. Rider requests ETA for pickup → dropoff.
2. **Routing engine** computes optimal route (sequence of road segments).
3. **Feature service** fetches real-time features (traffic speeds, weather) from online feature store (Redis) and computes route-level features.
4. **Model service** runs inference on the feature vector → returns predicted ETA.
5. Response returned to rider in < 100ms end-to-end.

**Architecture:**
- Model served as a **gRPC microservice** behind a load balancer.
- Model loaded in memory (GBT model is small — a few hundred MB).
- Online feature store (Redis cluster) co-located in the same region for low-latency feature fetching.
- **Caching:** Cache ETAs for popular origin-destination pairs (same H3 hex pair + same time bucket) with short TTL (1-2 minutes).

**Fallback strategy:**
- If ML model times out or fails → fall back to **graph-based ETA** (distance / historical average speed). This is a deterministic, always-available baseline.
- Circuit breaker pattern: if model error rate exceeds threshold, automatically switch to fallback.

**Model optimization for production:**
- GBT: Use LightGBM's optimized C++ inference or compile to ONNX.
- DNN: Quantization (FP16/INT8), TensorRT optimization.
- Model distillation: Train a large ensemble offline, distill into a smaller model for serving.

---

## Step 10: Scaling the System

- **QPS:** Tens of thousands of ETA requests per second at peak.
- **Horizontal scaling:** Multiple replicas of the model service behind a load balancer. Stateless service — easy to scale.
- **Feature store scaling:** Redis cluster with read replicas; partition by geo region.
- **Routing engine:** Pre-compute road graphs per city; shard by city/region.
- **Caching:** Multi-level cache — local in-memory cache (per service instance) + distributed Redis cache.
- **Geographic sharding:** Deploy model instances per region (US, Europe, India, LATAM) to reduce cross-region latency.
- **Model sharding:** If using city-specific models, route requests to the appropriate model shard.
- **Auto-scaling:** Scale model service replicas based on QPS metrics (Kubernetes HPA).

---

## Step 11: Monitoring & Observability

**Data monitoring:**
- **Feature drift:** Monitor distributions of real-time features (traffic speeds, demand) — alert if they shift significantly from training distribution.
- **Data quality:** Automated checks on GPS data freshness and coverage. Alert if real-time traffic data goes stale for a region.

**Model monitoring:**
- **Prediction distribution:** Monitor mean and variance of predicted ETAs — sudden shifts indicate issues.
- **Online accuracy:** Continuously compare predicted vs. actual trip durations (with a lag). Track MAE, MAPE by city, time of day.
- **Concept drift:** If online MAE degrades beyond a threshold, trigger retraining or alert.

**System monitoring:**
- Latency: p50, p95, p99 per service component (routing, feature fetch, inference).
- Error rate, throughput, CPU/memory utilization.
- Feature store hit rate / miss rate.

**Dashboards & alerts:**
- Real-time dashboard showing ETA accuracy by city.
- Alerts on: accuracy degradation > X%, latency spike, feature staleness, model serving errors.

---

## Step 12: Feedback Loop

- **Short feedback cycle:** After each trip completes (minutes to an hour), the actual duration becomes available. This is logged and flows into the training data lake.
- **Continuous retraining:** Daily retraining on the latest data ensures the model adapts to changing traffic patterns, new roads, and seasonal shifts.
- **Online learning (advanced):** For rapidly changing conditions (e.g., sudden road closure), consider lightweight online updates to segment-level speed estimates (not the full model, but the real-time feature layer).
- **Avoiding feedback bias:** ETA predictions influence rider behavior (e.g., choosing a different route or cancelling). Log the *predicted* ETA alongside the *actual* duration to detect and correct for this bias. Use causal methods if needed.

---

## Step 13: Experimentation (A/B Testing)

- **Setup:** Randomize riders into control (old model) and treatment (new model) groups.
- **Metrics:** Track MAE, MAPE, booking conversion, rider NPS, complaint rate.
- **Statistical rigor:** Require statistical significance (p < 0.05) with sufficient sample size before rolling out.
- **Challenges:**
  - **Network effects:** ETA affects dispatch, which affects other riders. Use **geo-based split testing** (switchback experiments) — alternate between models across time windows or geographic regions to account for marketplace interference.
  - **Delayed feedback:** Trip duration is known only after trip ends, so metrics need a lag window.
- **Shadow mode:** Deploy new model in shadow mode first — serve old model's predictions to riders, but log new model's predictions for offline comparison. This validates the model without user impact.
- **Canary release:** Roll out to 1% → 5% → 25% → 100% of traffic, monitoring at each stage.

---

## Step 14: Failure Modes & Edge Cases

- **Cold start (new cities):** Limited historical data. Fall back to map-based ETA with speed limit assumptions. Gradually bootstrap as trip data accumulates. Transfer learning from similar cities.
- **Sparse real-time traffic data:** Late night, rural areas. Fall back to historical averages for those segments.
- **GPS errors / bad routes:** Routing engine returns an implausible route. Add sanity checks — if predicted ETA is < distance/max_speed or > distance/min_speed, flag and fall back.
- **Extreme weather / major events:** Model may not have seen similar conditions. Use weather features aggressively and consider a separate "extreme conditions" model or multiplier.
- **Road closures / construction:** Requires real-time map updates. Routing engine must integrate live road closure data.
- **Data leakage:** Ensure no future information leaks into training (e.g., using features computed after the trip started). Use strict time-based feature cutoffs.
- **Bias / fairness:** Check that ETA accuracy is consistent across neighborhoods (e.g., underserved areas should not have systematically worse predictions). Analyze by H3 hex and demographic proxies.

---

## Step 15: Trade-offs Discussion

| Trade-off | Option A | Option B | Recommendation |
|-----------|----------|----------|----------------|
| **Accuracy vs. Latency** | Complex DNN (higher accuracy) | GBT (fast inference) | Start with GBT; use DNN only if accuracy gain justifies latency cost |
| **Route-level vs. Segment-level model** | One prediction per route (simpler) | Predict per segment and sum (more granular) | Segment-level is more powerful but adds complexity; start route-level, iterate |
| **Global vs. City-specific models** | One global model (simpler, more data) | Per-city models (better local fit) | Global model with city/region features; city-specific only if accuracy demands it |
| **Retraining frequency** | Daily (fresh) | Weekly (cheaper) | Daily — traffic patterns change fast enough to justify the compute cost |
| **Feature richness vs. Serving cost** | Many real-time features (accurate) | Fewer features (cheaper, faster) | Start lean; add features with measured accuracy/latency trade-off |

---

## Step 16: Iterative Improvements

1. **Better features:** Add event calendars (concerts, sports), school schedules, construction data. Learn road segment embeddings from GPS traces.
2. **Better models:** Move from GBT to a graph neural network (GNN) that operates on the road network graph directly. Use attention mechanisms over route segments.
3. **Personalization:** Adjust ETA based on individual driver behavior (some drivers are faster/slower). Use driver-specific speed multipliers.
4. **Multi-modal ETA:** Separate models for different ride types (UberX, UberPool, UberXL) since pool rides have detour patterns.
5. **Uncertainty estimation:** Provide not just a point estimate but a confidence interval (e.g., "15-20 minutes"). Use quantile regression or ensemble variance.
6. **Exploration via bandits:** For routing, explore alternative routes to gather data on less-traveled segments, improving future ETA predictions.
7. **Real-time model updates:** Move toward online learning for segment-level speed models to react to sudden changes within minutes, not hours.

---

## Summary Table

| Aspect | Details |
|--------|---------|
| **Problem Type** | Supervised Regression |
| **Input / Output** | Pickup/dropoff locations, time, route, real-time context → Predicted trip duration (seconds) |
| **Key Features** | Route distance/segments, real-time traffic speeds, historical segment speeds, time-of-day, weather, H3 hex embeddings |
| **Model Choice** | V1: LightGBM/XGBoost; V2: DNN with segment embeddings; V3: Ensemble/cascade |
| **Serving Mode** | Real-time inference (gRPC microservice + online feature store) with graph-based fallback |
| **Key Metrics (Offline)** | MAE, MAPE, RMSE, P90 absolute error |
| **Key Metrics (Online)** | ETA accuracy %, booking conversion, rider NPS, complaint rate |
| **Latency Requirement** | p99 < 100ms end-to-end |
