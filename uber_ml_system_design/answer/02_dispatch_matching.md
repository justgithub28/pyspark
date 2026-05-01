# Solution: Design a Real-Time Driver-Rider Dispatch and Matching System

## Step 0: Problem Clarification

Before designing, let's clarify the scope:

- **What are we building?** A system that, given a new ride request, selects the optimal driver to assign to that rider in real time. This is the core "matching" or "dispatch" engine powering a ride-hailing marketplace like Uber, Lyft, or Didi.
- **Problem type:** This is a combinatorial optimization problem informed by ML predictions. The ML component estimates the value/quality of each potential driver-rider pair, and the optimization layer selects the globally optimal set of assignments.
- **Business goal:** Maximize marketplace efficiency --- minimize rider wait times, maximize driver utilization, minimize total empty miles driven, and maximize overall trip completion rate. A 1% improvement in matching efficiency at Uber's scale can translate to millions of dollars in revenue and significantly better user experience.
- **Users:** Riders (expect fast pickup), drivers (expect steady income and fair assignments), the platform (revenue, operational efficiency).
- **Constraints:**
  - **Latency:** Matching decision must be made within 2-4 seconds of a ride request. The full dispatch cycle (request -> match -> driver notification -> acceptance) should complete in under 10-15 seconds.
  - **Scale:** Millions of active rides per day, hundreds of thousands of concurrent active drivers. Peak QPS for matching decisions can reach 10,000+ per second in a large city.
  - **Fairness:** Drivers should receive roughly equitable earnings over time. The system should not systematically disadvantage any group of riders or drivers.
  - **Dynamism:** The state of the world changes every second --- drivers move, new requests arrive, drivers go offline. Decisions must account for this non-stationarity.
- **Input:** Ride request (pickup location, dropoff location, ride type, timestamp, rider preferences) + available driver pool (locations, status, vehicle type, ratings, current trip state).
- **Output:** An assignment: which driver is dispatched to which rider. Possibly a batch of assignments if using batched matching.
- **Success metrics:**
  - *ML:* Prediction accuracy of match quality scores (ETA accuracy, trip completion probability, driver acceptance probability).
  - *Business:* Average rider wait time (pickup ETA), driver utilization rate, trip completion rate, driver acceptance rate, empty miles ratio, rider/driver satisfaction (NPS), revenue per available driver-hour.

---

## Step 1: ML Problem Formulation

### What is the ML task?

The dispatch system is **not** a single ML model --- it is an ML-informed optimization system with multiple ML components feeding into a combinatorial matching algorithm.

**Decomposition into ML sub-problems:**

1. **Driver Acceptance Probability Model:** Given a (driver, rider) pair, predict `P(driver accepts the dispatch request)`. This is a **binary classification** problem.
   - Why: If a driver is likely to decline, dispatching to them wastes time and degrades rider experience.

2. **ETA Prediction Model:** Given a driver's current location and the rider's pickup location, predict the time for the driver to reach the pickup point. This is a **regression** problem.
   - Why: Rider wait time is the single most important factor in rider satisfaction. (Covered in detail in the ETA design --- reused here.)

3. **Match Value / Utility Model:** Given a (driver, rider, context) tuple, predict a composite "match quality" score that captures expected value of this assignment. This can be formulated as a **regression** problem (predicting a utility score) or a **learning-to-rank** problem (ranking candidate drivers for a given rider).
   - Utility can be defined as a weighted combination of: pickup ETA, trip earnings, driver-rider compatibility, expected rider satisfaction, and platform-level externalities (e.g., supply repositioning value).

4. **Supply Forecasting Model (offline/near-real-time):** Predict future driver supply distribution across the city in the next 5-30 minutes. This is a **spatiotemporal forecasting** problem.
   - Why: The optimal match for *this* request depends on whether matching a nearby driver now will leave a supply gap for *future* requests in that area.

5. **Demand Forecasting Model (offline/near-real-time):** Predict incoming ride request volumes by area/time. This is also a **spatiotemporal forecasting** problem.
   - Why: Anticipating demand allows the system to "save" supply for high-demand areas rather than greedily assigning the nearest driver.

### Objective Function

The overarching optimization objective is to **maximize total marketplace utility over a time horizon**, not just the utility of each individual match in isolation. This is the key insight that separates Uber's dispatch from a naive "assign nearest driver" approach.

Formally, over a batch window of T seconds:

```
Maximize: SUM over all matches (rider_i, driver_j) of U(rider_i, driver_j)
Subject to:
  - Each rider is matched to at most one driver
  - Each driver is matched to at most one rider
  - Driver must be within a maximum radius of the rider
  - Vehicle type compatibility constraints
  - Driver acceptance probability >= threshold
```

Where `U(rider_i, driver_j)` is the predicted match utility score.

---

## Step 2: System Architecture (High-Level Design)

```
                              [Rider App]
                                  |
                            [API Gateway]
                                  |
                         [Ride Request Service]
                                  |
                    +-------------+-------------+
                    |                           |
              [Geospatial Index]       [Matching Engine]  <--- Core ML + Optimization
              (Driver Lookup)              |    |    |
                    |              +-------+    |    +--------+
                    |              |            |             |
                    |        [ML Scoring    [Supply/     [Optimization
                    |         Service]     Demand        Solver]
                    |            |        Forecaster]       |
                    |     +------+------+      |            |
                    |     |      |      |      |            |
                    |  [Accept [ETA   [Match   |            |
                    |   Prob   Model] Value    |            |
                    |   Model]        Model]   |            |
                    |                          |            |
                    +--------+---------+-------+            |
                             |                              |
                       [Feature Store]                      |
                       (Online: Redis)                      |
                             |                              |
                    [Dispatch Decision] <-------------------+
                             |
                    [Driver Notification Service]
                             |
                        [Driver App]

Offline Pipeline:
[Trip Logs + GPS] --> [Spark/Flink] --> [Feature Engineering] --> [Training Pipeline]
     |                                         |                        |
     |                                   [Feature Store          [Model Registry]
     |                                    (Offline)]                    |
     |                                         |               [Experiment Tracking]
     +-- [Supply/Demand Labels] ---------------+
```

### Key Components:

1. **Ride Request Service:** Receives and validates ride requests, triggers the matching pipeline.
2. **Geospatial Index (Supply Tracker):** Maintains a real-time spatial index of all available drivers. Uses geohash/H3 hexagons for efficient spatial queries. Updated every 1-4 seconds as drivers send GPS pings.
3. **ML Scoring Service:** Hosts the acceptance probability model, ETA model, and match value model. Scores all candidate (driver, rider) pairs.
4. **Supply/Demand Forecaster:** Near-real-time models predicting future supply and demand distributions. Feeds into the optimization solver to prevent myopic matching.
5. **Optimization Solver:** Takes ML scores and constraints, runs a bipartite matching algorithm (or its approximation) to produce globally optimal assignments.
6. **Dispatch Decision + Driver Notification:** Sends the dispatch to the selected driver, handles acceptance/rejection, and re-dispatches if needed.
7. **Feature Store:** Online (Redis) and offline (Hive/Parquet) stores for all features used by ML models.
8. **Training Pipeline:** Offline pipeline for model training, evaluation, and deployment.

---

## Step 3: Data Pipeline

### Data Sources

| Data Source | Type | Refresh Rate | Purpose |
|---|---|---|---|
| GPS pings from drivers | Streaming | Every 1-4 seconds | Driver location tracking, ETA, supply map |
| Ride requests | Streaming | Real-time | Demand signal, matching input |
| Trip completion logs | Batch/streaming | After trip ends | Labels for models (duration, earnings, ratings) |
| Driver acceptance/rejection logs | Streaming | Real-time | Labels for acceptance model |
| Driver profiles | Batch | Updated periodically | Vehicle type, rating, experience, shift patterns |
| Rider profiles | Batch | Updated periodically | Rider rating, trip frequency, preferences |
| Road network / map data | Batch | Weekly/monthly | Routing, ETA computation |
| Real-time traffic | Streaming | Every 1-5 minutes | ETA adjustment, congestion features |
| Weather data | Batch/streaming | Hourly | Contextual features |
| Surge pricing state | Streaming | Real-time | Affects match value, driver acceptance |
| Historical supply/demand | Batch | Daily | Training supply/demand forecasters |

### Pipeline Architecture

**Streaming pipeline (Apache Kafka + Flink):**
- GPS pings -> Kafka topic -> Flink job -> Update geospatial index (Redis) + compute real-time features (driver speed, heading, recent trip count)
- Ride requests -> Kafka topic -> Matching engine trigger
- Accept/reject events -> Kafka topic -> Real-time metrics + feature updates

**Batch pipeline (Spark):**
- Daily: Aggregate trip completion data, compute historical features (driver acceptance rates by region/time, average pickup ETAs by H3 hex, supply/demand patterns)
- Daily: Retrain ML models on latest data
- Weekly: Rebuild segment-level travel time profiles, recompute driver quality scores

**Feature computation flow:**
```
                  Real-Time Path                    Batch Path
                  (< 1 sec latency)                 (daily)
                       |                                |
               [Flink Streaming]                  [Spark Batch]
                       |                                |
              [Online Feature Store]          [Offline Feature Store]
                    (Redis)                     (Hive/Parquet)
                       |                                |
               [Serving Time]                    [Training Time]
```

**Critical data quality checks:**
- GPS ping freshness: If a driver's last ping is > 60 seconds old, mark them as "stale" and exclude from matching or use estimated position.
- Ride request deduplication: Prevent double-matching from retried requests.
- Accept/reject label correctness: Handle timeouts (no response within 15 seconds) as implicit rejections.

---

## Step 4: Feature Engineering

### Rider Features (per request)

| Feature | Type | Computation |
|---|---|---|
| Pickup location (lat/lng, H3 hex) | Spatial | From request |
| Dropoff location (lat/lng, H3 hex) | Spatial | From request |
| Estimated trip distance | Numeric | Routing engine |
| Estimated trip duration | Numeric | ETA model |
| Estimated trip fare | Numeric | Pricing engine |
| Rider rating | Numeric | Batch (profile) |
| Rider trip count (lifetime) | Numeric | Batch (profile) |
| Rider cancellation rate (last 30 days) | Numeric | Batch |
| Request time of day (sin/cos encoded) | Numeric | Real-time |
| Day of week, is_weekend, is_holiday | Categorical | Real-time |
| Surge multiplier at pickup location | Numeric | Real-time |
| Current demand in pickup H3 hex | Numeric | Real-time |
| Ride type requested (UberX, Pool, XL) | Categorical | From request |

### Driver Features (per candidate)

| Feature | Type | Computation |
|---|---|---|
| Current location (lat/lng, H3 hex) | Spatial | Real-time (GPS) |
| Current heading / direction | Numeric | Real-time (GPS) |
| Current speed | Numeric | Real-time (GPS) |
| Vehicle type | Categorical | Batch (profile) |
| Driver rating | Numeric | Batch (profile) |
| Driver acceptance rate (last 7 days) | Numeric | Batch |
| Driver acceptance rate (last 1 hour) | Numeric | Real-time |
| Driver cancellation rate (last 30 days) | Numeric | Batch |
| Hours online today | Numeric | Real-time |
| Trips completed today | Numeric | Real-time |
| Earnings today | Numeric | Real-time |
| Time since last trip | Numeric | Real-time |
| Is currently on a trip (finishing soon) | Binary | Real-time |
| Estimated time to finish current trip | Numeric | Real-time (ETA) |
| Driver home location (H3 hex) | Spatial | Batch (inferred) |
| Driver preferred zones | Categorical | Batch |

### Pair Features (driver-rider combination)

| Feature | Type | Computation |
|---|---|---|
| Estimated pickup ETA (driver -> rider) | Numeric | ETA model (real-time) |
| Straight-line distance (driver -> rider) | Numeric | Real-time |
| Road distance (driver -> rider) | Numeric | Routing engine |
| Direction alignment (driver heading vs. rider direction) | Numeric | Real-time |
| Trip direction alignment (dropoff direction vs. driver's inferred home direction) | Numeric | Computed |
| Driver has served this rider before | Binary | Batch |
| Previous rating between this pair | Numeric | Batch |

### Contextual / Supply-Demand Features

| Feature | Type | Computation |
|---|---|---|
| Number of available drivers in pickup H3 hex | Numeric | Real-time |
| Number of pending requests in pickup H3 hex | Numeric | Real-time |
| Supply-demand ratio in pickup H3 hex | Numeric | Real-time |
| Predicted supply in 5/10/15 min (pickup area) | Numeric | Near-real-time model |
| Predicted demand in 5/10/15 min (pickup area) | Numeric | Near-real-time model |
| Supply-demand ratio in dropoff area | Numeric | Real-time |
| Is high-demand event nearby | Binary | Batch/streaming |
| Weather conditions | Categorical | Streaming |

### Feature Engineering Design Decisions

- **H3 hexagonal indexing:** Use Uber's H3 system at resolution 7 (~5 km^2) for supply/demand aggregation and resolution 9 (~0.1 km^2) for fine-grained driver lookup.
- **Cyclical encoding for time:** Encode hour_of_day and day_of_week using sin/cos transforms to capture cyclical nature.
- **Feature freshness:** Pair features (especially pickup ETA) must be computed at request time, not cached, since driver locations change continuously.
- **Feature store architecture:**
  - Online store (Redis): Driver locations, real-time driver stats, real-time supply/demand counts, surge state. Latency: < 5ms per lookup.
  - Offline store (Hive/Parquet): Historical aggregates for training. Same computation logic as online to avoid train-serve skew.

---

## Step 5: Model Design

### Model 1: Driver Acceptance Probability

**Task:** Binary classification --- P(driver accepts dispatch | driver, rider, context)

**Why this matters:** If a driver is dispatched but declines, the rider waits longer and must be re-matched. High-confidence acceptance predictions allow the system to avoid wasted dispatch attempts.

**Architecture:**
- **V1: Gradient Boosted Trees (LightGBM)**
  - Input: Driver features (acceptance rate, hours online, earnings today, time since last trip) + pair features (pickup ETA, trip fare, trip distance, direction alignment) + context (time of day, surge, weather).
  - Output: Probability in [0, 1].
  - Loss: Binary cross-entropy (log loss).
  - Why GBT: Fast inference, handles heterogeneous tabular features well, highly interpretable via SHAP.

- **V2: DNN with embeddings**
  - Embed driver ID, rider H3 hex, driver H3 hex, time bucket.
  - Concatenate with numeric features.
  - 3-layer MLP -> sigmoid output.
  - Why: Captures driver-specific behavioral patterns and spatial embeddings.

**Training data:** Historical dispatch events with accept/reject/timeout labels. Sample: last 90 days of dispatch attempts.

**Label definition:**
- Accept = 1: Driver tapped "accept" within the timeout window.
- Reject = 0: Driver tapped "decline" or did not respond within timeout.

**Key considerations:**
- **Class imbalance:** Acceptance rates are typically 70-85%. Mild imbalance --- use weighted cross-entropy or adjust threshold.
- **Temporal bias:** Driver behavior changes over time (burnout, incentives). Use time-based train/val/test splits.
- **Causal feedback loop:** Drivers are only dispatched trips the system already thinks they'll accept, creating selection bias. Use inverse propensity weighting (IPW) or logged dispatch randomization data for unbiased training.

### Model 2: Match Value / Utility Model

**Task:** Regression or learning-to-rank --- predict a scalar utility score for each (driver, rider) pair.

**This is the most important model in the system.**

**Utility definition:**

The utility function should capture the platform's multi-objective optimization goal:

```
U(driver_i, rider_j) = w1 * (-pickup_ETA)           // Minimize rider wait
                      + w2 * trip_earnings            // Maximize revenue
                      + w3 * P(accept)                // Maximize dispatch success
                      + w4 * P(trip_completion)       // Minimize cancellation
                      + w5 * driver_utilization_score // Maximize driver productivity
                      + w6 * supply_positioning_value // Don't deplete supply from high-demand areas
                      + w7 * fairness_adjustment      // Balance driver earnings
```

**Approach A: Hand-crafted utility with ML components (V1)**

- Compute individual ML predictions (pickup ETA, acceptance probability, etc.).
- Combine them with tuned weights into a single utility score.
- Weights can be tuned via grid search optimizing for marketplace KPIs in simulation or A/B tests.
- **This is the recommended starting point.** Simple, interpretable, easy to debug.

**Approach B: End-to-end learned utility model (V2)**

- Train a single model that directly predicts a composite outcome: e.g., `trip_value = trip_fare * P(completion) - cost_of_pickup_ETA - cost_of_empty_miles`.
- Use historical completed match data where the outcome (trip completed, earnings, rider satisfaction) is known.
- Model: LightGBM or DNN.
- Loss: MSE on trip value, or a custom loss that balances multiple objectives.

**Approach C: Reinforcement learning / Contextual Bandits (V3 - Advanced)**

- The matching problem has a sequential nature: today's match affects tomorrow's supply distribution.
- Formulate as a Markov Decision Process (MDP) where:
  - State: Current supply-demand distribution across the city.
  - Action: Assignment of drivers to riders.
  - Reward: Trip value minus externality costs.
  - Transition: Supply/demand state evolves based on assignments + organic driver/rider arrivals.
- Use value-function-based RL (e.g., Deep Q-Network) or policy gradient methods.
- **Uber's published research (DeepPool, 2019) uses RL for dispatch optimization.**
- Trade-off: Much more complex to train and debug, requires sophisticated simulation environments.

**Recommended progression:** V1 (weighted ML components) -> V2 (end-to-end learned utility) -> V3 (RL for sequential optimization)

### Model 3: Supply/Demand Forecasting

**Task:** Spatiotemporal forecasting --- predict the number of available drivers and ride requests per H3 hex for the next 5/10/15/30 minutes.

**Architecture:**
- **V1: LightGBM** per H3 hex with temporal features (hour, day, lagged values).
- **V2: Spatiotemporal neural network:**
  - Input: Grid of H3 hexes over the city, each with time-series features.
  - Model: Graph neural network (GNN) over the H3 adjacency graph + temporal component (LSTM or Transformer).
  - Output: Predicted supply/demand counts per hex for future time steps.
- Retrained daily; predictions updated every 1-5 minutes.

**Why this matters for matching:** If the system knows that demand is about to surge in an area (e.g., concert ending), it can avoid dispatching drivers *away* from that area, even if they're the nearest driver for a current request elsewhere.

---

## Step 6: Matching Algorithm (Optimization Layer)

This is where ML predictions are transformed into actual dispatch decisions. The matching algorithm is the **core differentiator** of an advanced dispatch system.

### Naive Approach: Greedy Nearest Driver

```
For each incoming ride request:
  1. Find all available drivers within radius R
  2. Sort by pickup ETA (ascending)
  3. Dispatch the nearest driver
```

**Problems with greedy:**
- Locally optimal but globally suboptimal. Assigning the nearest driver to request A might leave request B (arriving 5 seconds later) with no nearby drivers.
- Does not consider trip value, acceptance probability, or supply effects.
- No fairness guarantees.

### Production Approach: Batched Bipartite Matching

**Key insight:** Instead of matching each request immediately, collect requests over a small batch window (e.g., 2-5 seconds) and solve a global matching problem.

**Formulation as a bipartite matching problem:**

```
Given:
  - Set of pending ride requests R = {r1, r2, ..., rn}
  - Set of available drivers D = {d1, d2, ..., dm}
  - Utility matrix U where U[i][j] = utility of matching rider_i with driver_j
    (computed by ML scoring service)

Maximize: SUM over all matched pairs (i,j) of U[i][j]

Subject to:
  - Each rider matched to at most one driver
  - Each driver matched to at most one rider
  - U[i][j] >= minimum_threshold (reject infeasible pairs)
  - Pickup ETA <= max_pickup_ETA (hard constraint, e.g., 15 minutes)
  - Vehicle type compatibility
```

This is a **maximum weight bipartite matching** problem, solvable by the Hungarian algorithm in O(n^3).

### Practical Optimization

At Uber's scale, the full bipartite matching is too expensive to run globally. Practical approaches:

1. **Geographic partitioning:** Partition the city into zones (H3 hex clusters). Run matching independently within each zone. Handle boundary cases by allowing drivers near zone boundaries to be candidates in adjacent zones.

2. **Candidate pruning:** For each rider, only consider drivers within a maximum radius (e.g., 5 km or 10 minutes pickup ETA). This reduces the bipartite graph from millions of edges to hundreds per rider.

3. **Approximate solvers:**
   - **Auction algorithm:** An efficient iterative algorithm for assignment problems, naturally parallelizable.
   - **Greedy with look-ahead:** Greedy assignment but with a correction step that considers the impact on future assignments.
   - **Online matching with recourse:** Allow re-assignment within a short window if a better match becomes available.

4. **Rolling batch windows:** Use overlapping 2-second batch windows. New requests join the next batch; unmatched requests from the previous batch carry over.

### Incorporating Future Supply/Demand (Look-Ahead)

The most advanced matching systems incorporate a "future value" term:

```
U_total(rider_i, driver_j) = U_immediate(rider_i, driver_j) + gamma * V_future(state after match)
```

Where:
- `U_immediate` = pickup ETA benefit + trip value + acceptance probability
- `V_future` = estimated value of the future state of supply/demand after this assignment
- `gamma` = discount factor (how much we weight future vs. present)

`V_future` is estimated by the supply/demand forecasting models and/or a learned value function (RL approach).

**Example:** A driver is 2 minutes from rider A (short trip, low fare) and 8 minutes from rider B (long trip, high fare). The naive system picks rider A. But if the supply/demand model predicts 3 other drivers arriving near rider A in the next minute, the optimal strategy is to send this driver to rider B and let one of the incoming drivers serve rider A.

### Constraints and Business Rules

Beyond the optimization, hard constraints must be enforced:

| Constraint | Description |
|---|---|
| Vehicle type match | UberXL request must get an XL-eligible vehicle |
| Maximum pickup ETA | Typically 15-20 minutes; reject if no driver within threshold |
| Driver-rider blacklist | Some driver-rider pairs flagged (safety, prior complaints) |
| Accessibility | WAV (wheelchair accessible vehicle) requests routed to equipped vehicles |
| Driver shift limits | Don't dispatch to drivers approaching hourly driving limits |
| Minimum acceptance probability | Don't dispatch if P(accept) < threshold (e.g., 0.3) |
| Fair dispatch | Ensure drivers who've been idle longest get priority (within utility tolerance) |

---

## Step 7: Training Pipeline

### Data Collection and Labeling

**For the Acceptance Probability Model:**
- Data: All dispatch attempts (dispatched_driver_id, rider_request_id, features_at_dispatch_time, outcome: accept/reject/timeout).
- Volume: ~100M dispatch events per month at scale.
- Label delay: Immediate (seconds after dispatch).
- Bias concern: Only observe outcomes for dispatches that were made. Need to account for this selection bias.

**For the Match Value Model:**
- Data: All completed matches (driver_id, rider_id, features_at_match_time, trip_outcome: completed/cancelled, trip_duration, fare, rider_rating_of_driver, driver_rating_of_rider).
- Label: Composite utility outcome = `fare * completion_flag - pickup_cost - empty_miles_cost`.
- Label delay: Available after trip completion (30 min - 2 hours typically).
- Volume: ~50M completed trips per month.

**For Supply/Demand Forecasting:**
- Data: Historical supply (active drivers per H3 hex per 5-min bucket) and demand (ride requests per H3 hex per 5-min bucket).
- Label: Actual future supply/demand counts.
- Naturally available; no manual labeling needed.

### Training Infrastructure

```
[Data Lake (S3)] --> [Spark ETL] --> [Training Dataset (Parquet)]
                                          |
                                    [Training Job]
                                    (GPU cluster for DNN /
                                     CPU cluster for GBT)
                                          |
                                    [Experiment Tracking (MLflow/W&B)]
                                          |
                                    [Model Evaluation]
                                    (offline metrics + backtesting)
                                          |
                                    [Model Registry]
                                          |
                                    [Staged Rollout]
                                    (Shadow mode -> Canary -> Full)
```

**Training cadence:**
- Acceptance model: Retrain daily (driver behavior changes with incentive programs, seasonality).
- Match value model: Retrain weekly (more stable; depends on marketplace dynamics).
- Supply/demand forecaster: Retrain daily (highly sensitive to recency).

**Training details:**
- **Data split:** Time-based. Train: last 60 days, Validation: next 7 days, Test: most recent 7 days. Never random split (would leak temporal patterns).
- **Hyperparameter tuning:** Bayesian optimization (Optuna) for GBT; learning rate schedule search for DNN.
- **Distributed training:** Spark-based XGBoost for tabular models; PyTorch DDP on GPU cluster for DNN models.
- **Experiment tracking:** MLflow or Weights & Biases --- track all hyperparameters, metrics, data versions, and model artifacts.
- **Reproducibility:** Pin data snapshots, random seeds, library versions. Each model artifact tagged with exact training config.

---

## Step 8: Serving and Inference

### Real-Time Inference Flow

The end-to-end matching flow for a single ride request:

```
Time 0ms:    Ride request arrives at Matching Engine
Time 0-50ms: Geospatial index query: find all available drivers within 5km radius
             (typically 10-200 candidate drivers)
Time 50-150ms: Feature assembly:
               - Fetch rider features from online feature store (Redis): ~5ms
               - Fetch driver features for all candidates: ~10ms (batched Redis MGET)
               - Compute pair features (pickup ETA for all candidates): ~50-100ms
                 (batched ETA model inference or routing engine calls)
Time 150-200ms: ML scoring:
               - Score acceptance probability for all candidates: ~10ms (batch inference)
               - Score match utility for all candidates: ~10ms (batch inference)
Time 200-300ms: Optimization:
               - Add this request + scores to the current batch window
               - Batch solver runs every 2 seconds
               - Solver produces optimal assignment
Time 300-500ms: Dispatch decision:
               - Send push notification to selected driver
               - Start acceptance timeout (15 seconds)
```

**Total latency budget: < 500ms from request to dispatch notification.**

### Model Serving Architecture

```
[Matching Engine]
      |
      | (gRPC, batched)
      v
[ML Scoring Service]  --- deployed as a stateless microservice
      |
  +---+---+---+
  |   |   |   |
  v   v   v   v
[Accept] [ETA] [Match] [Supply/Demand]
[Model ] [Mdl] [Value] [Forecaster  ]
(LightGBM) (GBT/DNN) (GBT) (DNN)
```

**Serving infrastructure:**
- Models hosted on **Kubernetes** with auto-scaling (HPA based on QPS and latency).
- GBT models: Loaded in memory, inference via LightGBM C API or compiled to ONNX for faster serving. Model size: ~50-200MB.
- DNN models: Served via **TorchServe** or **Triton Inference Server** with GPU acceleration if needed, or CPU with ONNX Runtime optimization.
- **Batch inference:** All candidate drivers for a single request are scored in a single batched forward pass (critical for latency).

**Latency optimization techniques:**
- **Model quantization:** FP16 or INT8 for DNN models. Reduces memory and speeds up inference by 2-4x.
- **Model distillation:** Train a large teacher ensemble, distill into a smaller student model for serving.
- **Pre-computation:** For supply/demand forecasts, pre-compute predictions every 1-5 minutes and cache results. No need to run at request time.
- **Feature caching:** Cache slowly-changing features (driver profile, rider profile) with longer TTL. Only fetch real-time features at request time.
- **Connection pooling:** Persistent gRPC connections between matching engine and ML services to avoid connection overhead.

### Fallback Strategy

| Failure Mode | Fallback |
|---|---|
| ML scoring service down | Use heuristic scoring: `utility = -pickup_ETA` (nearest driver wins) |
| Feature store (Redis) down | Use default feature values; rely on available features only |
| Optimization solver timeout | Fall back to greedy nearest-driver assignment |
| ETA model unavailable | Use straight-line distance / average speed as ETA proxy |
| All systems degraded | Queue requests with 30-second timeout; notify riders of delays |

**Circuit breakers:** If ML scoring latency exceeds p99 > 200ms or error rate > 5%, automatically fall back to heuristic mode. Auto-recover when metrics stabilize.

---

## Step 9: Evaluation

### Offline Metrics

**Acceptance Probability Model:**
- **AUC-ROC:** Primary metric. Target: > 0.85.
- **Log Loss:** Measures calibration quality (important because we use the probability value, not just the ranking).
- **Precision-Recall at operating threshold:** At the threshold where we decide to suppress a dispatch (e.g., P(accept) < 0.3), what are precision and recall?
- **Calibration plot:** Binned predicted probability vs. actual acceptance rate. Should follow the diagonal.

**Match Value Model:**
- **NDCG@K:** For the learning-to-rank formulation --- how well does the model rank the best driver first?
- **MAE / RMSE:** For the regression formulation --- error in predicted trip value.
- **Spearman rank correlation:** Between predicted utility ranking and actual outcome ranking.

**Supply/Demand Forecasting:**
- **MAE / MAPE:** Per H3 hex, per time bucket.
- **Coverage:** Across different city regions and times of day --- ensure rural/suburban areas are not neglected.

**System-level offline evaluation (Simulation):**
- Build a **marketplace simulator** using historical data.
- Replay historical requests through the matching system with the new model.
- Measure: Average pickup ETA, trip completion rate, driver utilization, empty miles, fairness metrics.
- Compare against baseline (current production model and heuristic nearest-driver).
- **This simulation is the most important offline evaluation** because it captures system-level effects (e.g., a model that looks worse on per-match metrics might be better at a marketplace level because it manages supply more efficiently).

### Online Metrics

| Metric | Definition | Target Direction |
|---|---|---|
| **Average pickup ETA** | Mean time from dispatch to driver arrival | Minimize |
| **P90 pickup ETA** | 90th percentile pickup time | Minimize (< 8 min) |
| **Driver acceptance rate** | % of dispatches accepted by drivers | Maximize (> 80%) |
| **Trip completion rate** | % of matched trips that complete without cancellation | Maximize (> 95%) |
| **Driver utilization rate** | % of online time that drivers are on a trip or en route to pickup | Maximize |
| **Empty miles ratio** | Miles driven without a passenger / total miles | Minimize |
| **Rider wait time to first dispatch** | Time from request to first dispatch attempt | Minimize (< 5 sec) |
| **Rider satisfaction (NPS)** | Post-trip survey scores | Maximize |
| **Driver earnings per hour** | Average hourly earnings across active drivers | Maximize |
| **Earnings fairness (Gini coefficient)** | Inequality in driver earnings distribution | Minimize |
| **Revenue per ride** | Platform revenue per completed trip | Maximize |
| **Request fulfillment rate** | % of requests that result in a completed trip | Maximize |

### A/B Testing

**Challenge: Marketplace interference (network effects)**

Standard A/B testing (randomize by rider) does not work well for dispatch because:
- If rider A gets a better matching algorithm that assigns a nearby driver, that driver is *removed* from the pool for rider B (who might be in the control group). The treatment affects the control group.

**Solution: Switchback experiments**

- Divide time into short intervals (e.g., 30-minute windows).
- Randomly assign each time window in a city to treatment or control.
- All requests within a time window get the same matching algorithm.
- This eliminates within-period interference.
- Requires larger sample sizes (variance is higher due to time-correlated effects).

**Alternative: Geo-based experiments**
- Split the city into non-overlapping geographic zones.
- Assign zones to treatment/control.
- Problem: Drivers can move between zones. Partially mitigated by buffer zones.

**Experiment flow:**
1. Shadow mode (1 week): New model scores requests but decisions come from the old model. Compare offline.
2. Canary (1 week): 5% of city traffic uses new model. Monitor for regressions.
3. Switchback experiment (2-4 weeks): Randomized time windows, full statistical analysis.
4. Ramp-up: 25% -> 50% -> 100% with monitoring at each stage.

**Guardrail metrics:** Metrics that must not regress even if the primary metric improves:
- Driver acceptance rate must not drop by more than 1%.
- P99 pickup ETA must not exceed 20 minutes.
- Trip cancellation rate must not increase by more than 0.5%.
- No individual city should see a regression > 2% on any key metric.

---

## Step 10: Edge Cases and Failure Modes

### Matching Edge Cases

| Edge Case | Challenge | Mitigation |
|---|---|---|
| **No available drivers** | Zero supply in the rider's area | Expand search radius progressively (5km -> 10km -> 15km). If still none, show "no drivers available" with estimated wait time. Trigger supply repositioning incentives. |
| **Extremely high demand (surge)** | Many requests, few drivers. Matching becomes a scarce resource allocation problem | Surge pricing to balance supply/demand. Priority queue for riders willing to pay surge. Batched matching becomes critical to allocate optimally. |
| **Driver keeps declining** | A dispatch is rejected, and re-matching takes time | After first rejection, immediately re-run matching (don't wait for next batch). Penalize this driver's priority in the re-match. Track chronic rejectors for driver engagement outreach. |
| **Shared rides (UberPool)** | Must match multiple riders to the same driver with compatible routes | Extension to bipartite matching: cluster compatible requests first (similar pickup/dropoff), then match clusters to drivers. Optimize for detour ratio. |
| **Scheduled rides** | Rider books a ride for 2 hours in the future | Pre-match 15-30 minutes before pickup time. Reserve a driver slot but don't lock a specific driver until closer to pickup time. |
| **Airport queues** | FIFO queue (fairness required), not optimization-based | Separate matching logic: virtual FIFO queue for drivers at the airport; match in arrival order, not by optimization. |
| **Driver finishing a trip** | Driver is 2 minutes from dropping off current rider and would be perfect for the next request | "Forward dispatch" / "chained trips": Include en-route drivers whose current trip ends near the new rider's pickup in the candidate pool. Estimate availability time. |
| **Cross-city trips** | Rider wants to go from city A to city B; driver will be in an unfamiliar city after dropoff | Consider "return trip likelihood" in utility function. Boost trips that position the driver well for future demand. |

### System Failure Modes

| Failure | Impact | Recovery |
|---|---|---|
| **Geospatial index stale** | Dispatch drivers who moved away; rider waits | GPS freshness check. Exclude drivers with stale pings. Heartbeat monitoring on the geospatial index. |
| **Feature store outage** | Cannot compute features for ML scoring | Fall back to heuristic matching (nearest driver). Feature store uses Redis cluster with replicas and sentinel for HA. |
| **ML model returns NaN/extreme values** | Matching optimization produces garbage assignments | Input validation on model outputs. Clamp utility scores to expected range. Alert on prediction distribution anomalies. |
| **Batch solver timeout** | Matching decisions delayed beyond SLA | Timeout at 500ms, fall back to greedy assignment for the current batch. Investigate: reduce batch size or simplify solver. |
| **Cascading rejections** | Driver rejects, re-match to another driver who also rejects, etc. | Set maximum re-dispatch attempts (e.g., 3). After max attempts, expand radius and/or show rider an updated (longer) ETA. |
| **Data pipeline delay** | Training features are stale by hours/days | Monitor pipeline freshness. Models are designed to degrade gracefully with stale features (batch features are inherently less time-sensitive). Alert if pipeline is > 2 hours delayed. |

---

## Step 11: Scaling and Production Considerations

### Scale Estimates (Back-of-Envelope)

For a city like New York:
- **Active drivers:** ~50,000 at peak
- **Ride requests per second:** ~200 at peak
- **Candidate drivers per request:** ~50 (within 5km radius in dense areas)
- **ML scoring calls per second:** 200 requests x 50 candidates = **10,000 scoring calls/sec** (batched)
- **Geospatial index updates:** 50,000 drivers x 1 ping/4 seconds = **12,500 updates/sec**
- **Matching batch size:** ~400 requests per 2-second window
- **Optimization solver:** 400 riders x 50 drivers/rider = 20,000-node bipartite graph, solved in < 100ms

For global scale (all cities):
- **Total ride requests:** ~5,000/sec at peak
- **Total ML scoring:** ~250,000/sec
- **Geospatial index updates:** ~500,000/sec across all cities

### Scaling Strategies

1. **Geographic sharding:** Each city (or city cluster) runs its own matching engine independently. No cross-city dependencies in the hot path. This is the primary scaling mechanism.

2. **ML scoring horizontal scaling:** Stateless model serving replicas behind a load balancer. Auto-scale based on QPS. Each replica handles batch scoring (50-200 candidates per call).

3. **Geospatial index partitioning:** Use H3 hex-based partitioning. Each Redis shard owns a set of H3 hexes. Driver location updates are routed to the correct shard.

4. **Optimization solver parallelism:** Each batch window's optimization runs independently. For very large batches, partition the problem geographically and solve sub-problems in parallel.

5. **Precomputed features:** Supply/demand forecasts, driver profile features, and rider profile features are precomputed and cached. Only pair features (pickup ETA) require real-time computation.

6. **Asynchronous re-ranking:** If a better match is found within the first 1-2 seconds after dispatch (before driver sees the notification), silently re-assign. This allows optimistic early dispatch with correction.

### Cost Optimization

| Component | Cost Driver | Optimization |
|---|---|---|
| ML scoring | GPU/CPU compute | Batch inference, model quantization, distillation |
| Feature store | Redis memory | TTL-based eviction, tiered storage (hot in Redis, warm in DynamoDB) |
| ETA computation | Routing engine calls per candidate | Cache ETAs for nearby H3-hex pairs; use approximate (straight-line) ETA for initial filtering, precise ETA only for top candidates |
| Training pipeline | GPU hours for daily retraining | Spot instances, incremental training (fine-tune from previous checkpoint) |
| Geospatial index | Write-heavy Redis workload | Batch GPS updates (micro-batch every 2 seconds instead of per-ping) |

---

## Step 12: Monitoring and Observability

### Real-Time Dashboards

**Marketplace Health Dashboard:**
- Requests per second by city (with trend and anomaly detection)
- Average pickup ETA by city and H3 zone (heatmap)
- Driver acceptance rate (rolling 5-minute window)
- Trip completion rate
- Supply-demand ratio by zone (heatmap)
- Active drivers vs. active riders (time series)

**ML Model Health Dashboard:**
- Prediction distribution: Histogram of acceptance probabilities, match utility scores
- Prediction latency: p50, p95, p99 per model
- Feature distribution drift: KL divergence or PSI (Population Stability Index) for top features
- Model accuracy (rolling, with delayed labels):
  - Acceptance model: AUC-ROC computed every hour on the last hour's dispatch outcomes
  - Match value model: Correlation between predicted and actual trip value, computed daily

**System Health Dashboard:**
- Service latency by component: geospatial lookup, feature fetch, ML scoring, solver, total
- Error rates by component
- Redis hit/miss rates for feature store
- Kafka consumer lag for streaming pipelines
- CPU/memory/GPU utilization for all services

### Alerting

| Alert | Trigger | Severity | Action |
|---|---|---|---|
| Pickup ETA spike | City-level average pickup ETA > 2x baseline for 5 min | P1 | Investigate supply/demand imbalance or matching bug |
| Acceptance rate drop | < 60% for 10 min in any major city | P1 | Check for bad model deployment, driver app issues |
| ML model latency spike | p99 > 200ms for 3 min | P1 | Auto-fallback to heuristic; investigate model service |
| Feature store latency | Redis p99 > 20ms for 5 min | P2 | Check Redis cluster health, consider failover |
| Model prediction drift | Mean prediction shifts > 2 sigma from 7-day average | P2 | Investigate data pipeline, consider model rollback |
| Training pipeline failure | Daily retraining job fails | P2 | Use previous day's model; investigate data issues |
| Driver location staleness | > 5% of "active" drivers have stale GPS (> 60s) | P3 | Check GPS ingestion pipeline, driver app connectivity |
| Solver timeout rate | > 1% of batches exceed solver time limit | P3 | Reduce batch size or simplify optimization |

### Data Quality Monitoring

- **Feature completeness:** % of scoring requests with all features available vs. fallback/default values used. Target: > 99%.
- **Label quality:** Track percentage of dispatch outcomes that are ambiguous (e.g., timeout at exactly the boundary --- accept or reject?).
- **Pipeline freshness:** Monitor lag between event time and availability in feature store. Alert if > 30 seconds for real-time features.
- **Train-serve skew detection:** Periodically compare feature distributions at training time vs. serving time. Flag significant divergences.

### Automated Actions

- **Auto-retraining trigger:** If online model accuracy degrades below threshold for 24 hours, trigger an out-of-cycle retraining job.
- **Auto-rollback:** If a newly deployed model causes a > 2% regression in any guardrail metric within 1 hour, automatically roll back to the previous model version.
- **Auto-scaling:** Kubernetes HPA scales model serving pods based on QPS. Burst scaling for predictable events (New Year's Eve, concert endings).

---

## Step 13: Advanced Topics

### Fairness in Dispatch

**Driver fairness:**
- Monitor Gini coefficient of driver earnings. If some drivers systematically get fewer or lower-value trips, the system is unfair.
- Add a "fairness bonus" to the utility score for drivers who have been idle longer or earned below-average today.
- Constraint in the optimizer: no driver should go more than X minutes without a dispatch attempt (in areas with demand).

**Rider fairness:**
- Ensure pickup ETAs are not systematically worse for certain neighborhoods (e.g., lower-income areas with fewer drivers).
- Monitor pickup ETA distribution by neighborhood demographics. If disparities exist, consider supply repositioning incentives.

**Regulatory compliance:**
- Some jurisdictions require dispatching based on proximity only (no ML-based preferences). The system must support rule-based matching as a mode.

### Multi-Objective Optimization

In practice, stakeholders often disagree on the relative importance of:
- Rider wait time (rider team wants to minimize)
- Driver utilization (driver team wants to maximize)
- Revenue per ride (business team wants to maximize)
- Fairness (policy team mandates)

**Approach:** Pareto front analysis. Compute the Pareto-optimal set of weight configurations for the utility function. Present trade-off curves to stakeholders. Select operating point via A/B testing.

### Cold Start

**New city launch:**
- No historical data. Start with heuristic matching (nearest driver).
- Bootstrap ML models using transfer learning from similar cities (similar size, traffic patterns, culture).
- Aggressively log dispatch outcomes. Retrain city-specific model after 2-4 weeks of data.

**New driver:**
- No driver-specific features. Use population-level defaults for acceptance rate, speed, etc.
- Bayesian update: Start with prior (population average), update with observed behavior.
- Exploration: Deliberately dispatch to new drivers to gather data, even at slight efficiency cost.

**New rider:**
- Minimal rider features. Use defaults.
- Less critical than driver cold start since rider features are less important for matching.

---

## Step 14: Trade-offs Summary

| Trade-off | Option A | Option B | Recommendation |
|---|---|---|---|
| **Greedy vs. Batched matching** | Immediate dispatch (lower latency) | Batch every 2s (better global optimality) | Batched, with 2s window. The 2s delay is imperceptible to riders but significantly improves matching quality. |
| **Nearest driver vs. ML-scored** | Simple, fast, interpretable | Higher quality matches, more complex | ML-scored. Even V1 (weighted heuristic with acceptance probability) beats nearest-driver significantly. |
| **Per-request optimization vs. RL** | Myopic but simple | Forward-looking but complex | Start myopic; add supply/demand forecasts as "future value" term. Full RL is V3+. |
| **Single global model vs. city-specific** | More data per model, simpler ops | Better local fit, more models to manage | Global model with city-level features. City-specific only for the top 5-10 cities if significant gains. |
| **Model complexity vs. serving latency** | Complex DNN (better accuracy) | GBT (< 5ms inference) | GBT for V1. The dispatch latency budget is tight, and the optimization layer provides more value than a marginally better ML model. |
| **Matching optimality vs. driver experience** | Pure optimization (drivers feel like robots) | Give drivers agency (let them see trip details before accepting) | Hybrid: Optimize dispatch, but let drivers decline. Monitor acceptance rate and use it as feedback. |
| **Batch window size** | Shorter (1s) = lower rider-perceived latency | Longer (5s) = better optimization | 2-3 seconds. Sweet spot that balances latency and optimality per Uber's published research. |

---

## Step 15: Iterative Improvement Roadmap

| Phase | Focus | Key Deliverables |
|---|---|---|
| **V1 (Month 1-3)** | Baseline system | Nearest-driver matching with ETA-based ranking. Geospatial index, basic features, heuristic scoring. |
| **V2 (Month 3-6)** | ML-informed matching | Acceptance probability model + weighted utility scoring. Batched matching with Hungarian algorithm. Feature store (online + offline). |
| **V3 (Month 6-12)** | Advanced optimization | Supply/demand forecasting integrated into utility. End-to-end learned match value model. Switchback experimentation framework. |
| **V4 (Month 12+)** | Sequential optimization | RL-based dispatch with marketplace simulator. Forward dispatch (chained trips). Multi-objective Pareto optimization. Fairness constraints in the optimizer. |

---

## Summary Table

| Aspect | Details |
|--------|---------|
| **Problem Type** | ML-informed combinatorial optimization (bipartite matching) |
| **ML Sub-Tasks** | Driver acceptance prediction (classification), ETA prediction (regression), match utility scoring (regression/ranking), supply/demand forecasting (spatiotemporal) |
| **Input / Output** | Ride request + available driver pool -> Optimal (driver, rider) assignment |
| **Key Features** | Pickup ETA, driver acceptance rate, trip value, supply/demand ratio, direction alignment, driver idle time, spatial embeddings |
| **Model Choice** | V1: LightGBM for acceptance + weighted heuristic utility; V2: DNN with embeddings; V3: RL with marketplace simulator |
| **Matching Algorithm** | Batched bipartite matching (Hungarian / Auction algorithm) with geographic partitioning |
| **Serving Mode** | Real-time batch scoring (gRPC) + optimization solver, < 500ms total dispatch latency |
| **Batch Window** | 2-3 seconds |
| **Key Metrics (Online)** | Average pickup ETA, driver acceptance rate, trip completion rate, driver utilization, earnings fairness |
| **A/B Testing** | Switchback experiments (time-randomized) to handle marketplace interference |
| **Fallback** | Nearest-driver heuristic when ML services degrade |
| **Scaling Strategy** | Geographic sharding by city, horizontal ML service scaling, Redis cluster for features |
