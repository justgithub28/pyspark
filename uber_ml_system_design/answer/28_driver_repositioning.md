# Solution: Driver Repositioning — Predict Where Drivers Should Move Proactively

---

## Step 0: Problem Clarification

**What are we solving?**
We want to proactively suggest optimal locations for idle (or soon-to-be-idle) drivers so they can reposition themselves to areas of anticipated high demand. This reduces rider wait times, increases driver utilization and earnings, and improves marketplace efficiency.

**Clarifying questions:**
- **What exactly are we predicting?** For each idle driver, we predict a recommended destination zone (H3 hexagon) that maximizes the probability of receiving a trip request within a short time window (e.g., 5–15 minutes).
- **Who are the users?** Drivers who are currently idle or about to complete a trip with no queued next trip.
- **Business goal:** Reduce rider ETAs, increase trip fulfillment rate, increase driver utilization (trips/hour), and boost gross bookings.
- **Constraints:** Recommendations must be computed in near-real-time (< 500ms), be intuitive for drivers (not sending them 30 min away), and avoid over-concentrating supply in one zone.
- **Scale:** Millions of drivers globally, hundreds of thousands concurrently active, recommendations refreshed every few minutes.

**Input → Output:**
- Input: Driver's current location, time, current supply-demand state across zones, driver preferences
- Output: A ranked list of nearby zones (H3 hexagons) with expected value (earnings potential, trip probability)

**Success metrics:**
- Business: Rider wait time reduction, driver utilization rate, gross bookings uplift, driver earnings improvement
- ML: Demand forecast accuracy (MAPE), repositioning acceptance rate, trip match rate post-repositioning

---

## Step 1: Problem Formulation

This is a **multi-stage ML problem** combining:

1. **Demand Forecasting (Regression):** Predict future trip demand per zone per time interval (next 5–30 min).
2. **Supply Estimation (Regression):** Estimate current and projected supply per zone.
3. **Optimal Assignment (Optimization / RL):** Given supply-demand gaps, assign idle drivers to under-served zones to maximize a global objective (total trips fulfilled, weighted by value).

**Learning paradigm:**
- Demand/supply forecasting: **Supervised learning** (time-series regression)
- Driver-to-zone assignment: **Combinatorial optimization** layered on top of forecasts, or **Reinforcement Learning** (the driver's sequential decision of where to go next can be modeled as an MDP)
- Online vs Offline: Forecasting models trained offline, served online; optimization runs in near-real-time

---

## Step 2: System Overview (High-Level Architecture)

```
┌──────────────┐    ┌───────────────┐    ┌──────────────────┐
│  Event Stream │───▶│ Data Pipeline  │───▶│  Feature Store    │
│  (Kafka)      │    │ (Flink/Spark)  │    │ (Online + Offline)│
└──────────────┘    └───────────────┘    └────────┬─────────┘
                                                   │
                    ┌──────────────────────────────┘
                    ▼
        ┌───────────────────┐
        │ Demand Forecasting │──────┐
        │   Model (per zone) │      │
        └───────────────────┘      │
        ┌───────────────────┐      ▼
        │ Supply Estimation  │──▶ ┌────────────────────┐
        │   Module           │   │ Optimization Engine  │
        └───────────────────┘   │ (assignment solver)   │
                                 └──────────┬───────────┘
                                            │
                                            ▼
                                 ┌─────────────────────┐
                                 │ Driver Recommendation│
                                 │    Service (API)     │
                                 └──────────┬──────────┘
                                            │
                                 ┌──────────▼──────────┐
                                 │   Driver App (UI)    │
                                 └─────────────────────┘
                                            │
                                 ┌──────────▼──────────┐
                                 │  Monitoring + A/B    │
                                 │  Feedback Loop       │
                                 └─────────────────────┘
```

---

## Step 3: Data Collection

**Data sources:**

| Source | Examples |
|--------|----------|
| Trip data | Historical pickups/dropoffs, timestamps, fare, distance, duration |
| Driver data | Current location (GPS pings every 4s), online/offline status, trip state, preferences, vehicle type |
| Rider data | Request events, cancellations, estimated demand (open-app events) |
| Contextual data | Time of day, day of week, holidays, local events (concerts, sports) |
| External data | Weather (rain increases demand), traffic conditions, public transit disruptions |
| Geo data | H3 hexagonal grid (resolution 7 or 8), POI data (airports, office parks, bars) |

**Label generation:**
- For demand forecasting: label = count of trip requests in zone Z during time window [t, t+Δt]. Generated from historical trip request logs.
- For repositioning value: label = whether a repositioned driver received a trip within X minutes (binary), or actual earnings in next 30 min (continuous).

**Delayed labels:** Trip outcomes are known within minutes (short delay), but downstream effects (driver earnings over a shift) take hours.

---

## Step 4: Data Processing & Storage

**Batch pipeline (Spark):**
- Aggregate historical trips per H3 hex per 15-min bucket
- Compute seasonal patterns, trend components
- Generate training datasets with features + labels

**Streaming pipeline (Flink/Kafka):**
- Real-time supply tracking: aggregate driver GPS pings per H3 hex every 30 seconds
- Real-time demand signals: count open-app events, trip requests per zone in last 5 min
- Compute rolling averages, rate of change

**Storage:**
- Raw events → Data Lake (S3/HDFS)
- Aggregated features → Feature Store (offline: Hive; online: Redis/DynamoDB)
- Model artifacts → Model Registry (MLflow)

**Data quality:** Deduplicate GPS pings, handle GPS drift (snap to road network), filter out test/internal trips, validate schema with automated checks.

---

## Step 5: Feature Engineering

### Demand Forecasting Features

| Category | Features |
|----------|----------|
| Temporal | Hour of day, day of week, is_holiday, is_weekend, minutes since midnight, sin/cos time encoding |
| Historical demand | Avg demand in this zone at same hour (last 4 weeks), demand same time yesterday, demand 1 week ago |
| Trend | Demand rate of change (last 15 min), exponential moving average |
| Spatial | Demand in neighboring H3 hexagons, demand gradient (spatial derivative) |
| Events | Nearby event indicator (stadium, concert venue), event start/end time |
| Weather | Temperature, precipitation, visibility |
| Supply context | Current supply count in zone, supply-demand ratio |

### Driver-Level Features (for personalized recommendations)

| Category | Features |
|----------|----------|
| Driver state | Current location (H3 hex), idle time, remaining shift hours, vehicle type |
| Historical behavior | Zones where driver usually earns most, acceptance rate by zone, home location |
| Reachability | Estimated travel time to candidate zones (from routing API), fuel/EV range |

### Advanced Features
- **Learned zone embeddings:** Embed H3 hexagons using trip graph (zones connected by frequent trips)
- **Temporal embeddings:** Encode time-of-day, day-of-week as dense vectors
- **Spatial autocorrelation features:** Demand Moran's I, spatial lag variables

**Feature store:**
- Offline: zone-level aggregated features refreshed hourly
- Online: real-time supply/demand counts per zone (updated every 30s), driver state features

**Train-serve consistency:** Features computed by the same Flink pipeline, logged at serving time and joined back for training (log-and-wait pattern).

---

## Step 6: Model Selection

### Demand Forecasting Model

**Start simple:**
- **LightGBM / XGBoost** per-zone regression: predict demand count per zone per 15-min window
- Fast to train, interpretable, handles heterogeneous features well
- Baseline: historical average demand at same hour/day-of-week

**Scale up:**
- **Spatio-temporal deep learning:** A model that captures both spatial (neighboring zones) and temporal (recent history) patterns
  - Graph Neural Network (GNN) over H3 grid + temporal attention
  - Or: Temporal Fusion Transformer (TFT) with spatial features
- **Why GNN?** The H3 hex grid naturally forms a graph; demand in adjacent zones is correlated

### Repositioning Assignment

**Start simple:**
- **Greedy heuristic:** For each idle driver, score candidate zones by (predicted_demand − current_supply) / travel_time, recommend top zone
- Simple, interpretable, easy to debug

**Scale up:**
- **Linear programming / Integer programming:** Globally optimal assignment of N idle drivers to M zones, maximizing total expected trips subject to constraints (travel time budget, zone capacity)
- **Reinforcement Learning (contextual bandits or full MDP):** Model driver repositioning as sequential decisions; reward = trips received + earnings. Use Deep Q-Network or Policy Gradient methods. Advantage: naturally handles long-horizon effects (repositioning now affects future earnings).

**Justification:** Start with LightGBM + greedy heuristic for fast iteration. Move to GNN + optimization for production at scale. RL is a long-term investment for capturing sequential effects.

---

## Step 7: Training Pipeline

**Demand forecasting:**
- Training data: 6–12 months of historical demand aggregated per zone per 15-min bucket
- Train/val/test split: temporal split (train on months 1–4, validate on month 5, test on month 6). Never random split for time-series.
- Retrain: daily (to capture recent trends)
- Distributed training for GNN (across GPUs for graph computation)

**Repositioning value model (if using supervised approach):**
- Label: driver earnings in next 30 min after repositioning vs. staying
- Use counterfactual estimation to handle selection bias (drivers who repositioned are not random)

**RL model (if used):**
- Offline RL with logged data (Conservative Q-Learning or Decision Transformer)
- Simulator built from historical data for safe policy evaluation

**Infrastructure:**
- Experiment tracking: MLflow
- Model versioning: tied to data snapshot + feature schema version
- Hyperparameter tuning: Bayesian optimization (Optuna)
- Class imbalance: not a major concern for regression; for binary "will get trip" — use weighted loss

---

## Step 8: Evaluation Metrics

### Offline Metrics

| Task | Metrics |
|------|---------|
| Demand forecasting | MAPE, RMSE, MAE per zone; weighted by zone importance |
| Supply-demand gap prediction | RMSE of (demand − supply) per zone |
| Trip match prediction | AUC, Precision@K (will driver get trip in K min?) |
| Repositioning value | RMSE of predicted vs actual earnings post-reposition |

### Online Metrics (A/B test)

| Metric | Description |
|--------|-------------|
| Driver utilization rate | Trips per online hour (primary) |
| Rider wait time (ETA) | Average time from request to pickup |
| Repositioning acceptance rate | % of drivers who follow the recommendation |
| Gross bookings | Total revenue impact |
| Driver earnings per hour | Fairness metric for drivers |
| Empty miles driven | Deadhead miles (should decrease) |
| Fulfillment rate | % of rider requests matched within X min |

**Offline ≠ Online:** A model with lower MAPE may not improve utilization if the optimization layer doesn't translate forecasts well. End-to-end online metrics are the ground truth.

---

## Step 9: Model Serving (CRITICAL)

**Architecture: Near-real-time batch + on-demand refinement**

### Layer 1: Periodic Batch Scoring (every 2–5 minutes)
- Run demand forecasting model for all active zones for next 15/30 min
- Run supply estimation (current driver positions aggregated)
- Run optimization solver: produce a zone-level "attractiveness score" map
- Store results in Redis (zone → score, updated every 2–5 min)

### Layer 2: Real-time Personalized API
- When a driver becomes idle, the Driver Recommendation Service:
  1. Fetches driver's current location + state from Feature Store
  2. Retrieves nearby zone scores from Redis
  3. Filters by reachability (travel time < 10–15 min)
  4. Ranks zones by: `score = zone_attractiveness × (1 / travel_time) × driver_affinity`
  5. Returns top 3 zones with earnings estimates
- **Latency:** < 200ms (most logic is lookups + simple scoring)

### Serving stack:
- Model serving: TensorFlow Serving or custom gRPC microservice
- Feature store online: Redis cluster
- Caching: zone scores cached for 2–5 min; driver features fetched live

---

## Step 10: Scaling the System

- **Geo-partitioning:** Shard by city/region. Each city has its own demand model and optimization instance.
- **H3 resolution tuning:** Use resolution 7 (~5 km²) for coarse recommendations, resolution 8 (~0.7 km²) for dense urban areas.
- **QPS:** Driver recommendation API: ~50K–100K QPS globally. Handled by horizontal scaling of stateless API servers + Redis read replicas.
- **Optimization solver:** Per-city LP solver runs every 2–5 min. For a city with 10K zones and 5K idle drivers, standard LP solvers (e.g., Google OR-Tools) solve in < 1 second.
- **Model inference:** Demand model predicts for all zones in a city in one batch (~10K predictions). Use GPU batching or vectorized CPU inference.
- **Caching:** Zone scores change slowly (2–5 min intervals) — high cache hit rate.

---

## Step 11: Monitoring & Observability

**Data monitoring:**
- Track distribution of demand features over time (detect concept drift)
- Alert if GPS ping volume drops (data pipeline issue)
- Monitor weather/event data feed health

**Model monitoring:**
- Compare predicted demand vs actual demand per zone (rolling MAPE dashboard)
- Track prediction bias (systematic over/under-prediction in certain zones or times)
- Monitor supply-demand gap accuracy

**System monitoring:**
- API latency (p50, p95, p99) — target p99 < 200ms
- Optimization solver runtime per city
- Redis hit rate, staleness of cached scores
- Error rates, timeout rates

**Business monitoring:**
- Repositioning acceptance rate trend (are drivers following recommendations?)
- Driver utilization before/after (per city, per hour)
- Rider wait time trend

**Alerting:** Automated alerts if MAPE exceeds threshold, if acceptance rate drops significantly, or if solver fails to complete within SLA.

---

## Step 12: Feedback Loop

**Closed loop:**
1. Driver receives recommendation → accepts or ignores
2. If driver repositions → did they get a trip? How quickly? What earnings?
3. This outcome data flows back into training labels
4. Model retrained daily with latest data

**Continuous training:**
- Demand model retrained daily on rolling 6-month window
- Zone embeddings updated weekly
- RL policy (if used) updated with new trajectories weekly

**Bias risks:**
- **Self-fulfilling prophecy:** If we send many drivers to zone A, demand there gets fulfilled quickly, making zone A look low-demand in future data. Mitigation: use demand *requests* (pre-match) as the label, not fulfilled trips.
- **Popularity bias:** Well-known high-demand zones dominate recommendations. Mitigation: add exploration bonus for under-explored zones (ε-greedy or UCB).

---

## Step 13: Experimentation (A/B Testing)

**Challenge:** Marketplace interference — repositioning some drivers affects outcomes for all drivers and riders in a region.

**Approach: Geo-based switchback experiments**
- Divide cities into non-overlapping geographic clusters
- Alternate treatment/control across clusters and time periods (e.g., 2-hour blocks)
- Reduces interference compared to user-level randomization

**Metrics to track in experiment:**
- Primary: driver utilization rate, rider wait time
- Secondary: repositioning acceptance rate, driver earnings, empty miles
- Guardrails: driver churn, rider cancellation rate, total trips (should not decrease)

**Statistical considerations:**
- Account for temporal autocorrelation in switchback design
- Minimum experiment duration: 2–4 weeks to capture day-of-week and event patterns
- Use difference-in-differences or CUPED variance reduction

---

## Step 14: Failure Modes & Edge Cases

| Failure Mode | Mitigation |
|-------------|------------|
| **Demand forecast fails** | Fall back to historical average for same hour/day-of-week (rule-based fallback) |
| **Optimization solver timeout** | Return last valid solution (cached); alert on-call |
| **Cold start (new city)** | Use transfer learning from similar cities; start with rule-based heuristic (send to airports, downtown) |
| **GPS data gaps** | Use last known location with decay; snap to nearest road |
| **Over-concentration** | Cap max drivers recommended to any single zone; add diversity constraint in optimization |
| **Driver gaming** | Detect drivers who reposition then go offline (to exploit incentives); exclude from incentive programs |
| **Major events (stadium, concert)** | Event-aware demand spikes — use event calendar data; manual override capability for ops team |
| **Adverse weather** | Weather drastically changes demand patterns — include weather features; retrain models frequently during season changes |

**Fallback hierarchy:**
1. Full ML pipeline (demand model + optimizer)
2. Simplified model (LightGBM only, greedy assignment)
3. Rule-based heuristic (historical demand hotspots)
4. No recommendation (driver decides independently)

---

## Step 15: Trade-offs Discussion

| Trade-off | Analysis |
|-----------|----------|
| **Global optimality vs Driver autonomy** | Optimal global assignment may send a driver far; drivers won't follow. Constrain travel time ≤ 10–15 min. Optimize within reachable zones only. |
| **Accuracy vs Latency** | GNN is more accurate but slower. Use batch pre-computation (every 2–5 min) so serving latency stays low regardless of model complexity. |
| **Exploration vs Exploitation** | Always recommending known high-demand zones misses emerging hotspots. Add 10–15% exploration traffic. |
| **Granularity vs Data sparsity** | Finer H3 resolution → more precise but sparser data per zone. Use resolution 7 for suburbs, resolution 8 for downtown. |
| **Individual vs Global optimization** | Greedy per-driver optimization is suboptimal (all drivers go to same zone). Global optimization (LP) is better but more complex and harder to explain to drivers. |
| **Short-term vs Long-term value** | Greedy optimization maximizes next trip. RL can optimize earnings over entire shift but is harder to train and debug. |
| **Complexity vs Interpretability** | Drivers trust recommendations more if they can understand why ("high demand expected due to concert ending"). Provide explanations alongside recommendations. |

---

## Step 16: Iterative Improvements

**Phase 1 (MVP):**
- LightGBM demand model per city
- Greedy zone scoring (demand − supply) / travel_time
- Basic UI: "Head to Zone X for higher demand"

**Phase 2 (Optimization):**
- Global LP-based assignment across all idle drivers in a city
- Add weather, event features
- Show earnings estimates ("$15–20 expected in next 30 min")

**Phase 3 (Advanced ML):**
- Spatio-temporal GNN for demand forecasting
- Driver-personalized recommendations (consider driver preferences, vehicle type)
- Proactive recommendations before trip ends ("After drop-off, head to Zone Y")

**Phase 4 (RL + Multi-objective):**
- RL-based sequential repositioning policy
- Multi-objective optimization: balance rider wait time, driver earnings, platform revenue, fairness across driver cohorts
- Incorporate EV charging station proximity for electric vehicles
- Dynamic incentive coupling (combine repositioning suggestions with surge/boost incentives)

**Other improvements:**
- Integrate with navigation: one-tap "navigate to zone" in driver app
- Social proof: "12 trips expected in this zone in next 15 min"
- Collaborative filtering: learn from similar drivers' successful repositioning patterns
- Real-time event detection: detect demand spikes from social media / app open rates before they show in trip requests

---

## Summary Table

| Aspect | Details |
|--------|---------|
| **Problem Type** | Demand forecasting (regression) + Supply-demand optimization (LP/RL) |
| **Input / Output** | Input: driver location, time, zone-level features, context → Output: ranked list of nearby zones with expected value |
| **Key Features** | Historical demand per zone/time, current supply count, weather, events, travel time to candidate zones, driver history |
| **Model Choice** | LightGBM (baseline) → Spatio-temporal GNN (advanced) for demand; Greedy heuristic → LP solver → RL for assignment |
| **Serving Mode** | Near-real-time batch (zone scores every 2–5 min) + real-time personalized API per driver (< 200ms) |
| **Key Metrics (Offline)** | Demand MAPE, RMSE; trip match AUC; earnings prediction RMSE |
| **Key Metrics (Online)** | Driver utilization rate, rider wait time, repositioning acceptance rate, gross bookings, empty miles |
| **Latency Requirement** | Zone scores: batch every 2–5 min; Driver API: < 200ms |
