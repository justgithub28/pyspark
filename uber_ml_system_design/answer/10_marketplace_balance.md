# Solution: Marketplace Balance Optimization System for Riders and Drivers

## Step 0: Problem Clarification

**What are we solving?** Uber is a two-sided marketplace. At any given moment, some areas have too many riders (demand) and not enough drivers (supply), while others have idle drivers with no requests. The goal is to build an ML system that continuously balances supply and demand across the marketplace in real time.

**Key clarifying questions:**
- **What are we predicting/optimizing?** The supply-demand gap at a granular geo-temporal level, and the optimal set of actions (pricing adjustments, driver nudges, incentive allocation) to close that gap.
- **Business goals:** Maximize completed trips, minimize rider wait time, maximize driver utilization and earnings, and maximize platform revenue — all simultaneously.
- **Users:** Both riders (demand side) and drivers (supply side).
- **Constraints:** Decisions must be made in real time (<200ms); the system operates at millions of QPS globally; actions must be fair across geographies and demographics.
- **Scale:** ~100M+ monthly active riders, millions of drivers, operating across thousands of cities with different dynamics.

**Input → Output:**
- Input: Current supply (driver locations, status), current demand (ride requests, predicted requests), contextual signals (time, weather, events).
- Output: A set of marketplace interventions — surge multipliers, driver repositioning suggestions, incentive allocations, and demand shaping (e.g., promo codes).

**Success Metrics:**
- Business: Completed trip rate, average rider wait time (ETA to pickup), driver utilization rate, gross bookings, driver earnings per hour.
- ML: Prediction accuracy of supply/demand forecasts; optimization objective improvement.

---

## Step 1: Problem Formulation

This is a **multi-objective optimization problem** with several ML sub-components:

1. **Demand Forecasting** — Regression: Predict the number of ride requests per H3 hex per time window (next 5, 15, 30 min).
2. **Supply Forecasting** — Regression: Predict available drivers per H3 hex per time window.
3. **Gap Estimation** — Computed: demand − supply per hex → surplus/deficit map.
4. **Intervention Optimization** — Constrained optimization / Reinforcement Learning: Determine the best combination of levers (surge pricing, driver incentives, repositioning nudges) to minimize the global supply-demand imbalance while satisfying business constraints (revenue targets, fairness).

The system combines **supervised learning** (forecasting) with **optimization/RL** (action selection). It operates in **online mode** with models refreshed periodically via offline training.

---

## Step 2: System Overview (High-Level Architecture)

```
[Data Sources] → [Stream Processing (Kafka/Flink)] → [Feature Store]
                                                          ↓
[Demand Forecast Model] ←──── [Offline Training Pipeline (Spark)]
[Supply Forecast Model] ←──── [Model Registry & Versioning]
         ↓
[Gap Computation Engine]
         ↓
[Intervention Optimizer (RL / Constrained Optimization)]
         ↓
[Action Dispatcher] → Surge Pricing Service
                    → Driver Nudge Service
                    → Incentive Allocation Service
                    → Demand Shaping Service (promos)
         ↓
[Monitoring & Feedback Loop] → back to Data Sources
```

The system runs on a **1–5 minute cadence** per city, computing the marketplace state and dispatching interventions. Some components (surge pricing) may update even more frequently.

---

## Step 3: Data Collection

**Data Sources:**
- **Trip data:** Historical completed trips with pickup/dropoff locations, timestamps, fares, wait times.
- **Driver telemetry:** Real-time GPS pings (every 4 seconds), driver status (online, on-trip, idle), acceptance/rejection events.
- **Ride requests:** Request events including location, timestamp, product type, whether fulfilled or not (unfulfilled = unmet demand).
- **Contextual data:** Time of day, day of week, holidays, local events (concerts, sports), weather (from external APIs).
- **External data:** Public transit schedules, city event calendars, airport flight schedules.
- **Historical interventions:** Past surge levels, incentive amounts, repositioning suggestions and their outcomes.

**Label Generation:**
- For demand forecasting: Count of ride requests per H3 hex (resolution 7–8) per 5-minute bucket. This is directly observable.
- For supply forecasting: Count of available (idle + en-route-to-complete) drivers per hex per time bucket.
- For intervention optimization: The reward signal is the post-intervention completed trip rate, wait time reduction, and revenue — observed with a 15–30 minute delay.

**Data Privacy:** Aggregate all signals to hex-level; no individual user tracking in the optimization layer. Comply with GDPR/CCPA for any stored data.

---

## Step 4: Data Processing & Storage

**Streaming Pipeline:**
- Kafka ingests driver GPS pings, ride request events, and trip status updates in real time.
- Flink processes streams to compute real-time aggregates: active drivers per hex, open requests per hex, current surge levels.
- Results written to an **online feature store** (Redis/DynamoDB) for model serving.

**Batch Pipeline:**
- Spark jobs run hourly/daily to compute historical features: average demand by hex/hour/day-of-week, driver behavior patterns, historical intervention effectiveness.
- Training datasets assembled in the data warehouse (Hive/Presto on S3).

**Data Quality:**
- GPS noise filtering (Kalman filter or snapping to road network).
- Deduplication of request events (user may tap multiple times).
- Schema validation via Great Expectations on batch pipelines.
- Missing weather data → fallback to last known or city average.

---

## Step 5: Feature Engineering

**Demand Features (per H3 hex, per time window):**
- Historical demand: same hex, same hour, same day-of-week (1w, 2w, 4w lookback).
- Recent demand trend: request count in last 5, 15, 30 minutes.
- Temporal: hour of day, day of week, is_holiday, is_weekend, minutes_to_next_hour.
- Events: is_event_nearby (binary), event_capacity, event_start_countdown.
- Weather: temperature, precipitation, precipitation_probability.
- Spatial neighbors: demand in adjacent hexes (spatial smoothing).

**Supply Features (per H3 hex, per time window):**
- Active drivers count (current, 5-min rolling average).
- Drivers finishing trips within 5, 10, 15 min (from ETA predictions).
- Driver churn prediction: P(driver goes offline) per hex.
- Historical supply patterns: same hex/hour/day.

**Intervention Features:**
- Current surge multiplier in hex and neighbors.
- Active incentives (bonus zones, quest progress).
- Recent repositioning suggestions sent and compliance rate.

**Cross Features:**
- Supply-demand ratio (current and predicted).
- Wait time estimate (from dispatch system).
- Surge in neighboring hexes (spillover effects).

**Feature Store:**
- Offline store: Hive tables for training.
- Online store: Redis with TTL for real-time features. Pre-computed on Flink streaming.
- Feature consistency enforced by sharing feature transformation code between training and serving pipelines.

---

## Step 6: Model Selection

**Demand & Supply Forecasting:**
- **Baseline:** Gradient Boosted Trees (LightGBM) per city — fast to train, interpretable, handles tabular features well.
- **Advanced:** Spatio-temporal deep learning model — a graph neural network (GNN) over the H3 hex grid captures spatial dependencies, combined with temporal attention layers. Input: feature matrix across hexes over recent time windows → Output: predicted demand/supply per hex for next K windows.
- **Why GNN?** H3 hexes naturally form a graph; demand in one hex influences neighbors. GNNs capture this spatial autocorrelation that tree models miss.

**Intervention Optimizer:**
- **Baseline:** Rule-based / linear programming — set surge = f(demand/supply ratio) with handcrafted thresholds.
- **Advanced:** **Contextual Bandit / Constrained RL** — the agent observes the marketplace state (supply, demand, current interventions) and selects actions (surge level, incentive allocation) to maximize a reward (completed trips, revenue) subject to constraints (fairness, budget).
- **Why RL?** The intervention space is complex (continuous surge values × discrete incentive tiers × binary repositioning nudges), and actions have delayed, interdependent effects. RL naturally handles sequential decision-making with delayed rewards.
- **Practical choice:** Start with constrained optimization (LP/QP) for interpretability and control, then layer in RL for cities with enough data.

---

## Step 7: Training Pipeline

**Forecasting Models:**
- Training data: 6–12 months of historical hex-level demand/supply with features. ~billions of rows across all cities.
- Split: Time-based — train on months 1–N-1, validate on month N-1, test on month N. Never shuffle temporally.
- Training schedule: Retrain daily (city-level models) or weekly (global model with city embeddings).
- Distributed training via Spark + Horovod for deep models.

**RL Optimizer:**
- Train in a **simulator** built from historical marketplace data (replay historical states, simulate counterfactual interventions).
- Off-policy evaluation (OPE) using importance sampling to estimate new policy performance from logged data.
- Policy updated weekly; deployed via canary rollout.

**Experiment Tracking:** MLflow for model versioning, hyperparameters, and metrics. Data versioning via DVC or Delta Lake snapshots.

---

## Step 8: Evaluation Metrics

**Offline Metrics:**
- Demand/Supply Forecasting: RMSE, MAE, MAPE per hex per time horizon. Weighted by hex importance (high-demand hexes matter more).
- RL Optimizer: Simulated reward (completed trip rate, revenue) under the new policy vs. baseline. Off-policy evaluation metrics (CIPS, DR estimator).

**Online Metrics (Business KPIs):**
- **Primary:** Completed trip rate (% of requests that result in a completed trip).
- **Rider-side:** P50/P95 wait time (ETA to pickup), surge frequency and magnitude.
- **Driver-side:** Utilization rate (% time on trip), earnings per online hour, idle time.
- **Platform:** Gross bookings, revenue, incentive spend efficiency ($ incentive per incremental trip).
- **Fairness:** Wait time variance across neighborhoods/demographics; driver earnings distribution Gini coefficient.
- **System:** Latency p50/p95/p99, throughput (cycles per minute per city).

---

## Step 9: Model Serving (CRITICAL)

**Architecture — Hybrid Batch + Real-Time:**

1. **Near-Real-Time Forecasting Service:**
   - Runs every 1–5 minutes per city.
   - Fetches current supply/demand counts from online feature store (Redis).
   - Runs demand and supply forecast models → produces hex-level predictions for next 5/15/30 min.
   - Latency budget: <500ms per city cycle (not user-facing).

2. **Intervention Optimizer Service:**
   - Consumes forecast outputs + current marketplace state.
   - Runs constrained optimization / RL policy to produce intervention decisions.
   - Outputs: surge multipliers per hex, ranked list of hexes for driver incentives, repositioning heat maps.
   - Latency budget: <1s per city cycle.

3. **Action Dispatcher:**
   - Pushes surge multipliers to the **Pricing Service** (consumed on next ride request).
   - Pushes repositioning suggestions to the **Driver App** via push notifications.
   - Pushes incentive activations to the **Incentive Service**.

4. **Fallback:** If the ML pipeline fails, fall back to **rule-based surge** (simple demand/supply ratio thresholds). Circuit breaker triggers after 3 consecutive failures.

**Caching:** Surge multipliers cached in CDN/edge with 1-min TTL. Driver-side heat maps cached for 2–5 min.

---

## Step 10: Scaling the System

- **Geo-partitioning:** Each city (or metro cluster) runs its own marketplace balance loop independently. This is embarrassingly parallel.
- **Horizontal scaling:** Kubernetes pods per city; autoscale based on city size and QPS.
- **Feature store scaling:** Redis Cluster with sharding by H3 hex prefix. Hot hexes (airports, downtown) get dedicated shards.
- **Model serving:** ONNX Runtime for forecast models → optimized inference. Batch inference across all hexes in a city simultaneously (vectorized).
- **Global coordinator:** A lightweight service ensures global constraints (total incentive budget) are respected across cities.

---

## Step 11: Monitoring & Observability

**Data Monitoring:**
- Track feature distributions hourly. Alert on drift (KL divergence > threshold) for key features (demand count, driver count).
- Monitor data freshness — if GPS pings are delayed >30s, alert.

**Model Monitoring:**
- Compare predicted vs. actual demand/supply per hex (rolling MAPE tracked hourly).
- Monitor intervention effectiveness: did surge reduce wait time? Did repositioning nudges increase supply in deficit areas?
- Track prediction calibration — are predicted demand quantiles well-calibrated?

**System Monitoring:**
- Latency of each pipeline stage (feature fetch, inference, optimization, dispatch).
- Error rates, fallback trigger frequency.
- Dashboard: city-level marketplace health (supply/demand ratio, wait time, surge %) updated every minute.

**Alerting:** PagerDuty integration for: model accuracy degradation >20%, fallback activated, latency >5s, data pipeline delay >5min.

---

## Step 12: Feedback Loop

- Every completed/failed trip feeds back into the data pipeline within seconds.
- Demand/supply forecast models are retrained daily on fresh data → captures evolving city dynamics.
- RL optimizer receives reward signals (completed trips, revenue) with a 15–30 min delay → policy updated weekly.
- **Bias mitigation:** Monitor for feedback loops where surge pricing suppresses demand in certain areas, leading to less data → worse predictions → more aggressive surge. Counter with exploration (occasionally reduce surge in flagged hexes to collect unbiased demand data).

---

## Step 13: Experimentation (A/B Testing)

**Challenge:** Marketplace interventions have **network effects** — changing surge in one hex affects neighboring hexes. Traditional user-level A/B tests are invalid.

**Approach:**
- **Switchback experiments:** Alternate between control and treatment policies in the same city over time intervals (e.g., 30-min blocks). Requires careful debiasing for time-of-day effects.
- **Geo-based splits:** Treat different cities or metro sub-regions as independent units. Assign control/treatment at the geo level.
- **Synthetic control:** For city-level rollouts, use synthetic control methods (matching treated cities to a weighted combination of untreated cities).

**Metrics tracking:** Pre-register primary metrics (completed trip rate, wait time, driver utilization). Run for 2–4 weeks minimum. Require p-value < 0.05 with Bonferroni correction for multiple comparisons.

---

## Step 14: Failure Modes & Edge Cases

- **Cold start — new city launch:** No historical data. Use transfer learning from similar cities (population, density, transit infrastructure). Start with rule-based surge, collect data for 2–4 weeks, then activate ML.
- **Extreme events:** Concerts, natural disasters, New Year's Eve. Demand spikes 10–50x. Models trained on normal data underpredict. Solution: event-aware features + manual override capability for ops teams.
- **Supply shocks:** Mass driver offline events (app outage, protest, weather). Fallback to aggressive surge to attract remaining drivers + suppress low-priority demand.
- **Gaming/adversarial behavior:** Drivers colluding to go offline simultaneously to trigger surge. Detect via anomaly detection on driver online/offline patterns per hex. Flag and suppress artificial surge.
- **Data leakage:** Don't use current surge level as a feature for demand prediction (surge suppresses demand — using it creates circular dependency). Use lagged surge instead.
- **Fairness:** Ensure surge doesn't disproportionately affect lower-income neighborhoods. Monitor surge frequency and magnitude by census tract income level. Apply surge caps in flagged areas.

---

## Step 15: Trade-offs Discussion

| Trade-off | Option A | Option B | Decision |
|-----------|----------|----------|----------|
| **Accuracy vs Latency** | Complex GNN (better spatial modeling) | LightGBM (faster inference) | Start with LightGBM; upgrade to GNN for top-20 cities where accuracy gains justify compute |
| **Batch vs Real-time** | 5-min update cycle | Per-request optimization | 1–5 min cycle is sufficient; per-request is overkill and adds latency to ride requests |
| **Rule-based vs ML optimization** | Interpretable, debuggable rules | RL finds non-obvious strategies | Hybrid: rules as guardrails/constraints, ML for fine-tuning within bounds |
| **Global vs Local models** | One global model with city embeddings | Per-city models | Per-city for top-50 cities (enough data); global model with fine-tuning for long-tail cities |
| **Rider experience vs Revenue** | Lower surge → more completed trips | Higher surge → more revenue per trip | Multi-objective optimization with configurable weights; business sets the Pareto trade-off |

---

## Step 16: Iterative Improvements

1. **V1 (Baseline):** Rule-based surge (demand/supply ratio thresholds) + LightGBM demand forecasting. Ship in weeks.
2. **V2:** Add supply forecasting, move to constrained optimization for surge. Incorporate weather and event features.
3. **V3:** Spatio-temporal GNN for forecasting. Joint optimization across surge + incentives + repositioning.
4. **V4:** RL-based optimizer trained in simulation. Personalized driver nudges (suggest repositioning based on individual driver's preferences and location).
5. **V5:** Multi-objective RL balancing rider satisfaction, driver earnings, and platform revenue with tunable weights. Incorporate long-term effects (driver retention, rider churn).
6. **Ongoing:** Causal inference to measure true intervention effects. Explore contextual bandits for incentive amount optimization. Cross-product balancing (UberX vs Uber Black vs Eats).

---

## Summary Table

| Aspect | Details |
|--------|---------|
| **Problem Type** | Multi-objective optimization with forecasting sub-components (regression + constrained RL) |
| **Input / Output** | Input: Real-time supply/demand per H3 hex, contextual features → Output: Surge multipliers, driver repositioning nudges, incentive allocations per hex |
| **Key Features** | Historical demand/supply patterns, real-time driver/request counts, temporal features, weather, events, spatial neighbor signals, current intervention state |
| **Model Choice** | LightGBM → Spatio-temporal GNN (forecasting); Constrained optimization → Contextual RL (intervention) |
| **Serving Mode** | Near-real-time (1–5 min cycle per city); not per-request but per-marketplace-tick |
| **Key Metrics (Offline)** | RMSE/MAPE for demand/supply forecasts; simulated reward for RL policy (OPE) |
| **Key Metrics (Online)** | Completed trip rate, P50/P95 rider wait time, driver utilization, gross bookings, incentive efficiency |
| **Latency Requirement** | <1s per city optimization cycle; surge values cached and served to pricing service in <10ms |
