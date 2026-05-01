# Solution: Design a Surge Pricing / Dynamic Pricing System for Uber

## Step 0: Problem Clarification

Before designing, let's clarify the scope:

- **What are we building?** A system that dynamically adjusts ride prices in real time based on supply-demand imbalances. When demand exceeds supply in a geographic area, the price multiplier increases to incentivize more drivers to come online and moderate rider demand. When supply is abundant, the multiplier returns to 1.0x (base price).
- **Problem type:** This is a multi-component ML system combining **demand forecasting** (regression/time-series), **supply forecasting** (regression/time-series), and **price optimization** (regression or reinforcement learning). The ML models predict supply-demand conditions, and an optimization layer determines the optimal surge multiplier.
- **Business goals:**
  - **Marketplace balance:** Ensure riders can find rides even during peak times by attracting more drivers.
  - **Revenue optimization:** Maximize platform revenue while maintaining acceptable rider conversion.
  - **Driver incentives:** Higher prices during peak times increase driver earnings, encouraging them to drive when needed most.
  - **Rider experience:** Minimize situations where riders cannot get a ride at all (availability is valued more than low price).
- **Users:** Riders (see surge multiplier before booking), drivers (see surge zones on their map), internal teams (marketplace ops, finance, pricing strategy).
- **Constraints:**
  - **Latency:** Surge multiplier must be computed and served in < 200ms per price request (shown on the rider's fare estimate screen).
  - **Freshness:** Surge multipliers should update every 1-2 minutes to reflect real-time supply-demand changes.
  - **Scale:** Hundreds of cities, each divided into thousands of hexagonal zones. Multipliers computed per-zone, per-minute.
  - **Regulatory:** Some jurisdictions cap surge multipliers (e.g., 2x-5x max during emergencies). System must enforce per-region caps.
  - **Fairness:** Surge should not disproportionately impact specific neighborhoods or demographics.
- **Input:** Real-time supply (active drivers per zone), real-time demand (ride requests per zone), contextual signals (time, weather, events), historical patterns.
- **Output:** A surge multiplier per geographic zone (e.g., 1.0x, 1.3x, 2.1x) applied to the base fare.
- **Success metrics:**
  - *ML:* MAE/MAPE of demand and supply forecasts; accuracy of predicted optimal multiplier.
  - *Business:* Rider request fulfillment rate, average rider wait time during surge, driver online rate response to surge, revenue per ride, rider conversion rate (% who book after seeing surge price), rider churn rate, driver earnings during surge periods.

---

## Step 1: Problem Formulation

### Decomposition into ML Sub-Problems

Surge pricing is not a single ML model --- it is a **pipeline of forecasting models feeding into a pricing optimization layer.**

1. **Demand Forecasting Model:** Predict the number of ride requests per geographic zone (H3 hex) for the next 5-15 minutes. This is a **spatiotemporal regression/time-series forecasting** problem.
   - Why: Knowing future demand allows proactive surge pricing (raise prices before demand peaks, not after riders are already frustrated).

2. **Supply Forecasting Model:** Predict the number of available drivers per H3 hex for the next 5-15 minutes. Also **spatiotemporal regression/time-series forecasting**.
   - Why: Supply responds to surge with a lag (drivers take 5-15 minutes to reposition). The system must anticipate supply changes to avoid over-surging or under-surging.

3. **Price Elasticity Model:** Estimate how sensitive riders are to price changes --- `P(rider books | surge_multiplier, context)`. This is a **regression or classification** problem.
   - Why: If riders in a zone are highly price-sensitive, a small surge suffices to shed demand. If they are price-insensitive (e.g., airport pickups, late night), surge must be higher to balance the market.

4. **Driver Response Model:** Estimate how many additional drivers will come online or reposition in response to a given surge multiplier --- `delta_supply = f(surge_multiplier, context)`. This is a **regression** problem.
   - Why: Surge pricing works by attracting supply. If we can model how drivers respond, we can set the right multiplier to close the supply-demand gap.

5. **Surge Optimization Layer:** Given demand forecast, supply forecast, price elasticity, and driver response models, compute the optimal surge multiplier per zone that maximizes a marketplace objective function.
   - This can be formulated as:
     - **V1: Rule-based / analytical optimization** (closed-form solution from supply-demand ratio).
     - **V2: Constrained optimization** (maximize objective subject to constraints using ML predictions).
     - **V3: Reinforcement learning** (learn a pricing policy that optimizes long-term marketplace health).

### Objective Function

The surge optimization should maximize a composite marketplace objective:

```
Maximize: SUM over all zones z of:
    w1 * fulfillment_rate(z)          // Maximize ride availability
  + w2 * revenue(z)                   // Maximize platform revenue
  + w3 * driver_earnings_gain(z)      // Incentivize driver supply
  - w4 * rider_churn_cost(z)          // Penalize excessive surge that drives riders away
  - w5 * spatial_discontinuity(z)     // Penalize large price jumps between adjacent zones

Subject to:
  - surge_multiplier(z) >= 1.0        // No discount below base price
  - surge_multiplier(z) <= max_cap(z) // Per-region regulatory caps
  - spatial_smoothness constraints     // Adjacent zones should not have wildly different multipliers
```

---

## Step 2: System Overview (High-Level Architecture)

```
[Rider App] --> [API Gateway] --> [Pricing Service]
                                       |
                         +-------------+-------------+
                         |             |             |
                   [Surge Engine] [Feature Store] [ML Model Service]
                         |          (Online)         |
                   [Optimization    |          [Model Registry]
                    Solver]         |               |
                         +----------+----------+----+
                                    |
                           [Surge Multiplier Response]

Real-Time Pipelines:
[GPS Pings] --> [Kafka] --> [Flink] --> [Supply Aggregator] --> [Online Feature Store (Redis)]
[Ride Requests] --> [Kafka] --> [Flink] --> [Demand Aggregator] --> [Online Feature Store (Redis)]

Offline:
[Historical Trips + Supply/Demand Logs] --> [Spark] --> [Feature Engineering] --> [Training Pipeline]
                                                               |                        |
                                                         [Feature Store           [Model Registry]
                                                          (Offline)]
                                                               |
                                                     [Monitoring & Evaluation Dashboard]

Surge Update Loop (every 1-2 minutes):
[Surge Compute Job] reads from [Online Feature Store]
    --> [Demand Forecast Model] + [Supply Forecast Model]
    --> [Optimization Solver] (with elasticity + driver response models)
    --> [Surge Multiplier Map] stored in [Redis/CDN]
    --> [Pricing Service] reads latest multipliers per zone
```

### Key Components:
1. **Real-Time Aggregation (Flink):** Aggregates GPS pings and ride requests into per-zone supply/demand counts every minute.
2. **Feature Store (Redis + Hive):** Online store for real-time features; offline store for training data.
3. **ML Model Service:** Hosts demand/supply forecasters, elasticity model, driver response model.
4. **Surge Optimization Solver:** Computes optimal multiplier per zone using ML predictions + constraints.
5. **Surge Multiplier Map (Redis):** Pre-computed multiplier per H3 hex, refreshed every 1-2 minutes. Pricing service reads from here.
6. **Pricing Service:** Combines base fare + surge multiplier for each ride request.

---

## Step 3: Data Collection

### Primary Data Sources

| Data Source | Type | Refresh Rate | Purpose |
|---|---|---|---|
| **GPS pings from drivers** | Streaming | Every 1-4 seconds | Real-time supply tracking per zone |
| **Ride requests** | Streaming | Real-time | Real-time demand signal per zone |
| **Trip completion logs** | Batch/streaming | After trip ends | Revenue, duration, completion labels |
| **Rider booking decisions** | Streaming | Real-time | Did rider book after seeing surge? (price elasticity labels) |
| **Driver online/offline events** | Streaming | Real-time | Driver response to surge (came online, went offline, repositioned) |
| **Historical supply/demand** | Batch | Daily | Training demand/supply forecasters |
| **Weather data** | Streaming/batch | Hourly | Contextual feature (rain -> more demand, fewer drivers) |
| **Event calendars** | Batch | Weekly | Concerts, sports, holidays -> demand spikes |
| **Surge multiplier history** | Batch | Daily | What multiplier was set, and what was the outcome? (for optimization model training) |
| **Regulatory caps by region** | Batch | As updated | Enforce maximum surge multipliers |

### Label Generation

**Demand forecast labels:**
- Label = actual ride request count per H3 hex per 5-minute bucket. Naturally available; no manual labeling.

**Supply forecast labels:**
- Label = actual available driver count per H3 hex per 5-minute bucket. Derived from GPS aggregation.

**Price elasticity labels:**
- Label = `rider_booked` (1 or 0) given the surge multiplier shown. Derived from the rider funnel: rider saw fare estimate with surge -> booked or abandoned.
- Caution: This is observational data (not experimental). There is confounding --- riders who see high surge also tend to be in high-demand situations with longer wait times. Need to account for this (causal inference or randomized surge experiments).

**Driver response labels:**
- Label = change in supply (delta drivers) in a zone within 10-15 minutes of surge activation.
- Confounding: Supply also changes for non-surge reasons (shift patterns, organic movement). Use quasi-experimental designs or surge randomization data.

---

## Step 4: Data Processing & Storage

### Streaming (Real-Time)

- **Kafka** ingests GPS pings, ride requests, booking decisions, and driver online/offline events.
- **Flink** aggregates these streams:
  - **Supply per zone:** Count of active, available (not on a trip) drivers per H3 hex (resolution 7, ~5 km^2) every minute. Uses K-ring smoothing (average over adjacent hexes) to avoid noisy per-hex counts.
  - **Demand per zone:** Count of ride requests per H3 hex per minute. Also smoothed using K-ring.
  - **Supply-demand ratio:** `supply_count / max(demand_count, 1)` per zone per minute.
  - **Booking rate:** Rolling 5-minute booking conversion rate per zone (riders who booked / riders who opened fare estimate).
- Real-time aggregated features pushed to **Redis** (online feature store) with TTL = 5 minutes.

### Batch Processing (Daily)

- **Spark** on data lake (S3/HDFS):
  - Aggregate historical supply/demand per H3 hex per 5-min bucket.
  - Compute historical surge multipliers and outcomes (fulfillment rate, wait time, revenue, booking rate).
  - Build training datasets by joining supply/demand with weather, events, time features, and surge multiplier history.
  - Compute price elasticity features: historical booking rates at various surge levels per zone/time.
  - Compute driver response features: historical supply change after surge activation per zone.

### Data Quality

- **Supply:** Exclude drivers with stale GPS (> 60 seconds). Exclude drivers with status "on_trip" from available supply (unless they are finishing a trip within 2 minutes).
- **Demand:** Deduplicate ride requests from retries. Exclude bot/test requests.
- **Elasticity data:** Filter out requests where the rider app crashed or had errors (not a genuine decision).
- **Outlier removal:** Cap supply/demand counts at 99th percentile per city to handle GPS glitches.

### Storage

- Raw events: Data lake (S3/HDFS).
- Processed features: Online: Redis cluster. Offline: Hive/Parquet tables.
- Surge multiplier map: Redis (latest) + time-series store (historical, for analysis).
- Model artifacts: Model registry (MLflow).

---

## Step 5: Feature Engineering

### Demand Forecasting Features

**Temporal features:**
- Hour of day, minute of hour (cyclical: sin/cos encoding)
- Day of week, is_weekend, is_holiday
- Minutes since midnight
- Is rush hour (morning/evening peak binary flags)

**Lagged demand features (most predictive):**
- Demand in this zone: last 5 min, last 15 min, last 30 min, last 60 min
- Demand in this zone same time yesterday, same time last week
- Demand rate of change (derivative): `(demand_last_5min - demand_5_to_10min_ago) / demand_5_to_10min_ago`

**Spatial features:**
- H3 hex index (resolution 7) --- used as an embedding or one-hot per city
- Demand in neighboring hexes (K-ring, k=1,2) --- spatial smoothing
- Zone type: airport, downtown, residential, suburban (derived from historical patterns)

**Contextual features:**
- Current weather: is_raining, temperature, visibility
- Active events within 2 km (concerts, sports: binary + event_size)
- Current surge multiplier in this zone (demand is a function of price --- higher surge suppresses demand)
- Is school/university in session

**Supply-side features (demand is affected by supply availability):**
- Current available drivers in zone (riders may not request if they see "no drivers nearby")
- Average ETA shown to riders in zone (long ETAs suppress demand)

### Supply Forecasting Features

**Lagged supply features:**
- Available drivers in this zone: last 5 min, last 15 min, last 30 min, last 60 min
- Supply same time yesterday, same time last week
- Supply rate of change

**Surge-related features:**
- Current surge multiplier in this zone
- Surge multiplier in neighboring zones (drivers reposition toward surge zones)
- Duration of current surge (drivers are more likely to respond to sustained surge)

**Driver behavior features:**
- Number of drivers currently on trips ending near this zone in next 5/10/15 min (pipeline of incoming supply)
- Historical driver shift patterns for this zone and time (batch feature)

**Contextual features:**
- Same temporal and weather features as demand
- Is driver incentive program active (promotions, quests, boosts)

### Price Elasticity Features

- Zone type (airport riders are less elastic; residential riders more elastic)
- Time of day (late night riders less elastic --- no alternatives)
- Rider segment: business vs. personal (inferred from historical behavior)
- Historical booking rate at similar surge levels in this zone/time
- Availability of alternatives: is public transit running? (time-based)
- Current weather (rain -> riders more willing to pay surge)
- Trip distance / estimated fare without surge (riders more elastic on expensive trips)

### Driver Response Features

- Current surge multiplier
- Surge in neighboring zones (relative attractiveness)
- Number of offline drivers near this zone (potential supply pool)
- Historical driver response rate to surge at this multiplier level in this zone/time
- Driver incentive state (quests, bonuses)

### Feature Store Design

- **Online store (Redis):** Real-time supply/demand counts, rolling averages, current surge multipliers, weather. Latency: < 5ms.
- **Offline store (Hive/Parquet):** Historical supply/demand time series, surge outcomes, elasticity data for training. Same computation logic as online to avoid train-serve skew.
- **Feature freshness:** Supply/demand features must be < 1 minute old. Weather features < 1 hour. Event features < 1 day.

---

## Step 6: Model Selection

### Model 1: Demand Forecasting

**Start simple, then iterate:**

1. **Baseline:** Historical average demand for this zone + hour + day_of_week. No ML.
2. **V1 --- Gradient Boosted Trees (LightGBM):**
   - Input: Lagged demand, temporal features, weather, events, zone embeddings.
   - Output: Predicted ride request count for next 5/10/15 minutes.
   - Loss: MAE or Huber loss (robust to outliers).
   - Why: Fast to train, fast inference, handles tabular features well. **Recommended starting point.**
3. **V2 --- Temporal model (LSTM / Transformer):**
   - Input: Sequence of per-zone demand values (last 2 hours) + contextual features.
   - Architecture: LSTM or Temporal Fusion Transformer (TFT) with attention over time steps.
   - Why: Better at capturing temporal patterns and regime changes.
4. **V3 --- Spatiotemporal GNN:**
   - Graph: H3 hexes as nodes, adjacency as edges.
   - Architecture: Graph neural network (spatial) + temporal attention (temporal).
   - Why: Captures spatial spillover (demand in one zone correlates with neighbors).

### Model 2: Supply Forecasting

Same architecture progression as demand forecasting, but different features (supply-specific). Key difference: supply is more "controllable" (responds to surge), so the model must capture the endogenous effect of surge on supply.

### Model 3: Price Elasticity Model

- **V1: Logistic Regression / LightGBM:**
  - Input: Surge multiplier, zone features, time, weather, rider features.
  - Output: `P(rider books | surge_multiplier = x)`.
  - Train on historical fare estimate views with booking outcome.
  - **Causal concern:** Use instrumental variable approaches or leverage randomized surge experiments (where surge was randomly perturbed slightly for a subset of requests) to learn true elasticity rather than spurious correlations.

- **V2: Causal ML (Double ML / Causal Forest):**
  - Use causal inference methods to estimate the causal effect of surge on booking probability, controlling for confounders (demand level, wait time, weather).
  - Why: Observational data conflates surge with demand level. Causal models give better elasticity estimates.

### Model 4: Driver Response Model

- **V1: LightGBM:**
  - Input: Surge multiplier, zone features, time, current offline driver count, competing surge zones.
  - Output: Predicted additional drivers in zone within 10 minutes.
  - Train on historical surge events and observed supply changes.
  - Same causal concerns as elasticity model.

### Surge Optimization Layer

**V1 --- Rule-Based (Recommended Start):**

```
supply_demand_ratio = predicted_supply / max(predicted_demand, 1)

if supply_demand_ratio >= 1.0:
    surge = 1.0  (no surge)
elif supply_demand_ratio >= 0.7:
    surge = 1.0 + (1.0 - supply_demand_ratio) * k1  (mild surge, 1.0-1.5x)
elif supply_demand_ratio >= 0.4:
    surge = 1.5 + (0.7 - supply_demand_ratio) * k2  (moderate surge, 1.5-2.5x)
else:
    surge = 2.5 + (0.4 - supply_demand_ratio) * k3  (heavy surge, 2.5-max)

surge = min(surge, max_cap_for_region)
surge = spatial_smooth(surge, neighboring_zone_surges)  // avoid sharp boundaries
```

Constants k1, k2, k3 are tuned per city via A/B testing.

**V2 --- Optimization-Based:**

For each zone, solve:
```
surge* = argmax_{s in [1.0, max_cap]}
    w1 * fulfillment_rate(demand_forecast, supply_forecast + driver_response(s))
  + w2 * revenue(demand_forecast * booking_rate(s) * base_fare * s)
  - w3 * churn_cost(1 - booking_rate(s))

where:
  booking_rate(s) = elasticity_model(s, context)
  driver_response(s) = response_model(s, context)
```

Solve per zone independently, then apply spatial smoothing.

**V3 --- Reinforcement Learning:**

- State: Supply-demand distribution across all zones + current surge map + time.
- Action: Surge multiplier per zone (discretized to 0.1 increments).
- Reward: `fulfillment_rate * alpha + revenue * beta - churn_cost * gamma`.
- Transition: Supply/demand evolve based on surge (driver response, rider elasticity) + organic changes.
- Algorithm: Proximal Policy Optimization (PPO) or Soft Actor-Critic (SAC) trained in simulation.
- Why RL: Surge in zone A affects supply in zone B (drivers reposition). RL captures these cross-zone, multi-step dynamics.
- Trade-off: Much harder to train, debug, and explain. Requires a high-fidelity marketplace simulator.

**Recommended progression:** V1 (rule-based) -> V2 (optimization with ML components) -> V3 (RL for multi-zone sequential optimization).

---

## Step 7: Training Pipeline

### Demand/Supply Forecasting Models

- **Dataset:** Last 3-6 months of per-zone, per-5-min supply and demand counts. Joined with weather, events, surge history.
- **Split:** Time-based (strict temporal split to avoid leakage).
  - Train: months 1-4, Validation: month 5, Test: month 6.
- **Retraining:** Daily. Supply-demand patterns evolve with city growth, new driver onboarding, and seasonal shifts.
- **Hyperparameter tuning:** Bayesian optimization (Optuna) for GBT; grid search + early stopping for neural models.
- **Distributed training:** Spark-based LightGBM for V1. PyTorch DDP on GPU cluster for V2/V3 neural models.

### Price Elasticity Model

- **Dataset:** Last 6 months of fare estimate views with booking outcomes. Each row: (zone, time, surge_multiplier_shown, rider_features, context, booked: 0/1).
- **Causal data:** Include any randomized surge experiment data (where multiplier was slightly perturbed randomly). Weight these samples higher for causal estimation.
- **Split:** Time-based.
- **Retraining:** Weekly (elasticity changes slowly with market conditions).

### Driver Response Model

- **Dataset:** Historical surge events. Each row: (zone, time, surge_multiplier, features_at_surge_start, delta_supply_10min_later).
- **Split:** Time-based.
- **Retraining:** Weekly.

### Training Infrastructure

```
[Data Lake (S3)] --> [Spark ETL] --> [Training Datasets (Parquet)]
                                          |
                                    [Training Jobs]
                                    (LightGBM: CPU cluster
                                     Neural: GPU cluster with Ray)
                                          |
                                    [Experiment Tracking (MLflow)]
                                          |
                                    [Model Evaluation (offline + backtesting)]
                                          |
                                    [Model Registry]
                                          |
                                    [Staged Rollout (shadow -> canary -> full)]
```

- **Experiment tracking:** MLflow for all hyperparameters, metrics, and model artifacts.
- **Versioning:** Each model versioned with training data date range, feature set version, and code commit.

---

## Step 8: Evaluation Metrics

### Offline Metrics

**Demand/Supply Forecasting:**
- **MAE** (Mean Absolute Error): Primary metric --- error in predicted request/driver count.
- **MAPE** (Mean Absolute Percentage Error): Relative error --- important because a 5-count error in a zone with 10 requests is worse than in a zone with 100.
- **RMSE:** Penalizes large errors (critical for surge --- underestimating a demand spike means under-pricing).
- **Segment-level:** Break down by city, zone type (airport, downtown, suburban), time of day, and event/non-event days.

**Price Elasticity Model:**
- **AUC-ROC:** How well does the model distinguish bookers from non-bookers at various surge levels?
- **Calibration:** Predicted booking probability should match actual booking rate (grouped by surge level).
- **Elasticity curve accuracy:** Compare model's predicted demand curve `D(surge)` against observed data (binned by surge level).

**Driver Response Model:**
- **MAE:** Error in predicted delta_supply.
- **Direction accuracy:** Did the model correctly predict whether supply would increase or decrease?

**Surge Optimization (Backtesting):**
- **Simulation-based evaluation:** Replay historical days through the surge system with the new model vs. the old model.
- Measure: fulfillment rate, average wait time, revenue, rider conversion, supply response.
- This simulation is the **most important offline evaluation** because it captures the full feedback loop (surge -> demand changes -> supply changes -> outcomes).

### Online Metrics

| Metric | Definition | Target Direction |
|---|---|---|
| **Request fulfillment rate** | % of ride requests that result in a completed trip | Maximize (> 90% even during surge) |
| **Average rider wait time during surge** | Pickup ETA during surging periods | Minimize |
| **Surge-to-ride-available time** | Time from surge activation to sufficient supply | Minimize (< 10 min) |
| **Rider booking conversion during surge** | % of riders who book after seeing surge price | Monitor (not too low) |
| **Rider churn / abandonment rate** | % of riders who leave the app after seeing surge | Minimize |
| **Driver online rate response** | % increase in drivers online within 10 min of surge | Maximize |
| **Revenue per ride** | Average platform revenue during surge periods | Maximize |
| **Surge accuracy** | % of zones where surge correctly matched actual imbalance | Maximize |
| **Over-surge rate** | % of time surge was active but supply-demand was balanced | Minimize |
| **Under-surge rate** | % of time supply-demand was imbalanced but no/insufficient surge | Minimize |
| **Spatial smoothness** | Average absolute surge difference between adjacent zones | Minimize (< 0.3x) |

### Offline != Online

A model with great forecasting accuracy offline may produce poor surge decisions online due to:
- **Feedback loops:** Surge itself changes demand and supply, which changes the conditions the model predicted.
- **Behavioral dynamics:** Real drivers and riders respond to surge in complex ways not fully captured in historical data.
- A/B testing is essential to validate real-world impact.

---

## Step 9: Model Serving (CRITICAL)

### Surge Computation Architecture

Unlike ETA (computed per-request), surge multipliers are **pre-computed per zone on a fixed schedule** (every 1-2 minutes) and then looked up per-request. This is critical for consistency and efficiency.

**Surge computation cycle (every 1-2 minutes):**

```
1. [Surge Compute Job] triggers (cron every 1 min)
2. Read latest supply/demand features from [Online Feature Store (Redis)]
   - Per H3 hex: current supply, demand, rolling averages, weather, events
3. Run [Demand Forecast Model] for all zones -> predicted demand next 5/10/15 min
   - Batch inference: all zones in one forward pass (~50ms for GBT)
4. Run [Supply Forecast Model] for all zones -> predicted supply next 5/10/15 min
   - Batch inference: ~50ms
5. Run [Optimization Solver] per zone:
   - Input: predicted supply, predicted demand, elasticity model, driver response model, constraints
   - Output: optimal surge multiplier per zone
   - With spatial smoothing across adjacent zones
   - Total: ~100ms for all zones in a city
6. Write updated [Surge Multiplier Map] to [Redis]
   - Key: city:h3_hex_index -> Value: surge_multiplier, timestamp
   - TTL: 3 minutes (stale multiplier is better than no multiplier)
7. Optionally push to CDN for rider app pre-fetch
```

**Total computation time: < 500ms per city per cycle.** Well within the 1-minute refresh interval.

### Request-Time Flow

When a rider requests a fare estimate:

```
1. Rider requests fare estimate (pickup, dropoff)
2. [Pricing Service] receives request
3. Lookup surge multiplier for pickup H3 hex from [Redis]: ~1ms
4. Compute base fare (distance * per_mile_rate + time * per_minute_rate + base_fee)
5. Final fare = base_fare * surge_multiplier
6. Return fare estimate + surge multiplier to rider app: total < 50ms
```

**Key advantage:** No ML inference at request time. Surge multipliers are pre-computed and cached. This keeps pricing latency extremely low and decouples pricing latency from ML model complexity.

### Fallback Strategy

| Failure Mode | Fallback |
|---|---|
| ML models fail / Surge Compute Job fails | Use last known surge multiplier (stale by up to 3 min). If > 5 min stale, fall back to simple rule: `surge = max(1.0, demand_count / supply_count)` computed from raw Redis counts. |
| Feature store (Redis) down | Use flat surge = 1.0 for affected zones. Alert immediately. |
| Surge multiplier map (Redis) unavailable | Pricing service caches last known map locally with 5-min TTL. |
| Optimization solver produces unreasonable values | Clamp output to [1.0, max_cap]. Alert on values outside expected range (e.g., multiplier jumps > 1.0 in a single cycle). |

**Circuit breaker:** If the Surge Compute Job fails 3 consecutive cycles, switch to heuristic mode and page on-call.

---

## Step 10: Scaling the System

### Scale Estimates

For a global deployment:
- **Cities:** ~600 cities worldwide.
- **Zones per city:** ~1,000-10,000 H3 hexes (resolution 7) depending on city size.
- **Total zones:** ~2 million globally.
- **Surge compute frequency:** Every 1 minute per city.
- **ML inference load:** ~2 million demand + 2 million supply predictions per minute (batched per city).
- **Pricing requests:** Tens of thousands per second globally (but surge lookup is just a Redis GET, trivially scalable).
- **Feature store writes:** ~2 million zone-level feature updates per minute.

### Scaling Strategies

1. **Geographic sharding:** Each city (or city cluster) runs its own independent Surge Compute Job. No cross-city dependencies. This is embarrassingly parallel.

2. **Batch inference per city:** All zones in a city are scored in a single batched forward pass. For LightGBM with 5,000 zones, inference takes ~50ms on a single CPU core.

3. **Redis cluster:** Partition by city/region. Each region's Redis handles ~100K zone multipliers. Read QPS is high (pricing requests) but writes are low (once per minute per zone).

4. **Flink parallelism:** Supply/demand aggregation Flink jobs are sharded by city. Each city's GPS pings and ride requests are routed to dedicated Flink subtasks.

5. **Auto-scaling:** Surge Compute Jobs are stateless and idempotent. If a job is slow, a redundant instance can take over. Kubernetes CronJob with HPA.

6. **CDN pre-fetch:** For the rider app's "surge heatmap" view, push the surge map to CDN. Riders see approximate surge without hitting backend. Actual fare estimate uses real-time Redis lookup.

---

## Step 11: Monitoring & Observability

### Data Monitoring

- **Supply/demand feature freshness:** Alert if real-time supply or demand counts for a city are > 2 minutes stale. This could mean the Flink pipeline is lagging.
- **Feature distribution drift:** Monitor supply/demand distributions per city. Alert on sudden shifts (e.g., demand drops to 0 in a busy city at 5 PM --- likely a data issue, not real).
- **GPS data quality:** Monitor fraction of active drivers with stale GPS (> 60s). If > 10%, supply counts are unreliable.

### Model Monitoring

- **Forecast accuracy (rolling):** Continuously compare predicted demand/supply (from 5 minutes ago) with actual demand/supply now. Track MAE, MAPE per city, per hour.
- **Prediction distribution:** Monitor mean/variance of predicted demand and surge multipliers. Sudden shifts indicate model or data issues.
- **Elasticity model calibration:** Weekly check that predicted booking rates match actual rates, bucketed by surge level.

### Surge-Specific Monitoring

- **Surge activation frequency:** How often is each zone surging? If a zone surges 90% of the time, the base price may need adjustment (not a modeling issue).
- **Surge response time:** Time from demand spike to surge activation. Should be < 2 minutes. If slow, the pipeline has latency issues.
- **Supply response to surge:** After surge activates, does supply actually increase within 10-15 minutes? If not, surge is not working as intended (driver engagement problem, not ML problem).
- **Surge boundary artifacts:** Monitor complaints from riders who see wildly different prices by walking one block. Check spatial smoothness metric.

### System Monitoring

- Surge Compute Job duration per city (target: < 500ms).
- Redis latency for surge multiplier reads/writes.
- Flink pipeline lag (supply/demand aggregation).
- End-to-end pricing service latency (target: p99 < 200ms).

### Dashboards & Alerts

| Alert | Trigger | Severity |
|---|---|---|
| Surge Compute Job failure | 2 consecutive failures for a city | P1 |
| Demand forecast accuracy degradation | City-level MAPE > 2x baseline for 1 hour | P2 |
| Supply data staleness | > 3 min stale for a major city | P1 |
| Over-surge (demand < supply but surge > 1.5) | Sustained for > 5 min | P2 |
| Under-surge (fulfillment rate < 70% but no surge) | Sustained for > 5 min | P2 |
| Surge multiplier spike | Any zone jumps > 2x in a single cycle | P3 (investigate) |
| Rider conversion drops | City-level conversion drops > 20% vs. same time last week | P2 |

---

## Step 12: Feedback Loop

### Short-Term Feedback (Real-Time)

- **Demand response:** After surge is activated, observe how ride requests change (should decrease if riders are elastic). Use this to validate and update the elasticity model.
- **Supply response:** After surge is activated, observe driver arrivals in the zone. Use this to validate and update the driver response model.
- **Surge outcome:** After surge → supply arrives → surge deactivates → measure fulfillment rate, wait times. This is the ground truth for whether the surge multiplier was correct.

### Medium-Term Feedback (Daily/Weekly)

- **Retrain demand/supply forecasters daily** on the latest data to capture evolving patterns (new neighborhoods, changed commute patterns).
- **Retrain elasticity and driver response models weekly** (slower-changing dynamics).
- **A/B test surge algorithm changes** at least monthly to validate improvements.

### Avoiding Feedback Loops and Bias

**Critical issue: Surge is endogenous.** The surge multiplier changes the very demand and supply it was designed to predict. This creates a feedback loop:

1. Model predicts high demand -> sets high surge -> demand drops (because riders leave) -> model thinks demand was lower than predicted -> learns to under-predict demand.

**Mitigation strategies:**

- **Log the counterfactual:** Record what demand/supply *would have been* absent surge. Use pre-surge demand rates (extrapolated from the minutes before surge activated) as the "organic demand" label, not the post-surge suppressed demand.
- **Randomized surge experiments:** Periodically perturb the surge multiplier randomly (within a small range) to collect unbiased causal data on elasticity and driver response. This is expensive (suboptimal pricing) but essential for learning true causal effects.
- **Separate organic vs. surge-influenced models:** Train the demand forecaster on "organic demand" (demand at base price), and use the elasticity model separately to predict how demand changes with surge. This decomposition avoids conflating organic demand trends with surge-induced changes.

---

## Step 13: Experimentation (A/B Testing)

### Challenges for Surge A/B Testing

Surge pricing has strong **marketplace interference effects:**
- Surge in zone A affects supply in zone B (drivers reposition).
- Random rider-level assignment is invalid because all riders in a zone see the same surge.
- Zone-level randomization creates boundary effects (riders walk to adjacent non-surge zone).

### Experiment Design

**Approach 1: Switchback Experiments (Recommended)**
- Divide time into 30-minute windows.
- Randomly assign each window in a city to treatment (new surge model) or control (old model).
- All requests within a window get the same algorithm.
- Pros: Eliminates spatial interference within each time window.
- Cons: Higher variance (need more data), temporal carryover effects (drivers repositioned during treatment window carry into control window).

**Approach 2: City-Level Experiments**
- Assign entire cities to treatment or control.
- Pros: No within-city interference.
- Cons: High variance (cities differ), requires many cities.

**Approach 3: Synthetic Control**
- Apply new model in one city, use a matched "synthetic control" city (or weighted combination of cities) as the counterfactual.
- Useful when you have few cities to experiment with.

### Experiment Flow

1. **Offline backtesting:** Replay 30 days of historical data through old vs. new surge model. Compare simulated outcomes.
2. **Shadow mode (1 week):** Run new model in parallel, log its decisions, but serve old model's multipliers. Compare offline.
3. **Canary (1 week):** Deploy new model in 1-2 small cities. Monitor for regressions.
4. **Switchback experiment (2-4 weeks):** In 5-10 major cities, randomize time windows. Full statistical analysis.
5. **Ramp-up:** 25% of cities -> 50% -> 100%, monitoring at each stage.

### Metrics & Guardrails

**Primary metric:** Rider request fulfillment rate.
**Secondary metrics:** Revenue per ride, average wait time during surge, driver online rate, booking conversion.
**Guardrails (must not regress):**
- Rider conversion rate must not drop > 2%.
- Average surge multiplier must not increase > 10% (avoid over-surging).
- No city should see fulfillment rate drop > 3%.
- P95 rider wait time during surge must not exceed 15 minutes.

---

## Step 14: Failure Modes & Edge Cases

| Edge Case | Challenge | Mitigation |
|---|---|---|
| **Mass events (concert/game ending)** | Sudden demand spike of 10-50x normal in minutes. Standard forecast models may not anticipate the magnitude. | Use event calendar as a feature. For known large events, pre-set minimum surge multiplier before event ends. Train separate "event" demand models with event-specific features (venue capacity, end time). |
| **Natural disasters / emergencies** | Extreme demand spike + supply drop (drivers flee). Regulatory caps may apply. | Hard-cap surge at regulatory limit (often 1.0x or 2x during declared emergencies). Alert ops team. Switch to FIFO queue if supply is near-zero. |
| **Surge oscillation** | Surge activates -> drivers arrive -> surge deactivates -> drivers leave -> surge re-activates (ping-pong). | Add hysteresis: require supply-demand ratio to exceed 1.2 before deactivating surge (not just 1.0). Gradually ramp surge down over 3-5 minutes rather than instant deactivation. |
| **Surge boundary gaming** | Riders walk to adjacent non-surge zone to avoid higher price. Drivers hover at surge zone boundary. | Spatial smoothing: ensure adjacent zones have surge multipliers within 0.3x of each other. Use overlapping zones for smoothing. |
| **Cold start (new city)** | No historical data for demand/supply forecasting. | Use rule-based surge (V1) with supply-demand ratio. Bootstrap ML models with transfer learning from similar cities. Switch to ML models after 2-4 weeks of data. |
| **Demand forecast failure** | Model consistently over-predicts demand -> over-surge -> riders abandon -> marketplace death spiral. | Monitor forecast accuracy in real time. If MAPE > threshold for > 10 min, fall back to rule-based surge using raw (not predicted) supply-demand counts. |
| **Supply data outage** | GPS pipeline goes down -> system thinks supply is zero -> sets maximum surge everywhere. | Sanity check: if supply drops > 80% in 1 minute across a city, likely a data issue. Hold last known surge multiplier. Alert pipeline on-call. |
| **Late-night sparse data** | Few rides, few drivers -> noisy supply-demand signals -> erratic surge. | Use longer smoothing windows (15-30 min) during off-peak hours. Set minimum sample size: only activate surge if demand > N requests in the zone within the window. |
| **Driver manipulation** | Drivers coordinate to go offline simultaneously to trigger surge, then come back online at higher prices. | Detect anomalous patterns: sudden supply drop in a zone with no organic cause. Rate-limit driver online/offline toggles. Use driver-level fraud detection. |
| **Surge stacking with promotions** | Marketing runs a promo code while surge is active -> combined effect makes ride too cheap or confusing. | Pricing service checks promo + surge interaction. Either cap combined discount or disable promos during surge. |

---

## Step 15: Trade-offs Discussion

| Trade-off | Option A | Option B | Recommendation |
|-----------|----------|----------|----------------|
| **Reactive vs. Predictive surge** | React to current supply-demand ratio (simple, transparent) | Predict future supply-demand and pre-surge (proactive) | Predictive (V2). Reactive surge is always late --- by the time you detect imbalance, riders are already waiting. Predictive surge activates before the peak. |
| **Granularity: Fine zones vs. Coarse zones** | H3 resolution 9 (~0.1 km^2): precise but noisy, boundary issues | H3 resolution 7 (~5 km^2): stable but coarse, riders see different prices nearby | Resolution 7 with spatial smoothing. Fine zones create jarring price differences for riders a block apart. Coarse zones + smoothing balances precision and UX. |
| **Update frequency: 30s vs. 2 min** | 30-second updates: more responsive | 2-minute updates: more stable, less oscillation | 1-2 minutes. More frequent updates cause oscillation and confuse riders (price changes while they're deciding). Stability is valued. |
| **Transparency: Show surge reason vs. just multiplier** | Show "3 riders, 1 driver nearby" | Just show "1.8x surge" | Show multiplier + brief reason. Uber has found that transparency increases rider acceptance of surge pricing. |
| **Max surge cap: High vs. Low** | High cap (5x-10x): better marketplace balance during extreme events | Low cap (2x-3x): better rider experience, less PR risk | City-dependent. Dense cities with good transit alternatives: lower cap (3x). Suburban/no-alternative areas: higher cap (5x). Emergency: enforce regulatory cap. |
| **Rule-based vs. ML-based surge** | Rule-based: transparent, predictable, easy to debug | ML-based: more accurate, adapts automatically, harder to explain | Start rule-based (V1) for trust and debugging. Move to ML-based (V2) once pipeline is mature and you can A/B test confidently. |
| **Single global model vs. City-specific** | Global model: more data, simpler operations | Per-city models: capture local dynamics (NYC != rural Idaho) | Global model with city-level features + embeddings. Per-city models only for top 10-20 cities if meaningful accuracy gain. |
| **Aggressive surge (higher multipliers, shorter durations) vs. Moderate surge (lower multipliers, longer durations)** | Aggressive: attracts supply faster, clears demand faster | Moderate: less rider sticker shock, more predictable | Moderate with predictive activation. Start surge earlier at lower levels rather than waiting and surging hard. |

---

## Step 16: Iterative Improvements

1. **Better demand features:** Integrate app-open events (users opening the Uber app is a leading indicator of demand, even before they request a ride). Integrate search queries and destination trends.

2. **Personalized surge communication:** Show riders estimated time until surge ends ("surge expected to drop in ~8 minutes"). This is powered by the supply forecast model and reduces rider frustration.

3. **Driver-side surge optimization:** Instead of showing all drivers the same surge map, personalize surge incentives --- show specific drivers targeted surge bonuses to reposition to specific zones where they would have the most impact.

4. **Uncertainty-aware pricing:** Instead of a point estimate for the optimal multiplier, compute a confidence interval. When uncertain (sparse data, novel situation), be conservative (lower surge) to avoid over-pricing. Use quantile regression or ensemble variance.

5. **Multi-product surge:** Different surge multipliers for UberX, UberXL, UberPool, UberBlack. Pool rides have different elasticity (price-sensitive riders). Black car riders are less elastic.

6. **Cross-zone optimization with RL:** Move from per-zone independent optimization to city-wide RL that optimizes surge across all zones simultaneously, accounting for driver repositioning dynamics.

7. **Surge + dispatch co-optimization:** Today, surge pricing and dispatch matching are separate systems. Co-optimizing them (e.g., dispatch considers which zone a driver will be in after dropoff and the surge state there) can improve global marketplace efficiency.

8. **Explainable surge:** Build SHAP-based explanations for why a zone is surging ("demand up 40% due to rain, supply down 20% due to shift change"). This helps ops teams debug and builds rider trust.

9. **Anti-manipulation ML:** Train an anomaly detection model to detect coordinated driver manipulation (mass offline events). Automatically flag and suppress surge when manipulation is detected.

10. **Long-term pricing strategy:** Use offline RL to learn a long-horizon pricing policy that optimizes for rider retention and driver loyalty over weeks/months, not just instantaneous marketplace balance.

---

## Summary Table

| Aspect | Details |
|--------|---------|
| **Problem Type** | Multi-component: demand/supply forecasting (regression) + price optimization (constrained optimization / RL) |
| **Input / Output** | Real-time supply-demand per zone, contextual signals -> Surge multiplier per geographic zone (1.0x - max_cap) |
| **Key Features** | Lagged supply/demand counts, time-of-day, weather, events, H3 hex embeddings, current surge state, driver behavior features |
| **ML Models** | Demand forecaster (LightGBM -> TFT), Supply forecaster (LightGBM -> TFT), Price elasticity model (causal ML), Driver response model (LightGBM), Optimization solver (rule-based -> constrained opt -> RL) |
| **Serving Mode** | Pre-computed per-zone multipliers (refreshed every 1-2 min via batch inference), stored in Redis, looked up at request time in < 5ms |
| **Key Metrics (Offline)** | Demand/supply forecast MAE/MAPE, elasticity calibration, backtesting fulfillment rate |
| **Key Metrics (Online)** | Fulfillment rate during surge, rider wait time, booking conversion, driver response rate, revenue, over/under-surge rate |
| **Latency Requirement** | Surge compute: < 500ms per city per cycle. Pricing request: < 50ms (Redis lookup) |
| **A/B Testing** | Switchback experiments (time-randomized) to handle marketplace interference |
| **Fallback** | Rule-based surge from raw supply-demand ratio when ML models fail |
| **Scaling Strategy** | Geographic sharding by city, batch inference for all zones per city, Redis cluster for multiplier map |
| **Key Challenges** | Endogenous feedback loops (surge changes what it measures), surge oscillation, spatial boundary effects, driver manipulation, causal estimation of elasticity |
