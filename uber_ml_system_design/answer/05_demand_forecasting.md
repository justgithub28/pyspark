# Solution: Design a Demand Forecasting System for Riders and Drivers

## Step 0: Problem Clarification

Before designing, let's clarify the scope:

- **What are we building?** A system that forecasts rider demand (ride requests) and driver supply (available drivers) across geographic zones and time windows. These forecasts power downstream systems including surge pricing, driver incentives, dispatch optimization, capacity planning, and marketplace balancing.
- **Problem type:** This is a **spatiotemporal time-series forecasting** problem (regression). We predict continuous values --- ride request counts and available driver counts --- per geographic zone per time window, across multiple forecast horizons.
- **Business goals:**
  - **Marketplace efficiency:** Proactively balance supply and demand before imbalances cause long wait times or idle drivers.
  - **Surge pricing:** Feed accurate demand/supply forecasts into the surge pricing engine so multipliers are set proactively, not reactively.
  - **Driver incentives:** Use medium-term forecasts to design driver incentive programs (bonuses, quests, positioning nudges) that steer supply to where it will be needed.
  - **Capacity planning:** Use long-term forecasts for staffing, fleet planning, new city launches, and budgeting.
  - **Dispatch optimization:** Short-term supply forecasts help the dispatch system "save" nearby drivers for imminent demand rather than greedily assigning them to distant rides.
- **Users:** Surge pricing engine (automated consumer), dispatch system (automated consumer), driver incentive platform (product/ops teams), marketplace ops team (manual dashboards), capacity planning team (weekly/monthly planning).
- **Constraints:**
  - **Latency (short-term forecasts):** Must produce city-wide forecasts in < 500ms per cycle (consumed by surge engine every 1-2 minutes).
  - **Freshness:** Short-term forecasts must use features no more than 1-2 minutes stale. Medium/long-term forecasts can tolerate hourly or daily staleness.
  - **Scale:** ~600 cities worldwide, each divided into 1,000-10,000 H3 hexagonal zones. Total ~2-5 million zone-time predictions per cycle.
  - **Accuracy at the tails:** Forecasting average demand is easy; forecasting demand spikes (events, weather, holidays) is what matters most for marketplace health.
  - **Multi-horizon:** The system must serve short-term (5-30 min), medium-term (1-24 hours), and long-term (days-weeks) forecasts with different accuracy/freshness trade-offs.
- **Input:** Historical and real-time ride requests, GPS pings from drivers, weather data, event calendars, time/date features, city metadata, current surge state.
- **Output:** Predicted ride request count and predicted available driver count per H3 hex per time bucket (5-min, 1-hour, or 1-day granularity depending on horizon).
- **Success metrics:**
  - *ML:* MAE, MAPE, RMSE of demand/supply forecasts per zone per time bucket. Weighted heavily toward peak hours and event periods.
  - *Business:* Downstream impact --- surge pricing accuracy (over-surge/under-surge rate), rider wait time, driver utilization, fulfillment rate, incentive program ROI, capacity planning accuracy.

---

## Step 1: Problem Formulation

### ML Problem Type

This is **supervised regression** on spatiotemporal time-series data. For each geographic zone and future time window, we predict a continuous count (ride requests or available drivers).

### Decomposition into Sub-Problems

The demand forecasting system is not a single model --- it is a **family of models across forecast horizons and prediction targets:**

1. **Short-Term Demand Forecaster (5-30 min ahead):**
   - Primary consumer: Surge pricing engine, dispatch optimization.
   - Input: Real-time demand in last 5/15/30/60 min, lagged supply, weather, time features, current surge state.
   - Output: Predicted ride requests per H3 hex (resolution 7) per 5-min bucket for the next 30 minutes (6 buckets).
   - Refresh: Every 1-2 minutes.
   - **This is the highest-stakes model** --- small errors cause over-surge or under-surge.

2. **Short-Term Supply Forecaster (5-30 min ahead):**
   - Primary consumer: Surge pricing engine, dispatch optimization.
   - Input: Real-time driver counts, drivers en route (finishing trips), surge state (drivers reposition toward surge), shift patterns.
   - Output: Predicted available drivers per H3 hex per 5-min bucket for the next 30 minutes.
   - Key difference from demand: Supply is partially "controllable" (responds to surge, incentives). The model must capture this endogenous feedback.

3. **Medium-Term Demand Forecaster (1-24 hours ahead):**
   - Primary consumer: Driver incentive platform, marketplace ops.
   - Input: Historical patterns, day-of-week, events, weather forecast, city growth trends.
   - Output: Predicted ride requests per H3 hex (resolution 6, coarser) per 1-hour bucket for the next 24 hours.
   - Refresh: Every hour.
   - Accuracy requirement is lower per-bucket but must capture daily patterns (morning rush, evening rush, weekend patterns).

4. **Long-Term Demand Forecaster (days to weeks ahead):**
   - Primary consumer: Capacity planning, budgeting, new market analysis.
   - Input: Historical trends, seasonal patterns, city population/growth data, macro events (holidays, school schedules).
   - Output: Predicted daily ride requests per city or per coarse zone (resolution 4-5).
   - Refresh: Daily or weekly.

5. **Anomaly/Event Demand Model (optional, advanced):**
   - Specialized model for large events (concerts, sports, holidays) that cause demand spikes outside normal patterns.
   - Input: Event metadata (type, capacity, start/end time, location), historical demand during similar events.
   - Output: Demand uplift multiplier per zone around the event venue and time window.
   - This can be a separate model or an additive component layered on top of the base forecasters.

### Objective Function

For each forecaster, the training objective is:

```
Minimize: (1/N) * SUM over all (zone, time_bucket) of L(y_predicted, y_actual)

Where L is:
  - Huber loss (robust to outliers) for general forecasting
  - Asymmetric loss for surge-critical forecasts:
    w_under * max(0, y_actual - y_predicted)^2  +  w_over * max(0, y_predicted - y_actual)^2

    where w_under > w_over (under-predicting demand is worse than over-predicting,
    because under-prediction leads to under-surge and rider wait times)
```

**Why asymmetric loss?** Under-predicting a demand spike means the surge engine does not activate in time, causing riders to wait and drivers to be overwhelmed. Over-predicting demand triggers unnecessary surge, which suppresses some demand but is less harmful than unmet demand. The asymmetry should be tunable per city/product.

---

## Step 2: System Overview (High-Level Architecture)

```
=============================================================================
                    DEMAND FORECASTING SYSTEM ARCHITECTURE
=============================================================================

REAL-TIME DATA INGESTION
========================
[Ride Requests]  [GPS Pings]  [Driver Events]  [Weather API]  [Event Feed]
      |               |              |                |              |
      v               v              v                v              v
  [  Kafka Cluster  ] <--- unified event bus for all streaming data
      |               |              |
      v               v              v
  [  Apache Flink (Stream Processing)  ]
      |                        |
      |  Aggregates per H3     |  Aggregates per H3
      |  hex per minute:       |  hex per minute:
      |  - ride request count  |  - available driver count
      |  - rolling averages    |  - drivers finishing trips nearby
      |  - rate of change      |  - driver online/offline events
      v                        v
  [  Online Feature Store (Redis / Palette)  ]
      |                              |
      |  Consumed by:                |  Consumed by:
      v                              v
  [Short-Term Demand      [Short-Term Supply
   Forecaster]             Forecaster]
      |                         |
      +-------+    +------------+
              |    |
              v    v
  [  Forecast Output Store (Redis)  ]  <--- per-zone forecasts, refreshed every 1-2 min
              |
     +--------+--------+--------+
     |        |        |        |
     v        v        v        v
  [Surge   [Dispatch [Driver  [Marketplace
  Pricing   System]  Incentive  Ops
  Engine]            Platform]  Dashboard]


BATCH DATA PIPELINE
====================
[Data Lake (S3 / HDFS)]
      |
      | Historical trips, GPS, weather, events, surge logs
      v
  [  Apache Spark (Batch Processing)  ]
      |                        |                         |
      | Build training         | Build training          | Build training
      | datasets for           | datasets for            | datasets for
      | short-term models      | medium-term models      | long-term models
      v                        v                         v
  [  Offline Feature Store (Hive / Palette)  ]
      |
      v
  [  Training Pipeline (Michelangelo)  ]
      |                    |                    |
      v                    v                    v
  [Short-Term          [Medium-Term         [Long-Term
   Models]              Models]              Models]
      |                    |                    |
      v                    v                    v
  [  Model Registry (MLflow / Michelangelo)  ]
      |
      v
  [  Model Evaluation & Backtesting  ]
      |
      v
  [  Staged Rollout (shadow -> canary -> production)  ]


MEDIUM/LONG-TERM FORECAST SERVING
===================================
[Batch Forecast Job (hourly/daily)]
      |
      | Reads from offline feature store + weather forecast API
      v
  [Medium-Term Forecaster]  -->  [Forecast Store (database/Hive)]
      |                                    |
  [Long-Term Forecaster]   -->  [Forecast Store (database/Hive)]
                                           |
                                    +------+------+
                                    |             |
                                    v             v
                              [Incentive     [Capacity
                               Platform]     Planning
                                              Dashboard]


MONITORING
==========
[All Components] --> [Metrics / Logs] --> [Monitoring Dashboard (Grafana)]
                                                |
                                          [Alerting (PagerDuty)]
```

### Key Components

1. **Kafka + Flink (Real-Time Aggregation):** Ingests GPS pings, ride requests, and driver events. Flink aggregates them into per-H3-hex, per-minute supply/demand counts and rolling statistics. This is the heartbeat of the system.
2. **Online Feature Store (Redis / Palette):** Serves real-time features to the short-term forecasters with < 5ms latency. Features include current demand/supply counts, rolling averages, rate of change, weather, and surge state.
3. **Offline Feature Store (Hive / Palette):** Stores historical features for training and batch forecasting. Same computation logic as the online store to prevent train-serve skew.
4. **Short-Term Forecasters:** Run every 1-2 minutes per city, producing 5-min-bucket forecasts for the next 30 minutes. Deployed as batch-inference jobs (not per-request inference).
5. **Medium/Long-Term Forecasters:** Run hourly or daily as batch jobs. Results stored in a database for downstream consumption by incentive platform and capacity planning.
6. **Forecast Output Store (Redis):** Stores the latest short-term forecasts per zone. Downstream consumers (surge engine, dispatch) read from here.
7. **Training Pipeline (Michelangelo):** Uber's ML platform handles data ingestion, feature computation, model training, evaluation, and deployment.
8. **Monitoring (Grafana + PagerDuty):** Tracks forecast accuracy, pipeline freshness, model drift, and system health.

---

## Step 3: Data Collection

### Primary Data Sources

| Data Source | Type | Refresh Rate | Purpose |
|---|---|---|---|
| **Ride requests** | Streaming | Real-time | Primary demand signal --- count of ride requests per zone per time bucket |
| **GPS pings from drivers** | Streaming | Every 1-4 seconds | Real-time supply tracking --- count of available drivers per zone |
| **Driver online/offline events** | Streaming | Real-time | Supply changes --- drivers starting/ending shifts |
| **Trip completion logs** | Streaming/batch | After each trip | Historical demand ground truth, driver repositioning after dropoff |
| **Historical demand/supply** | Batch | Daily | Training data for all forecasters |
| **Weather data (current)** | Streaming | Every 15-60 min | Short-term demand feature (rain increases demand, decreases supply) |
| **Weather forecast** | Batch/API | Hourly | Medium/long-term feature (forecasted rain tomorrow affects tomorrow's demand) |
| **Event calendars** | Batch | Daily/weekly | Concerts, sports, conferences, holidays --- demand spike predictors |
| **Surge multiplier history** | Streaming/batch | Real-time + daily | Current surge suppresses demand --- must account for this in forecasting |
| **City metadata** | Batch | Monthly | Population, transit availability, city type (dense/suburban), timezone |
| **Public transit schedules** | Batch | Weekly | Transit disruptions or late-night service gaps drive demand spikes |
| **App open/search events** | Streaming | Real-time | Leading indicator of demand: user opens app or searches before requesting |
| **Driver incentive state** | Batch | Daily | Active quests/bonuses affect supply patterns |

### Label Generation

**Demand labels:**
- Label = actual ride request count per H3 hex per time bucket (5-min for short-term, 1-hour for medium-term, 1-day for long-term).
- Naturally available from ride request logs. No manual labeling required.
- **Deduplication:** A single rider may submit multiple requests (retries, cancellations + re-requests). Deduplicate by rider_id within a short window (e.g., 2 min) to count distinct demand events.

**Supply labels:**
- Label = count of available (not on-trip, not offline) drivers per H3 hex per time bucket.
- Derived from GPS ping aggregation + driver status events.
- **Subtlety:** "Available" means the driver is online, not currently on a trip, and has a recent GPS ping (< 60 seconds). Drivers with stale GPS are excluded.

**Organic demand labels (for surge-aware models):**
- Raw demand is suppressed during surge (riders leave due to high prices). To train a model that predicts "organic" demand (what demand would be at base price), we need to de-bias the labels.
- Approach: Use pre-surge demand rate (from the 5-10 min before surge activated) extrapolated forward. Or use elasticity model estimates: `organic_demand = observed_demand / booking_rate(surge_multiplier)`.
- This is critical for avoiding the feedback loop where the model under-predicts demand because it trains on surge-suppressed demand.

### Data Privacy

- GPS pings are aggregated to H3 hex level; individual driver trajectories are not stored for forecasting.
- Rider-level data is aggregated to zone-level counts; no PII in the forecasting pipeline.
- Comply with GDPR: data retention policies on raw GPS and ride request logs.

---

## Step 4: Data Processing & Storage

### Streaming Pipeline (Real-Time)

- **Kafka** ingests all real-time event streams: ride requests, GPS pings, driver online/offline events, app open events.
- **Flink** performs real-time aggregation:

  **Demand aggregation (per H3 hex resolution 7, per minute):**
  - `demand_count_1min`: Ride requests in this hex in the last 1 minute.
  - `demand_count_5min`: Rolling 5-minute ride request count.
  - `demand_count_15min`: Rolling 15-minute ride request count.
  - `demand_count_30min`, `demand_count_60min`: Longer rolling windows.
  - `demand_rate_of_change`: `(demand_5min - demand_5_to_10min_ago) / max(demand_5_to_10min_ago, 1)`.
  - `demand_neighbor_avg`: Average demand across K-ring neighbors (k=1) for spatial smoothing.

  **Supply aggregation (per H3 hex resolution 7, per minute):**
  - `supply_count`: Available drivers in this hex right now.
  - `supply_count_5min_avg`: Rolling 5-minute average available drivers.
  - `supply_incoming`: Drivers currently on trips whose estimated dropoff is within this hex in the next 5/10/15 minutes (incoming pipeline supply).
  - `supply_rate_of_change`: Rate of change in supply.
  - `supply_neighbor_avg`: Average supply in K-ring neighbors.

  **Context aggregation:**
  - `current_surge`: Current surge multiplier for this hex (from the surge engine).
  - `app_opens_5min`: Number of app-open events in this hex in the last 5 minutes (leading demand indicator).

- Aggregated features are pushed to **Redis (online feature store / Palette)** with TTL = 5 minutes.

### Batch Pipeline (Daily/Hourly)

- **Spark** on data lake (S3/HDFS):
  - Aggregate historical demand/supply per H3 hex per 5-min bucket (for short-term training data).
  - Aggregate per H3 hex per 1-hour bucket (for medium-term training data).
  - Aggregate per city per day (for long-term training data).
  - Join with weather history, event calendars, surge multiplier history, and driver incentive data.
  - Compute historical statistics: same-hour-last-week demand, same-day-last-year demand, zone-level demand distributions.
  - Build point-in-time correct training datasets: for each (zone, time) sample, only include features that were available at prediction time (no future leakage).

### Data Quality

- **Demand:** Deduplicate ride requests by rider_id within 2-min windows. Exclude bot/test accounts. Cap at 99.5th percentile per city to handle spikes from test traffic or data errors.
- **Supply:** Exclude drivers with GPS older than 60 seconds. Exclude drivers marked "offline" or "on_trip" unless trip ending within 2 minutes. Validate that supply counts are physically plausible (a single hex cannot have more drivers than some city-level maximum).
- **GPS quality:** Filter jumps > 100m in < 1 second (GPS noise). Interpolate gaps for drivers in tunnels.
- **Missing data:** If weather API is down, use last known weather (< 1 hour stale) or historical average for this hour/month. If event data is missing, treat as "no event."
- **Timezone handling:** All timestamps normalized to local timezone of the city. This is critical because demand patterns are local-time-driven (rush hour is 5 PM local, not UTC).

### Storage

| Store | Technology | Content | Access Pattern |
|---|---|---|---|
| Raw events | S3 / HDFS (data lake) | GPS pings, ride requests, driver events | Write-heavy, batch read for training |
| Online features | Redis cluster (Palette) | Real-time demand/supply counts, rolling stats | Read by short-term forecasters every 1-2 min, < 5ms |
| Offline features | Hive / Parquet (Palette) | Historical features for training | Read by Spark training jobs |
| Short-term forecasts | Redis | Per-zone forecasts for next 30 min | Read by surge engine, dispatch; refreshed every 1-2 min |
| Medium/long-term forecasts | PostgreSQL / Hive | Per-zone forecasts for next 24h / 7 days | Read by incentive platform, dashboards; refreshed hourly/daily |
| Model artifacts | Model registry (MLflow / Michelangelo) | Trained model weights, metadata | Read at deployment time |

---

## Step 5: Feature Engineering

### Short-Term Demand Forecasting Features

**A. Lagged Demand Features (Most Predictive)**

| Feature | Description | Computation |
|---|---|---|
| `demand_last_5min` | Ride requests in this zone in the last 5 minutes | Flink rolling count |
| `demand_last_15min` | Ride requests in the last 15 minutes | Flink rolling count |
| `demand_last_30min` | Ride requests in the last 30 minutes | Flink rolling count |
| `demand_last_60min` | Ride requests in the last 60 minutes | Flink rolling count |
| `demand_rate_of_change` | % change in demand: (last_5min - prev_5min) / prev_5min | Flink derived |
| `demand_acceleration` | Rate of change of rate of change (second derivative) | Flink derived |
| `demand_same_time_yesterday` | Demand at this zone and hour yesterday | Offline feature, joined at serving time |
| `demand_same_time_last_week` | Demand at this zone, same hour, same day of week, last week | Offline feature |
| `demand_7day_avg_this_hour` | Average demand at this zone and hour over the last 7 days | Offline feature |

**B. Spatial Features**

| Feature | Description | Computation |
|---|---|---|
| `h3_hex_id` | H3 hexagonal index at resolution 7 (~5.16 km^2 area) | Derived from lat/lon |
| `h3_hex_embedding` | Learned embedding vector for each hex (captures zone "personality") | Trained jointly with model or pre-trained |
| `demand_neighbor_ring1` | Average demand in 6 adjacent hexes (K-ring k=1) | Flink spatial aggregation |
| `demand_neighbor_ring2` | Average demand in hexes at K-ring k=2 (12 hexes) | Flink spatial aggregation |
| `demand_spatial_gradient` | Difference between this hex's demand and neighbor average | Derived |
| `zone_type` | Categorical: airport, downtown, residential, suburban, industrial | Pre-computed from historical patterns |
| `poi_density` | Points of interest density (restaurants, offices, transit stops) in hex | Pre-computed, static |
| `h3_resolution_6_demand` | Aggregated demand at parent hex (resolution 6, ~36 km^2) | Flink hierarchical aggregation |

**C. Temporal Features**

| Feature | Description | Encoding |
|---|---|---|
| `hour_of_day` | 0-23 | Cyclical: sin(2*pi*h/24), cos(2*pi*h/24) |
| `minute_of_hour` | 0-59 | Cyclical: sin(2*pi*m/60), cos(2*pi*m/60) |
| `day_of_week` | 0-6 (Mon-Sun) | Cyclical: sin(2*pi*d/7), cos(2*pi*d/7) |
| `is_weekend` | Boolean | Binary |
| `is_holiday` | Boolean (country/city-specific holidays) | Binary |
| `is_rush_hour` | Boolean (7-9 AM or 5-7 PM local) | Binary |
| `minutes_since_midnight` | 0-1439 | Normalized 0-1 |
| `is_month_end` | Last 3 days of month (payday effects) | Binary |

**D. Contextual Features**

| Feature | Description | Source |
|---|---|---|
| `is_raining` | Binary: is it currently raining? | Weather API |
| `temperature` | Current temperature in Celsius | Weather API |
| `precipitation_intensity` | mm/hour | Weather API |
| `visibility_km` | Current visibility | Weather API |
| `active_event_nearby` | Binary: is there a large event within 2 km of this hex? | Event calendar |
| `event_type` | Categorical: concert, sports, conference, none | Event calendar |
| `event_capacity` | Venue capacity of nearby event | Event calendar |
| `minutes_to_event_end` | Minutes until the nearby event ends (if applicable) | Event calendar |
| `current_surge_multiplier` | Current surge price in this hex | Surge engine |
| `avg_eta_shown` | Average pickup ETA shown to riders in this zone (long ETA suppresses demand) | Dispatch system |

**E. Supply-Side Features (Demand is Affected by Supply)**

| Feature | Description | Rationale |
|---|---|---|
| `supply_count` | Current available drivers in zone | Low supply -> longer ETAs shown -> demand suppression |
| `supply_incoming_5min` | Drivers finishing trips near this zone in next 5 min | Leading supply signal |
| `supply_demand_ratio` | supply_count / max(demand_last_5min, 1) | Captures current marketplace state |

### Short-Term Supply Forecasting Features

All temporal and contextual features from above, plus:

| Feature | Description | Rationale |
|---|---|---|
| `supply_last_5min` | Available drivers in this zone last 5 min | Direct lag |
| `supply_last_15min` | Available drivers last 15 min | Trend |
| `supply_last_60min` | Available drivers last 60 min | Longer trend |
| `supply_rate_of_change` | % change in supply last 5 min vs. prev 5 min | Momentum |
| `supply_same_time_yesterday` | Supply at this zone/hour yesterday | Cyclic pattern |
| `supply_same_time_last_week` | Supply same zone/hour/day last week | Weekly cycle |
| `current_surge_multiplier` | Current surge in this zone | Drivers reposition toward surge |
| `surge_in_neighbors` | Average surge in K-ring k=1 neighbors | Drivers may move to adjacent surge zones |
| `surge_duration_minutes` | How long current surge has been active | Sustained surge attracts more supply |
| `drivers_finishing_trip_5min` | Drivers whose trips end in this hex within 5 min | Predictable incoming supply |
| `drivers_finishing_trip_10min` | Same, within 10 min | Slightly further out |
| `drivers_finishing_trip_15min` | Same, within 15 min | Even further out |
| `driver_incentive_active` | Is a bonus/quest active in this zone? | Incentives attract supply |
| `offline_drivers_nearby` | Count of recently offline drivers whose last known location is near this hex | Potential supply pool that could come online |

### Medium/Long-Term Forecasting Features

For hourly and daily forecasts, replace real-time lagged features with:
- Historical demand at this zone/hour/day (lag 1 day, lag 7 days, lag 28 days).
- Seasonal decomposition: trend component, weekly seasonality, annual seasonality.
- Weather **forecast** (not current weather).
- Known upcoming events with metadata.
- City growth rate (new signups, population growth).
- School/university schedule (in session vs. break).
- Public transit status (planned disruptions).

### Feature Store Design (Palette)

- **Online store (Redis):** All real-time features (lagged demand/supply counts, rolling averages, current weather, current surge). Keyed by `city:h3_hex_id`. Latency: < 5ms. TTL: 5 minutes.
- **Offline store (Hive/Parquet):** Historical features for training. Point-in-time correct: each training sample only includes features available at the prediction timestamp (no future leakage).
- **Feature consistency:** The Flink aggregation logic that produces online features is the same code (or logically equivalent) as the Spark aggregation logic that produces offline features. This is enforced through Palette's shared feature definitions. **Train-serve skew from inconsistent feature computation is the #1 silent killer of ML systems.**
- **Feature freshness requirements:**

| Feature Category | Maximum Staleness |
|---|---|
| Demand/supply counts | 2 minutes |
| Rate of change | 2 minutes |
| Weather (current) | 1 hour |
| Event status | 1 day |
| Surge multiplier | 2 minutes |
| Historical statistics | 1 day |

---

## Step 6: Model Selection

### Demand Forecasting Models

**Start simple, then iterate:**

1. **Baseline: Historical Average + Rules**
   - Prediction = average demand for this (zone, hour_of_day, day_of_week) from last 4 weeks.
   - Apply manual multipliers for known events, rain, holidays.
   - No ML. Useful as a sanity check and fallback.
   - **Expected MAPE: 30-40%** (high because it cannot capture real-time dynamics).

2. **V1 --- Gradient Boosted Trees (LightGBM):**
   - Input: All features from Step 5 (lagged demand, temporal, spatial, contextual, supply-side).
   - Output: Predicted demand count for the next 5-min bucket (or multi-output for 6 buckets = next 30 min).
   - Loss: Huber loss (robust to outliers from events/anomalies).
   - Per-city model (top 20 cities) + global model (remaining cities with city embeddings).
   - Pros: Fast training (minutes), fast inference (< 5ms per city batch), interpretable (SHAP values), handles tabular features naturally, robust to missing values.
   - Cons: Cannot natively model sequential temporal dependencies or spatial structure.
   - **This is the recommended production starting point.** Expected MAPE: 15-25%.

3. **V2 --- Deep Neural Network with Temporal Attention:**
   - Architecture: Feed the last 2 hours of per-zone demand as a sequence into a **Temporal Fusion Transformer (TFT)** or LSTM with attention.
   - Static features (zone type, hex embedding) are concatenated via a gating mechanism.
   - Multi-horizon output: predict next 6 time steps (5-min each) in one forward pass.
   - Loss: Quantile regression loss (predict 10th, 50th, 90th percentiles for uncertainty estimation).
   - Pros: Better at capturing temporal regime changes (e.g., demand transitioning from calm to spike). Provides uncertainty estimates. Can model complex temporal dynamics.
   - Cons: Higher training cost (GPU required), higher inference latency (~20-50ms), less interpretable.
   - Expected MAPE: 12-20%.

4. **V3 --- Spatiotemporal Graph Neural Network (ST-GNN):**
   - Architecture: H3 hexes as nodes in a graph. Edges connect adjacent hexes (K-ring k=1).
   - Each node has a temporal feature sequence (last 2 hours of demand).
   - Model: **Spatial layer** (Graph Attention Network / GCN) captures how demand in one zone relates to neighbors. **Temporal layer** (Transformer / LSTM) captures time dynamics. Alternating ST blocks.
   - Why: Demand is spatially correlated. A concert ending in hex A causes a demand wave that propagates to neighboring hexes B, C, D as attendees walk out and spread. Standard models treat each hex independently. A GNN models this spatial propagation naturally.
   - Cons: Complex to train and serve. Requires defining and maintaining the graph structure. Harder to debug.
   - Expected MAPE: 10-18%.

5. **V4 --- Ensemble (Production Recommendation):**
   - Blend V1 (LightGBM) and V2 (TFT) or V3 (ST-GNN) predictions.
   - Use LightGBM as the primary model. Use the neural model as a "correction" layer, especially during event periods or rapid demand shifts.
   - Stacking: Train a simple linear model on top of V1 and V2/V3 predictions + a confidence signal.
   - Why: Ensembles are consistently the top performers in forecasting competitions (M5, Kaggle). The GBT captures tabular feature interactions; the neural model captures temporal/spatial dynamics. Together, they cover each other's weaknesses.

### Supply Forecasting Models

Same architecture progression as demand, but with supply-specific features. Key modeling difference:

- **Supply responds to surge** --- the model must capture the feedback effect. Include current and recent surge multipliers as features. During training, be aware that historical supply was influenced by historical surge decisions.
- **Supply is more structured** --- driver shifts follow patterns (e.g., many drivers go online at 7 AM, offline at 10 PM). Supply has stronger periodic signals than demand.
- **Incoming supply is predictable** --- drivers currently on trips have a known ETA to their dropoff location. This "pipeline supply" is a very strong short-term feature.

**Recommendation:** Start with LightGBM (V1) for supply. The pipeline supply feature (`drivers_finishing_trip_Xmin`) alone provides a strong baseline for short-term supply forecasting.

---

## Step 7: Training Pipeline

### Dataset Construction

**Short-term models:**
- **Data range:** Last 3-6 months of per-zone, per-5-min demand/supply counts.
- **Joins:** Each (zone, timestamp) sample joined with weather at that time, active events, surge state, and all lagged features computed as they would have been at prediction time (point-in-time correctness).
- **Sampling:** Include all time periods, but up-weight event periods and demand spikes (these are the hardest and most impactful to get right). Use stratified sampling to ensure adequate representation of: weekday/weekend, peak/off-peak, event/non-event, rain/no-rain.
- **Size:** For a city like NYC with ~5,000 H3 hexes at 5-min resolution: 5,000 zones x 288 buckets/day x 180 days = ~260 million samples per city.

**Medium-term models:**
- Per-zone, per-1-hour data for the last 12 months.
- Include seasonal patterns and year-over-year trends.

**Long-term models:**
- Per-city, per-day data for the last 2-3 years.

### Train/Validation/Test Splits

- **Strictly time-based splits** (no random splitting --- would leak future information):
  - Train: months 1-4 (or weeks 1-16)
  - Validation: month 5 (weeks 17-20)
  - Test: month 6 (weeks 21-24)
- **Why time-based?** In production, the model always predicts the future from past data. Random splits would allow the model to "see" future patterns during training, inflating offline metrics.

### Retraining Cadence

| Model | Retraining Frequency | Rationale |
|---|---|---|
| Short-term demand/supply (LightGBM) | **Daily** | Demand patterns evolve with city growth, new POIs, road changes, and shifting user demographics. Daily retraining keeps the model fresh. |
| Short-term demand/supply (Neural) | **Weekly** | Neural models are more expensive to train (GPU hours). Weekly is a good balance of freshness vs. cost. |
| Medium-term demand | **Weekly** | Hourly patterns shift slowly. Weekly retraining captures gradual trends. |
| Long-term demand | **Monthly** | Daily/weekly patterns are stable over months. Monthly retraining suffices. |

### Distributed Training

- **LightGBM (V1):** Distributed LightGBM on Spark cluster. Training time for one city: ~10-30 minutes on 20 CPU cores.
- **Neural models (V2/V3):** PyTorch distributed training using **Horovod** (Uber's open-source distributed deep learning library) on GPU cluster (4-8 GPUs per city model). Training time: 2-6 hours per city.
- **Global model alternative:** Train a single global model across all cities using city embeddings. More data-efficient. Distributed across 16-32 GPUs with Horovod data parallelism.

### Experiment Tracking

- **Michelangelo** (Uber's ML platform) for end-to-end experiment management: dataset versioning, hyperparameter tracking, metric logging, model artifact storage.
- Each training run logged with: training data date range, feature set version, hyperparameters, offline metrics (MAE, MAPE, RMSE), and code commit hash.
- **MLflow** integration for experiment comparison dashboards.

### Training Infrastructure Diagram

```
[Data Lake (S3)]
      |
  [Spark ETL]  ---> [Training Datasets (Parquet, point-in-time correct)]
      |                         |
      |                   [Feature Store (Palette)]
      |                         |
      +-------------------------+
                |
          [Training Orchestrator (Airflow / Michelangelo)]
                |
      +---------+---------+
      |                   |
  [LightGBM Jobs      [PyTorch Jobs
   (CPU cluster)]      (GPU cluster, Horovod)]
      |                   |
      +----+         +----+
           |         |
    [Experiment Tracking (MLflow / Michelangelo)]
           |         |
    [Offline Evaluation + Backtesting]
           |
    [Model Registry]
           |
    [Staged Rollout: shadow -> canary -> production]
```

---

## Step 8: Evaluation Metrics

### Offline Metrics

**Primary metrics (per forecast horizon, per city):**

| Metric | Formula | Purpose |
|---|---|---|
| **MAE** | mean(\|y_pred - y_actual\|) | Absolute error in predicted count. Easy to interpret: "on average, forecast is off by X rides." |
| **MAPE** | mean(\|y_pred - y_actual\| / max(y_actual, 1)) * 100 | Relative error. Critical because a 5-ride error in a zone with 10 requests is far worse than in a zone with 100 requests. |
| **RMSE** | sqrt(mean((y_pred - y_actual)^2)) | Penalizes large errors. Important because demand spike under-predictions (large errors) cause the most downstream damage. |
| **wMAPE** | sum(\|y_pred - y_actual\|) / sum(y_actual) * 100 | Weighted MAPE --- avoids the MAPE inflation from low-demand zones where a single request makes MAPE = 100%. **This is the recommended primary metric.** |

**Segment-level breakdown:** Slice all metrics by:
- City (top 20 individually, rest grouped)
- Time of day (peak vs. off-peak)
- Day of week (weekday vs. weekend)
- Zone type (airport, downtown, residential, suburban)
- Event vs. non-event periods
- Forecast horizon (5 min, 15 min, 30 min)
- Demand level (low: 0-5, medium: 5-20, high: 20+ requests per 5-min bucket)

**Why segment-level matters:** A model with great average MAPE but poor event-period MAPE is failing at precisely the moments that matter most for surge pricing and marketplace health.

**Additional offline evaluations:**
- **Backtesting:** Replay historical periods through the full system (forecast -> surge -> outcomes). Compare new model vs. old model on simulated fulfillment rate, wait time, and revenue. This end-to-end simulation is the most valuable offline evaluation.
- **Prediction interval coverage (for V2/V3):** If the model outputs prediction intervals (10th-90th percentile), verify that ~80% of actual values fall within the interval.

### Online Metrics

| Metric | Definition | Target Direction |
|---|---|---|
| **Forecast MAE (rolling)** | Continuously compare predicted demand/supply (from X minutes ago) with actual counts now | Minimize |
| **Forecast wMAPE (rolling)** | Weighted MAPE computed over rolling 1-hour windows per city | Minimize |
| **Surge accuracy** | % of zones where surge was correctly set (demand-supply imbalance matched by surge level) | Maximize (> 85%) |
| **Over-surge rate** | % of time surge was active but supply was sufficient | Minimize (< 10%) |
| **Under-surge rate** | % of time demand exceeded supply but no/insufficient surge | Minimize (< 5%) |
| **Rider wait time** | Average pickup ETA during high-demand periods | Minimize |
| **Fulfillment rate** | % of ride requests matched with a driver within 5 min | Maximize (> 90%) |
| **Driver utilization** | % of online time a driver is on a trip or en route to pickup | Maximize (> 70%) |
| **Incentive ROI** | Revenue generated per $1 of driver incentive (powered by medium-term forecasts) | Maximize |
| **Capacity planning accuracy** | Predicted weekly demand vs. actual, per city | Within 10% |

### Offline != Online

A model with excellent offline MAE may produce poor downstream outcomes because:
- **Feedback loops:** Demand forecasts feed surge pricing, which changes actual demand. The model trained on "what happened" but production is "what happens given the model's own predictions."
- **Asymmetric impact:** Under-predicting a demand spike has much worse downstream impact than over-predicting. Offline metrics treat errors symmetrically; business impact is asymmetric.
- **Feature freshness:** Offline features are perfectly timed; online features may be 1-2 minutes stale, degrading real-time accuracy.
- **Distribution shift:** Weather APIs, event data, and GPS quality vary in production in ways not captured in historical training data.

**Always A/B test** a new model before full rollout. Offline metrics are necessary but not sufficient.

---

## Step 9: Model Serving (CRITICAL)

### Serving Architecture: Pre-Computed Batch Inference

Unlike per-request inference (e.g., ETA), demand forecasts are **pre-computed on a fixed schedule** and stored for downstream consumption. This is because:
1. All downstream consumers (surge, dispatch, incentives) need the same forecast for a given zone/time.
2. Forecasts are zone-level, not request-level. There is no per-rider customization.
3. Pre-computation decouples forecast latency from downstream service latency.

### Short-Term Forecast Cycle (Every 1-2 Minutes)

```
1. [Forecast Scheduler] triggers (cron every 1 minute per city)
                |
2. Read real-time features from [Online Feature Store (Redis/Palette)]
   - Per H3 hex: demand_last_5min, demand_last_15min, supply_count,
     supply_incoming, surge_multiplier, weather, etc.
   - Batch read for all hexes in a city: ~20-50ms
                |
3. Construct feature matrix: N_hexes x F_features
   - N_hexes ~ 1,000-10,000 per city
                |
4. Run [Demand Forecast Model] batch inference
   - LightGBM: All hexes in one batch: ~10-30ms on CPU
   - Neural (TFT): All hexes in one batch: ~50-100ms on GPU
   - Output: 6 future demand predictions per hex (next 30 min in 5-min buckets)
                |
5. Run [Supply Forecast Model] batch inference
   - Same architecture, same batch: ~10-30ms (LightGBM) or ~50-100ms (neural)
   - Output: 6 future supply predictions per hex
                |
6. Post-processing:
   - Clamp predictions to non-negative values: max(prediction, 0)
   - Spatial smoothing: average with K-ring neighbors (weight 0.7 self, 0.3 neighbors)
   - Apply known event adjustments: if a large event ends in this cycle,
     boost demand in nearby hexes by event-specific multiplier
   - Round to nearest 0.1 (avoid false precision)
                |
7. Write forecasts to [Forecast Output Store (Redis)]
   - Key: city:h3_hex:horizon -> Value: {demand_forecast, supply_forecast, timestamp, model_version}
   - TTL: 5 minutes (stale forecast is better than no forecast)
                |
8. Downstream consumers read from Redis:
   - Surge engine reads demand + supply forecasts -> computes surge multiplier
   - Dispatch system reads supply forecast -> anticipates future supply gaps
```

### Latency Budget

| Step | Latency |
|---|---|
| Feature read from Redis | 20-50 ms |
| Demand model inference (LightGBM, batch) | 10-30 ms |
| Supply model inference (LightGBM, batch) | 10-30 ms |
| Post-processing + spatial smoothing | 5-10 ms |
| Write forecasts to Redis | 10-20 ms |
| **Total per city per cycle** | **55-140 ms** |

Well within the 1-minute refresh interval. Even the neural model variant (add ~100ms for GPU inference) completes in < 300ms.

### Medium/Long-Term Forecast Serving

- **Hourly job (medium-term):** Spark batch job reads from offline feature store + weather forecast API. Runs medium-term model for all zones/hours in the next 24 hours. Writes results to PostgreSQL / Hive table. ~5-15 minutes per city.
- **Daily job (long-term):** Similar batch job for daily forecasts over the next 1-4 weeks. ~10-30 minutes per city.
- These forecasts are consumed by dashboards, incentive platform, and capacity planning tools --- not latency-sensitive.

### Fallback Strategy

| Failure Mode | Fallback |
|---|---|
| **Short-term model fails** | Use last known forecast (up to 5 min stale). If > 5 min stale, fall back to historical average: demand for this zone/hour/day from last 4 weeks. |
| **Feature store (Redis) down** | Use cached features from last successful read (in-memory cache on the forecast job). If > 10 min stale, use historical averages. Alert immediately. |
| **Neural model too slow (GPU contention)** | Fall back to LightGBM model (always available on CPU). The LightGBM model is maintained as a warm standby. |
| **Demand prediction is negative** | Clamp to 0. This can happen with linear models or during zero-demand periods. |
| **Prediction is implausibly high** | Clamp to 3x the historical 99th percentile for this zone/hour. Log for investigation. |
| **New zone with no history** | Use predictions from the parent H3 hex (coarser resolution) scaled by area ratio. Or use the nearest zone with sufficient data. |

**Circuit breaker:** If the forecast job fails 3 consecutive cycles for a city, switch to historical-average mode and page on-call.

### Model Optimization for Production

- **LightGBM:** Already fast. Compile to ONNX for portable, optimized inference. Use ONNX Runtime for batch prediction.
- **Neural models (TFT/ST-GNN):** Export to TorchScript. Run on **Triton Inference Server** with dynamic batching. Quantize to FP16 for 2x speedup on GPU with minimal accuracy loss.
- **Model size:** LightGBM: ~50-200 MB per city. Neural: ~100-500 MB per city. Both fit comfortably in memory.

---

## Step 10: Scaling the System

### Scale Estimates

**Back-of-envelope calculations for global deployment:**

| Dimension | Estimate |
|---|---|
| Cities | ~600 |
| H3 hexes per city (resolution 7) | 1,000-10,000 (avg ~3,000) |
| Total zones globally | ~1.8 million |
| Short-term forecast frequency | Every 1 minute per city |
| Predictions per cycle (demand + supply, 6 horizons each) | 1.8M zones x 12 predictions = ~22 million predictions/min |
| Feature store reads per cycle | ~1.8 million zone-level reads/min |
| Feature store writes (from Flink) | ~1.8 million zone-level writes/min |
| Forecast output store writes per cycle | ~1.8 million writes/min |
| GPS pings ingested | ~500K drivers x 1 ping/4s = ~125K pings/sec |
| Ride requests ingested | ~10K-50K requests/min globally at peak |

### Horizontal Scaling Strategy

1. **Geographic sharding (primary strategy):**
   - Each city runs its own independent forecast pipeline. No cross-city dependencies for short-term forecasts.
   - This is embarrassingly parallel: NYC, London, and Sao Paulo can forecast independently.
   - Shard the Flink aggregation jobs by city. Shard the forecast compute jobs by city. Shard Redis by city prefix.

2. **City-tier scaling:**
   - **Tier 1 (top 20 cities):** Dedicated infrastructure. Per-city LightGBM + neural model. 1-minute forecast cycles. GPU allocation for neural inference.
   - **Tier 2 (next 100 cities):** Shared infrastructure. Global model with city embeddings. 1-minute cycles. CPU-only (LightGBM).
   - **Tier 3 (remaining ~480 cities):** Shared infrastructure. Global model. 2-minute cycles. CPU-only. Coarser spatial resolution (H3 resolution 6).

3. **Batch inference parallelism:**
   - Within a city, all zones are scored in a single batched forward pass. LightGBM handles 10K-sample batches in < 30ms.
   - No need for per-zone inference calls.

4. **Flink scaling:**
   - Flink jobs are sharded by city using Kafka partitioning (GPS pings and ride requests are keyed by city).
   - Each city's aggregation runs on dedicated Flink task slots.
   - Auto-scale Flink parallelism based on GPS ping volume per city.

5. **Redis scaling:**
   - Redis cluster with 6-12 shards per region.
   - Partition by city key prefix.
   - Read QPS is moderate (forecaster reads every 1 min per city, downstream consumers read per-request but that is just a GET).
   - Write QPS is moderate (~1.8M zone writes/min globally, spread across shards).

### Auto-Scaling

- **Forecast jobs:** Run as Kubernetes CronJobs with HPA. If a job for a city takes longer than expected (e.g., due to increased hex count from city expansion), auto-scale the pod resources.
- **Flink:** Adaptive scaling based on Kafka consumer lag. If lag exceeds 30 seconds, add Flink task slots.
- **Redis:** Monitor memory usage and latency. Scale shards horizontally when memory utilization > 70%.

### Cost Optimization

- **Spot instances for training:** Use AWS spot or GCP preemptible instances for daily model retraining. Training jobs are idempotent and can be retried.
- **CPU for inference (default):** LightGBM inference on CPU is fast enough for most cities. Reserve GPU only for Tier 1 cities running neural models.
- **Feature caching:** Cache frequently accessed historical features (same-hour-yesterday, same-hour-last-week) in Redis to avoid recomputing from Hive on every cycle.

---

## Step 11: Monitoring & Observability

### Data Monitoring

| Monitor | Description | Alert Threshold |
|---|---|---|
| **Feature freshness** | Time since last update for each feature in the online store | > 3 min for demand/supply counts |
| **GPS ping volume** | Total GPS pings per city per minute from Flink | Drops > 50% vs. same time yesterday |
| **Ride request volume** | Total ride requests per city per minute | Drops > 50% vs. same time yesterday (likely data issue, not real demand drop) |
| **Feature distribution drift** | KL divergence of demand/supply distributions vs. 7-day rolling baseline | KL divergence > 0.5 |
| **Missing features** | % of zones with missing/null features in a forecast cycle | > 5% of zones |
| **Flink consumer lag** | Kafka consumer lag for supply/demand aggregation topics | > 60 seconds |

### Model Monitoring

| Monitor | Description | Alert Threshold |
|---|---|---|
| **Rolling MAE (per city)** | Compare predicted vs. actual demand every 5 min, rolling 1-hour window | MAE > 2x baseline for > 30 min |
| **Rolling wMAPE (per city)** | Weighted MAPE, rolling 1-hour | wMAPE > 2x baseline for > 30 min |
| **Prediction distribution** | Mean/std of predicted demand across all zones in a city | Mean shifts > 30% vs. same time yesterday |
| **Extreme prediction rate** | % of zones with predictions > 99th historical percentile | > 5% of zones (unless known event) |
| **Model staleness** | Time since model was last retrained | > 48 hours for short-term models |
| **Model version consistency** | All forecast jobs using the expected model version | Version mismatch across cities |
| **Demand vs. supply forecast correlation** | Correlation between demand and supply forecasts per city | If correlation suddenly inverts, likely a data issue |

### System Monitoring

| Monitor | Description | Alert Threshold |
|---|---|---|
| **Forecast job duration** | Time to complete one forecast cycle for a city | > 30 seconds (budget is 60 seconds) |
| **Forecast job success rate** | % of forecast cycles that complete successfully | < 99% per city per hour |
| **Redis read/write latency** | P99 latency for feature reads and forecast writes | > 50ms |
| **Redis memory utilization** | Memory usage per Redis shard | > 80% |
| **Flink checkpoint duration** | Time for Flink state checkpointing | > 30 seconds |
| **GPU utilization (if neural)** | GPU utilization on inference servers | < 10% (waste) or > 90% (contention) |

### Dashboards & Alerts

| Dashboard | Audience | Key Visuals |
|---|---|---|
| **Forecast Accuracy Dashboard** | ML team | Per-city MAE/wMAPE over time, broken down by zone type and hour. Comparison of current vs. previous model. |
| **Marketplace Health Dashboard** | Ops team | Live supply/demand heatmap per city overlaid with forecast heatmap. Fulfillment rate, wait time, surge activation rate. |
| **Pipeline Health Dashboard** | Infra/on-call | Flink lag, Redis latency, forecast job success rate, feature freshness gauges. |
| **Model Drift Dashboard** | ML team | Feature drift (KL divergence), prediction drift, and rolling accuracy by segment. |

| Alert | Trigger | Severity |
|---|---|---|
| Forecast job failure | 2 consecutive failures for a Tier 1 city | P1 |
| Forecast job failure | 3 consecutive failures for a Tier 2/3 city | P2 |
| Demand forecast accuracy degradation | City-level wMAPE > 2x baseline for 1 hour | P2 |
| Feature data staleness | Demand/supply features > 5 min stale for a Tier 1 city | P1 |
| GPS data volume drop | > 50% drop for a city | P1 (likely data pipeline failure, not real) |
| Prediction anomaly | > 10% of zones in a city have demand prediction > 5x historical average (and no known event) | P3 (investigate) |
| Model retraining failure | Daily retraining fails for 2 consecutive days | P2 |

---

## Step 12: Feedback Loop

### Short-Term Feedback (Real-Time, Every 5 Minutes)

- After each 5-minute bucket completes, the actual demand and supply counts become available.
- Compare predicted vs. actual for each zone. This produces a continuous stream of forecast accuracy metrics.
- **Online calibration (advanced):** Maintain a lightweight per-zone bias correction term. If the model consistently over-predicts demand in zone X by 10% for the last 30 minutes, apply a 0.9 multiplicative correction factor in real time. Update this correction factor every 5 minutes using exponential smoothing.
- This short-term correction handles sudden shifts (e.g., event ends early, surprise rain) faster than daily retraining can.

### Medium-Term Feedback (Daily)

- **Daily retraining** of short-term models on the latest 3-6 months of data. This captures evolving patterns: new restaurants, changed commute routes, seasonal shifts.
- **Daily evaluation report:** Automated report comparing yesterday's forecast accuracy across cities, flagging cities/zones/hours where accuracy degraded. ML team reviews weekly.
- **Feature importance monitoring:** Track SHAP feature importances weekly. If a previously important feature (e.g., weather) becomes unimportant, investigate (possible data quality issue).

### Long-Term Feedback (Monthly/Quarterly)

- **Model architecture review:** Monthly review of whether the current model family (LightGBM, TFT) is still appropriate. Compare against newer architectures on a held-out test set.
- **Feature store audit:** Quarterly review of which features are adding value. Remove features with negligible importance to reduce complexity and serving cost.
- **Downstream impact review:** Monthly review of downstream metric impact (surge accuracy, fulfillment rate, incentive ROI). The demand forecasting team's north star is not just MAE but the downstream business metrics.

### Continuous Retraining Pipeline

```
[New trip data arrives daily]
      |
  [Spark: build latest training dataset]
      |
  [Retrain model (LightGBM)]
      |
  [Offline evaluation: compare new vs. current model on last 7 days]
      |
  [Gate: new model wMAPE <= current model wMAPE * 1.02 (no regression)]
      |    |
     PASS  FAIL --> alert ML team, keep current model
      |
  [Shadow deploy: run new model in parallel for 1 day]
      |
  [Compare shadow predictions vs. production predictions]
      |
  [Gate: shadow accuracy >= production accuracy]
      |    |
     PASS  FAIL --> alert ML team, keep current model
      |
  [Promote to production]
```

### Avoiding Feedback Bias

**The endogenous demand problem:**

Demand forecasts feed surge pricing. Surge pricing changes demand (suppresses it). If the model trains on observed (post-surge) demand, it learns to under-predict demand because it only sees surge-suppressed demand during peak periods. This creates a vicious cycle:
1. Model under-predicts demand -> surge engine under-surges -> long rider wait times.
2. Model over-predicts demand (if corrected too aggressively) -> surge engine over-surges -> riders abandon.

**Mitigation strategies:**

1. **Predict organic demand, not observed demand:** Train the model to predict demand *at base price* (no surge). Use the elasticity model separately to compute how surge affects demand. Labels for organic demand are estimated by: `organic_demand = observed_demand / booking_rate_at_surge_level`.

2. **Use pre-surge demand as labels:** For periods when surge was active, use the demand rate from the minutes before surge activated (extrapolated forward) as the "true" demand label.

3. **Include surge as a feature, not just a label correction:** If the model takes current surge state as input, it can learn to "undo" the suppression effect. But be careful: this requires enough variation in surge levels across zones and time to learn the relationship.

4. **Randomized surge experiments:** Periodically perturb surge multipliers randomly within a narrow range for a small fraction of zones. This provides unbiased causal data on how demand responds to price changes.

5. **Separate training windows:** Train on low-surge periods (e.g., early morning, late night) where demand is close to organic, and extrapolate to high-surge periods using the elasticity model.

---

## Step 13: Experimentation / A/B Testing

### Challenges for Forecasting A/B Tests

Demand forecasting is an **upstream model** --- its output is consumed by other systems (surge, dispatch, incentives). This makes A/B testing uniquely challenging:

1. **No direct user-facing outcome:** Unlike a recommendation model, you cannot directly measure "was this forecast good?" from user behavior. You must measure through downstream proxy metrics.
2. **Marketplace interference:** If you serve different forecasts to different zones, the surge engine sets different prices, which causes riders/drivers to shift between zones, contaminating the experiment.
3. **Temporal dependence:** Demand at time T+1 depends on the surge decision at time T, which depends on the forecast at time T. Experiments must account for this causal chain.

### Experiment Design

**Approach 1: Switchback Experiments (Recommended)**

- Divide time into 30-minute windows.
- For each window in a city, randomly assign: treatment (new forecast model feeds surge) or control (old forecast model feeds surge).
- All zones in the city use the same model within a window (no spatial split within a window).
- Measure downstream metrics: fulfillment rate, wait time, surge accuracy, revenue.
- Pros: Eliminates spatial interference. Relatively simple to implement.
- Cons: Temporal carryover (surge in the treatment window affects driver positioning in the control window). Mitigate with "buffer windows" between treatment/control.

**Approach 2: City-Level Experiments**

- Assign entire cities to treatment or control.
- Pair similar cities (e.g., Dallas and Houston, Melbourne and Sydney) and assign one to each arm.
- Pros: No within-city interference or temporal carryover.
- Cons: High variance (cities differ in many ways). Requires many city pairs for statistical power.

**Approach 3: Shadow Mode + Offline Evaluation (Safest Start)**

- Deploy the new model in shadow mode: it produces forecasts that are logged but not consumed by any downstream system.
- Compare shadow forecasts vs. production forecasts vs. actual outcomes offline.
- This measures forecast accuracy directly, but **cannot** measure downstream impact (because the downstream systems never saw the new forecasts).
- Use this as a first gate before live experiments.

### Experiment Flow

```
1. [Offline Backtesting]
   - Replay 30 days of data through old and new forecast models.
   - Simulate surge decisions from each model's forecasts.
   - Compare simulated fulfillment rate, wait time, revenue.
   - Go/No-Go decision.
         |
2. [Shadow Mode (1-2 weeks)]
   - Deploy new model in parallel. Log predictions. Do not consume them.
   - Compare predicted vs. actual for new model vs. production model.
   - Check for anomalies: does the new model produce wildly different forecasts?
         |
3. [Canary (1 week)]
   - Deploy new model live in 1-2 small cities with low-risk profiles.
   - Full monitoring. Compare downstream metrics vs. matched control cities.
         |
4. [Switchback Experiment (2-4 weeks)]
   - Run in 5-10 major cities. Randomize 30-min time windows.
   - Collect sufficient data for statistical significance.
   - Analyze primary and guardrail metrics.
         |
5. [Gradual Rollout]
   - 25% of cities -> 50% -> 100%, monitoring at each stage.
   - Hold back a few control cities for ongoing monitoring.
```

### Metrics & Guardrails

**Primary metric:** Downstream fulfillment rate (% of ride requests matched within 5 minutes).

**Secondary metrics:**
- Forecast wMAPE (direct model quality).
- Average rider wait time during high-demand periods.
- Surge accuracy (over-surge / under-surge rate).
- Revenue per trip.
- Driver utilization.

**Guardrails (must NOT regress):**
- Fulfillment rate must not drop > 1% in any city.
- Average rider wait time must not increase > 30 seconds.
- Over-surge rate must not increase > 5%.
- No individual city should see wMAPE increase > 20%.
- P95 forecast job latency must remain under 500ms.

**Statistical analysis:**
- Use a difference-in-differences estimator for switchback experiments.
- Account for autocorrelation in time-series data (standard t-tests overstate significance).
- Require p < 0.05 with Bonferroni correction for multiple primary metrics.
- Minimum detectable effect: power analysis before experiment to ensure sample size is sufficient to detect a 0.5% change in fulfillment rate.

---

## Step 14: Failure Modes & Edge Cases

| Edge Case | Challenge | Mitigation |
|---|---|---|
| **Mass event ending (concert, sports game)** | 10,000+ people suddenly request rides in a small area. Demand spikes from 10 to 500 in a single hex within minutes. Standard models trained on normal patterns drastically under-predict. | Use event calendar features. Build a specialized event demand model that takes venue capacity, event type, and end time as inputs. Pre-position surge and supply before event ends. Uber actually does this with "event mode." |
| **Sudden weather change** | Unexpected rainstorm starts. Demand surges (people avoiding walking) and supply drops (drivers avoid driving in rain). | Integrate real-time weather with < 15-min update frequency. Train model on weather-demand interactions. Maintain rain-demand multipliers per city from historical data as a fallback correction. |
| **Data pipeline outage** | Flink pipeline goes down --- real-time demand/supply features go stale. Model receives stale features and produces stale forecasts. | Feature freshness monitoring with hard TTLs. If features > 5 min stale, fall back to historical averages. Alert pipeline on-call within 2 minutes. |
| **Holiday / special day demand patterns** | Christmas, New Year's Eve, Super Bowl Sunday --- demand patterns are radically different from normal days but happen only once a year (limited training data). | Maintain a "special day" feature encoding. Cross-city transfer: use last year's NYE data from similar cities. Over-weight special day samples in training. Manual ops overrides for extreme cases. |
| **New city launch (cold start)** | No historical demand data for a brand-new market. Cannot train a local model. | Use transfer learning from similar cities (similar population density, transit availability, culture). Start with rule-based forecasts for the first 2-4 weeks. Gradually transition to ML as local data accumulates. |
| **City-wide outage or anomaly** | Infrastructure issue causes all demand to drop to 0 (app outage), or GPS pipeline doubles supply counts (data bug). | Sanity bounds: if demand drops > 80% or supply doubles in < 2 minutes city-wide, likely a data issue. Hold previous forecasts. Rate-limit forecast changes (max 50% change per cycle). |
| **Surge feedback loop** | Model predicts high demand -> surge activates -> demand drops (price-elastic riders leave) -> model sees lower demand -> next cycle under-predicts -> surge deactivates prematurely. | Predict organic demand (at base price) and use elasticity model for surge adjustment (Step 12). Include surge as an input feature so the model can learn the suppression effect. |
| **Sparse demand zones** | Rural/suburban hexes with 0-2 requests per 5-min bucket. Per-hex models have no signal. Any prediction is noisy. | Aggregate sparse zones to coarser H3 resolution (res 5 or 6). Use hierarchical forecasting: forecast at coarse level, distribute to fine level proportionally. Set minimum demand threshold for surge activation. |
| **Daylight saving time transitions** | Clocks shift 1 hour. Time-based features (hour_of_day) jump. Historical same-hour comparisons are misaligned. | Normalize all timestamps to local time. Explicitly handle DST transitions: on the transition day, use demand_same_time_last_week adjusted by 1 hour. Flag DST days in training data. |
| **COVID-like demand shock** | Pandemic causes 80% demand drop overnight. All historical patterns become irrelevant. Recovery is gradual and non-uniform. | Detect regime change (rolling demand drops > 50% for > 1 week). Increase retraining frequency. Shorten training window to last 2-4 weeks to adapt to the new regime. Rely more on recent lag features than historical patterns. |
| **Competitor launch in a city** | A new ride-hailing competitor launches, causing demand to shift. | Monitor demand trends vs. predictions. If persistent over-prediction (demand lower than forecast), trigger investigation. Adjust training data window. Not a model bug --- a market change. |
| **Multi-modal demand (e.g., UberPool vs. UberX)** | Different ride types have different demand patterns. Pool demand is higher during commute hours; Black demand peaks for airport trips. | Train separate forecast models per ride type (at least for major types: UberX, Pool, Black). Or train one model with ride_type as a feature, producing per-type forecasts. |

---

## Step 15: Trade-offs Discussion

| Trade-off | Option A | Option B | Recommendation |
|---|---|---|---|
| **Reactive vs. Predictive forecasting** | React to current demand (use last 5-min count as forecast). Simple, zero error for "nowcasting." | Predict future demand using ML. More complex but enables proactive surge and positioning. | **Predictive.** Reactive is always late --- by the time you detect a spike, riders are already waiting. The whole point of this system is anticipation. Reactive baseline is useful as a fallback. |
| **Single global model vs. per-city models** | One model trained on all cities with city embeddings. More data, simpler operations. | Separate model per city (or per city tier). Better local fit but more operational overhead. | **Hybrid:** Global model for Tier 2/3 cities. Per-city models for Tier 1 (top 20) where the accuracy gain justifies the cost. Monitor if per-city is actually better --- sometimes global wins due to more data. |
| **H3 resolution: Fine (res 8-9) vs. Coarse (res 6-7)** | Resolution 8/9 (~0.7/0.1 km^2): precise, captures micro-patterns. But many hexes have zero demand, creating sparse and noisy labels. | Resolution 6/7 (~36/5 km^2): stable, sufficient for surge/dispatch decisions, but misses local hotspots. | **Resolution 7** (~5 km^2) for short-term forecasts. Resolution 6 for medium-term. Resolution 4-5 for long-term. Coarser is better for sparser data. Uber's H3 system was designed with resolution 7 as the sweet spot for ride-hailing. |
| **Forecast frequency: 30s vs. 1 min vs. 5 min** | 30-second cycles: most responsive. But higher compute cost and potentially noisier (less data per cycle). | 5-minute cycles: cheaper, smoother. But slower to react to demand changes. | **1-minute cycles** for Tier 1 cities, **2-minute cycles** for others. 1 minute is fast enough to detect surge-worthy spikes (which build over 5-10 min) while avoiding noise. The surge engine's own refresh rate (1-2 min) is the binding constraint. |
| **Point forecast vs. probabilistic forecast** | Point forecast (predicted count): simple, easy for downstream consumers to use. | Probabilistic forecast (prediction intervals, quantiles): captures uncertainty. Allows downstream to make risk-aware decisions. | **Start with point forecasts (V1).** Add probabilistic forecasts (V2) using quantile regression or conformal prediction. The surge engine can use the upper quantile (P90) to be conservative --- set surge based on the pessimistic demand scenario to avoid under-surging. |
| **Retraining daily vs. weekly** | Daily retraining: fresher model, captures recent pattern changes. Higher compute cost. | Weekly retraining: cheaper. But model may go stale if patterns shift (e.g., new road opens, event schedule changes). | **Daily for short-term models** (demand patterns change fast). **Weekly for medium/long-term models** (slower-changing dynamics). Automated quality gates ensure retraining only deploys if the new model is not worse. |
| **LightGBM (fast, interpretable) vs. Neural (accurate, complex)** | LightGBM: < 30ms inference, SHAP interpretability, handles tabular data well, easy to debug. | TFT/ST-GNN: better temporal/spatial modeling, uncertainty estimates, but slower (50-100ms), harder to debug. | **LightGBM as primary model for all cities.** Neural as a secondary model for Tier 1 cities where the accuracy gain is measurable and the infra (GPU) is available. Ensemble if neural adds > 5% wMAPE improvement. |
| **Organic demand vs. observed demand labels** | Train on observed demand (simple, directly available). But biased during surge periods. | Train on estimated organic demand (debiased). Requires elasticity model or pre-surge extrapolation. More complex but avoids feedback loop. | **Organic demand labels for short-term models** (where surge feedback is strongest). Observed demand for medium/long-term models (surge is averaged out over longer horizons). The debiasing introduces its own estimation error, so validate carefully. |
| **Shared features with surge vs. independent features** | Share the same feature store and pipeline with the surge pricing system. Less redundancy. | Maintain an independent feature pipeline. More isolation and reliability. | **Share the feature store (Palette)** but maintain independent forecast compute jobs. Feature computation is expensive and duplicating it is wasteful. The forecast job reads from Palette; the surge engine reads the forecast output. This is a clean boundary. |

---

## Step 16: Iterative Improvements

1. **App-open and search events as leading indicators:** Users open the Uber app and search for rides 1-3 minutes before requesting. Incorporating app-open and search event counts as real-time features provides an early-warning signal for demand spikes, giving the forecaster a 1-3 minute head start.

2. **Hierarchical forecasting:** Forecast at multiple H3 resolutions simultaneously (resolution 4, 5, 6, 7) and reconcile predictions to be consistent across levels. This improves accuracy for sparse zones (coarse forecasts are more stable) while maintaining granularity for dense zones.

3. **Causal demand modeling:** Move from correlation-based forecasting to causal modeling. Use instrumental variables or randomized surge experiments to learn the true causal effect of price on demand. This enables the system to answer: "If we set surge to 1.5x, how much demand will we lose?" --- critical for surge optimization.

4. **Transfer learning for new cities and rare events:** Pre-train a foundation forecasting model on all cities, then fine-tune for individual cities. For rare events (once-a-year holidays, once-in-a-decade events like a pandemic), transfer patterns from cities/regions that experienced similar events earlier.

5. **Multi-task learning:** Train a single neural network that jointly predicts demand, supply, and surge outcomes. Shared representations can capture the marketplace dynamics better than independent models. Loss function: weighted sum of demand loss + supply loss + surge-outcome loss.

6. **Conformal prediction for uncertainty-aware surge:** Use conformal prediction to generate per-zone, per-time prediction intervals with guaranteed coverage. The surge engine uses the upper bound of the interval (P90 demand) to set proactive surge, ensuring it errs on the side of activation rather than missing spikes.

7. **Real-time model adaptation (online learning):** Maintain a lightweight online update mechanism (e.g., a bias correction layer or a small linear adapter) that adjusts predictions in real time based on the last 30-60 minutes of forecast errors. This handles sudden distribution shifts faster than daily retraining.

8. **Graph-based spatial propagation:** Model demand propagation from event venues. When a concert ends, demand propagates outward from the venue in a wave pattern. A GNN can learn these propagation dynamics, enabling the system to pre-position supply in zones adjacent to the venue before the wave arrives.

9. **Synthetic data for rare events:** Use GANs or simulation to generate synthetic demand patterns for rare scenarios (natural disasters, extreme weather, holiday combinations) that are underrepresented in historical data. Augment training data with these synthetic samples.

10. **Forecast explanation dashboard:** Build a SHAP-based explanation system that tells marketplace ops *why* demand is forecast to spike in a zone. "Demand in zone X predicted to be 3x normal because: Yankees game ending at 10 PM (60% contribution), rain forecast (25%), Friday night (15%)." This enables human-in-the-loop override for edge cases.

11. **Multi-product demand decomposition:** Forecast demand separately for UberX, UberPool, UberXL, UberBlack, and Uber Eats delivery. Each product has different spatial, temporal, and price-sensitivity patterns. Aggregate product-level forecasts for total marketplace forecasting.

12. **Integration with driver positioning system:** Use medium-term forecasts to proactively nudge idle drivers toward zones with predicted high demand in the next 15-30 minutes. This "demand-aware positioning" can reduce rider wait times even without surge pricing. The forecasting system becomes the brain of proactive supply management.

---

## Summary Table

| Aspect | Details |
|--------|---------|
| **Problem Type** | Spatiotemporal time-series regression: predict ride request counts (demand) and available driver counts (supply) per geographic zone per time window |
| **Input / Output** | Real-time demand/supply counts, lagged values, weather, events, temporal features, surge state, H3 hex embeddings -> Predicted demand and supply per H3 hex per 5-min/1-hour/1-day bucket |
| **Key Features** | Lagged demand/supply (most predictive), rate of change, spatial neighbors (K-ring), temporal encoding (cyclical), weather, events, surge state, zone embeddings, pipeline supply (drivers finishing trips) |
| **ML Models** | Baseline: Historical average. V1: LightGBM (recommended start). V2: Temporal Fusion Transformer. V3: Spatiotemporal GNN. V4: Ensemble (LightGBM + neural). Supply models follow same progression. |
| **Serving Mode** | Pre-computed batch inference per city every 1-2 min. All zones scored in one batch (< 140ms). Results stored in Redis. No per-request ML inference. |
| **Key Metrics (Offline)** | MAE, wMAPE (primary), RMSE. Segmented by city, hour, zone type, event/non-event. Backtesting with simulated surge outcomes. |
| **Key Metrics (Online)** | Forecast wMAPE (rolling), downstream fulfillment rate, rider wait time, surge accuracy (over/under-surge rate), driver utilization, incentive ROI |
| **Latency Requirement** | Forecast compute: < 140ms per city per cycle (LightGBM), < 300ms (neural). Forecast freshness: < 2 min. Downstream consumers read from Redis in < 5ms. |
| **A/B Testing** | Switchback experiments (time-randomized 30-min windows). Measure downstream metrics. Shadow mode as first gate. |
| **Fallback** | Historical average demand/supply for this zone/hour/day. Hold last known forecast for up to 5 min. LightGBM as warm standby if neural model fails. |
| **Scaling Strategy** | Geographic sharding by city. Tier-based infrastructure (Tier 1: dedicated + GPU, Tier 2/3: shared + CPU). Batch inference (not per-request). Flink sharded by city. Redis cluster by region. |
| **Key Challenges** | Endogenous feedback loops (surge suppresses demand), event demand spikes, sparse zones, cold start for new cities, daylight saving transitions, regime shifts (pandemic), organic vs. observed demand debiasing |
