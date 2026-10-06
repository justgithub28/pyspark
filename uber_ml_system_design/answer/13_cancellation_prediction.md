# Solution: Trip Cancellation Prediction System

## Step 0: Problem Clarification

**What are we building?** A real-time system that predicts the probability a trip will be cancelled — by either the rider or the driver — at multiple stages of the trip lifecycle (request, dispatch, en-route-to-pickup, waiting-at-pickup). The goal is to proactively reduce cancellations through interventions, optimize marketplace efficiency, and improve user experience.

**Key clarifying questions & answers:**

- **What are we predicting?** `P(cancellation | trip_context, stage)` — the probability that a given trip will be cancelled before pickup completion.
- **Problem type:** **Binary classification** (cancel vs. not cancel), with sub-classification of cancellation reason and cancellation side (rider vs. driver).
- **Who cancels?**
  - **Rider cancellations:** Rider cancels after requesting (long wait, found alternative, plans changed, price shock).
  - **Driver cancellations:** Driver cancels after accepting (pickup too far, bad route, rider not at pickup location, low-value trip).
  - **System cancellations:** No driver found within timeout — technically a non-match, but relates to supply.
- **Business goal:** Reduce cancellation rate (currently ~5-15% depending on market/time). Each cancellation is a failed transaction — the rider had a bad experience, the driver wasted time/fuel, and Uber lost revenue. A 1% reduction in cancellation rate across millions of daily trips = significant revenue and NPS impact.
- **Users/stakeholders:**
  - Riders (want reliable pickup)
  - Drivers (want worthwhile trips, not wasted deadhead miles)
  - Marketplace team (wants completed trips)
  - Product team (interventions: ETA updates, rebooking, incentives)
- **When do we predict?**
  - **Pre-dispatch:** Before matching — should we even show this ETA/price? Is the trip viable?
  - **Post-match:** After driver is assigned — will this specific driver cancel?
  - **En-route:** Driver is driving to pickup — is the rider about to cancel?
  - **At-pickup:** Driver arrived — will the rider no-show?
- **Scale:** ~20M+ trips/day globally. Prediction needed at sub-100ms latency per request. Peak QPS of 50K+ matching events/second.
- **Input:** Trip request features (origin, destination, distance, price, surge), rider features (history, cancellation rate, loyalty tier), driver features (acceptance rate, cancel rate, rating, current location), contextual features (time, weather, events, supply/demand ratio).
- **Output:** Cancellation probability (0-1), cancellation risk bucket (low/medium/high), predicted cancellation side (rider/driver), recommended intervention.

**Success Metrics:**
- **Business:** Cancellation rate reduction, completed trip rate, rider retention (churn from cancellation), driver idle time reduction, revenue per request.
- **ML:** AUC-ROC, log-loss, precision@top-k (for targeting interventions), calibration (predicted probabilities must be well-calibrated for downstream decision-making).

---

## Step 1: ML Problem Formulation

### Problem Decomposition

This is **not a single model** — it's a multi-stage prediction system with distinct models for different lifecycle stages and cancellation sides:

**Model 1: Rider Cancellation Prediction**
- **Task:** Binary classification — `P(rider_cancels | trip_request, matched_driver, context)`
- **Training label:** 1 if rider cancelled the trip, 0 if trip completed or driver cancelled.
- **Key signals:** Wait time (actual vs. quoted ETA), surge multiplier, rider cancel history, time since request, rider responsiveness to driver messages.

**Model 2: Driver Cancellation Prediction**
- **Task:** Binary classification — `P(driver_cancels | trip_request, driver_state, context)`
- **Training label:** 1 if driver cancelled after accepting, 0 otherwise.
- **Key signals:** Pickup distance/ETA to rider, trip value (fare estimate vs. deadhead cost), driver cancel history, trip destination (if revealed), rider rating.

**Model 3: No-Show Prediction (at-pickup stage)**
- **Task:** Binary classification — `P(rider_no_show | driver_arrived, wait_time, context)`
- **Training label:** 1 if driver waited max time and rider didn't appear.
- **Key signals:** Wait time at pickup, rider communication signals, pickup location type (indoor venue, airport, residential), historical no-show rate for this location.

### Why Multiple Models?

The features, timing, and intervention actions are fundamentally different for rider vs. driver cancellations:

| Aspect | Rider Cancel | Driver Cancel |
|--------|-------------|---------------|
| Timing | During wait | Shortly after accepting |
| Top features | Wait time, surge, rider history | Pickup distance, trip value, destination |
| Intervention | Show ETA update, offer credit | Assign closer driver, bonus |
| Cost of FP | Unnecessary discount given | Driver still completes (low cost) |
| Cost of FN | Rider churns, bad experience | Rider waits then gets re-matched |

### Objective Function

We optimize for **calibrated log-loss** rather than raw accuracy because:
1. The cancellation rate is imbalanced (~5-15% positive class).
2. Downstream systems use the probability directly for thresholding interventions — poor calibration leads to wrong intervention timing.
3. Expected value of interventions depends on `P(cancel) × cost_of_cancel - cost_of_intervention`.

### Label Definition

Careful label engineering is needed:

- **Positive (cancel=1):** Trip was cancelled before pickup completed. Tag with `cancel_side` (rider/driver/system) and `cancel_reason` (if available from post-cancel survey or inferred).
- **Negative (cancel=0):** Trip was completed (rider picked up).
- **Exclusions:** System timeouts where no driver was found (different problem — supply shortage). Trips cancelled within <10 seconds (accidental taps).
- **Observation window:** For stage-specific models, only include trips that reached that stage. E.g., the "at-pickup" model only trains on trips where the driver arrived at the pickup point.

---

## Step 2: Feature Engineering

### Feature Categories

**1. Trip Request Features**
- Pickup/dropoff location (lat/lng, H3 hex, geohash)
- Trip distance and estimated duration
- Estimated fare and surge multiplier
- Ride type (UberX, Pool, Black, XL)
- Time of day, day of week, holiday flag
- Pickup location type (residential, commercial, airport, nightlife zone)
- Pickup difficulty score (hard-to-reach locations, one-way streets)

**2. Rider Features**
- Historical cancellation rate (last 30/90/lifetime)
- Trip completion count
- Average rating given to drivers
- Rider tenure (days since signup)
- Payment method (saved card vs. cash — cash trips cancel more)
- Rider responsiveness (avg time to respond to driver messages)
- Recent trip frequency (active vs. dormant user)
- Surge sensitivity (historical cancel rate under surge)

**3. Driver Features (post-match)**
- Historical cancellation rate
- Acceptance rate (last 7 days, 30 days)
- Driver rating
- Current trip count today (fatigue signal)
- Hours online today
- Distance/ETA from driver to pickup
- Driver's preferred zone vs. pickup zone
- Vehicle type match quality

**4. Marketplace Context Features**
- Supply/demand ratio in pickup area (current + 10-min forecast)
- Number of available drivers within 5-min radius
- Average ETA in the area right now
- Surge level in area
- Competing platform activity (if available)
- Event/venue flags (concert ending, sports game)

**5. Real-Time / Dynamic Features (updated during trip lifecycle)**
- Elapsed time since request
- Elapsed time since driver accepted
- Driver's current ETA to pickup (updated in real time)
- ETA drift: `current_ETA - originally_quoted_ETA` (key cancellation trigger)
- Number of driver reassignments so far
- Driver heading (moving toward or away from pickup)
- Rider-driver chat activity (message sent, no response)

**6. Location-Level Aggregate Features**
- Historical cancellation rate at this pickup H3 hex (last 7 days)
- Average wait time at this location
- Historical no-show rate at this location
- Pickup success rate at this location

### Feature Store Design

```
┌─────────────────────────────────────────┐
│              Feature Store               │
├─────────────────┬───────────────────────┤
│   Offline       │     Online            │
│  (batch)        │   (real-time)         │
├─────────────────┼───────────────────────┤
│ Rider profiles  │ Current ETA           │
│ Driver profiles │ Elapsed wait time     │
│ Location stats  │ Supply/demand ratio   │
│ Historical rates│ ETA drift             │
│ Surge patterns  │ Driver heading        │
└─────────────────┴───────────────────────┘
```

- **Offline features** (batch, daily/hourly): Rider/driver historical stats, location aggregates. Computed via Spark, stored in Hive/Redis.
- **Online features** (real-time, per-event): Current ETA, elapsed time, ETA drift. Computed via Flink/stream processing, stored in Redis/DynamoDB for low-latency lookup.
- **Point-in-time correctness:** Critical for training — we must reconstruct what features looked like at prediction time, not use future-leaked features (e.g., final trip duration).

---

## Step 3: Model Architecture & Training

### Model Selection

**Start simple, iterate:**

| Iteration | Model | Rationale |
|-----------|-------|-----------|
| V0 | Logistic Regression | Fast baseline, interpretable, easy to debug. Use handcrafted features. |
| V1 | Gradient Boosted Trees (XGBoost/LightGBM) | Handles feature interactions, non-linearities, mixed feature types. Production workhorse. |
| V2 | Deep model (optional) | Only if GBT plateau. Can learn from sequence of events (e.g., LSTM over trip state updates). |

**V1 (recommended production model): LightGBM**

Why GBT over deep learning for V1:
- Tabular features dominate (rider/driver stats, location aggregates).
- GBTs handle missing features gracefully (common in early-stage predictions).
- Fast inference (<5ms per prediction) — important for real-time serving.
- Easy to interpret via SHAP values — critical for debugging marketplace behavior.
- Labeled data is abundant (every trip is a training example).

### Training Pipeline

```
Historical Trips DB
        │
        ▼
┌──────────────────┐
│ Label Extraction  │  ← join trip events, filter exclusions
└────────┬─────────┘
         ▼
┌──────────────────┐     ┌──────────────────┐
│ Feature Backfill  │────▶│ Point-in-Time     │
│ (Spark)           │     │ Feature Join      │
└────────┬─────────┘     └──────────────────┘
         ▼
┌──────────────────┐
│ Train/Val/Test    │  ← time-based split (not random!)
│ Split             │     Train: months 1-4, Val: month 5, Test: month 6
└────────┬─────────┘
         ▼
┌──────────────────┐
│ Model Training    │  ← LightGBM with early stopping on val log-loss
│ + Hyperparam Tune │     Optuna for hyperparameter search
└────────┬─────────┘
         ▼
┌──────────────────┐
│ Calibration       │  ← Platt scaling or isotonic regression
│ (post-hoc)        │     on held-out calibration set
└────────┬─────────┘
         ▼
┌──────────────────┐
│ Evaluation &      │  ← AUC, log-loss, calibration plot,
│ Bias Checks       │     fairness across rider/driver segments
└──────────────────┘
```

### Training Data Considerations

- **Class imbalance:** ~85-95% of trips complete, 5-15% cancel. Use:
  - No oversampling (GBTs handle imbalance well with `scale_pos_weight`).
  - Evaluate on precision-recall curve and calibration, not just accuracy.
- **Temporal split:** Always split by time, never random. Trip patterns are seasonal and change with product launches, pricing changes, etc.
- **Data volume:** ~20M trips/day × 180 days = ~3.6B training examples. Subsample negatives if needed (e.g., 10% of completed trips), keeping all positives.
- **Multi-city training:** Train a global model with city-level features, or separate models per city cluster. Global model with city embedding is preferred for generalization + data efficiency.

### Handling Multiple Stages

Train separate models per stage OR a single model with a `stage` feature:

| Approach | Pros | Cons |
|----------|------|------|
| Separate models | Stage-specific features, cleaner signal | More models to maintain |
| Single model + stage feature | Simpler infrastructure, transfer learning across stages | May underperform at each stage |

**Recommendation:** Separate models for rider-cancel and driver-cancel. Within each, a single model with `stage` as a feature (pre-dispatch, en-route, at-pickup).

---

## Step 4: System Architecture

```
┌─────────────────────────────────────────────────────────┐
│                     Rider App / Driver App               │
└──────────────────────────┬──────────────────────────────┘
                           │
                     [API Gateway]
                           │
              ┌────────────┴────────────┐
              ▼                         ▼
    ┌──────────────────┐    ┌──────────────────────────┐
    │ Ride Request      │    │ Trip Lifecycle Service     │
    │ Service           │    │ (state machine)            │
    └────────┬─────────┘    └────────┬─────────────────┘
             │                       │
             │    trip events (request, match,
             │    driver_enroute, driver_arrived,
             │    pickup, cancel, complete)
             │                       │
             ▼                       ▼
    ┌──────────────────────────────────────┐
    │       Cancellation Prediction        │
    │            Service                   │
    │  ┌──────────┐  ┌──────────────────┐  │
    │  │  Feature  │  │  Model Serving   │  │
    │  │  Assembler│──│  (LightGBM)      │  │
    │  └──────────┘  └──────────────────┘  │
    │        │               │              │
    │        ▼               ▼              │
    │  ┌────────────────────────────┐       │
    │  │ Risk Score + Explanation    │       │
    │  └────────────────────────────┘       │
    └──────────────────┬───────────────────┘
                       │
           ┌───────────┴───────────┐
           ▼                       ▼
  ┌──────────────────┐   ┌──────────────────────┐
  │ Intervention      │   │ Analytics & Logging   │
  │ Engine            │   │ (training data)       │
  └────────┬─────────┘   └──────────────────────┘
           │
     ┌─────┼──────────┬─────────────────┐
     ▼     ▼          ▼                 ▼
  [ETA     [Offer     [Reassign       [Adjust
  Update]  Credit]    Driver]         Dispatch
                                      Priority]
```

### Component Details

**1. Trip Lifecycle Service (State Machine)**

Every trip moves through states, emitting events:

```
REQUESTED → MATCHED → DRIVER_EN_ROUTE → DRIVER_ARRIVED → PICKUP → IN_TRIP → COMPLETED
                ↓            ↓                ↓
          DRIVER_CANCEL  RIDER_CANCEL    RIDER_NO_SHOW
```

At each state transition, the cancellation prediction service is invoked.

**2. Cancellation Prediction Service**

- Subscribes to trip lifecycle events via Kafka.
- On each event: assembles features (Feature Store lookup + real-time computation), runs model inference, produces a risk score.
- Publishes risk score to Kafka topic `trip_cancel_risk` for downstream consumers.
- **Latency budget:** <50ms end-to-end (feature fetch + inference).

**3. Feature Assembler**

- Fetches rider/driver profile features from Redis (pre-computed offline features).
- Computes real-time features: elapsed time, current ETA, ETA drift.
- Merges all features into a feature vector for model input.

**4. Model Serving**

- LightGBM model served via a lightweight gRPC service (or embedded in the prediction service for lower latency).
- Model loaded from model registry (MLflow).
- Shadow mode for new model versions before promotion.

**5. Intervention Engine**

Consumes risk scores and applies business logic to trigger interventions:

| Risk Level | Rider Cancel Risk | Driver Cancel Risk |
|------------|------------------|-------------------|
| Low (<0.15) | No action | No action |
| Medium (0.15-0.40) | Show updated ETA, reassuring message | No action |
| High (0.40-0.65) | Proactive ETA update + "driver is on the way" notification | Pre-queue backup driver |
| Critical (>0.65) | Offer small credit/discount, pre-match backup driver | Assign closer driver proactively, offer driver bonus |

**Key design decision:** The intervention thresholds are tuned via **expected value optimization**:

```
Intervene if: P(cancel) × cost_of_cancel > cost_of_intervention

Where:
  cost_of_cancel ≈ $8-15 (lost revenue + rider churn risk + driver idle time)
  cost_of_intervention = $1-3 (discount/credit) or $0 (ETA update push)
```

This means even moderate-probability cancellations (e.g., 15-20%) are worth intervening on with zero-cost actions (push notifications), while expensive interventions (credits) require higher thresholds.

---

## Step 5: Serving & Inference

### Inference Patterns

**1. Event-Driven Inference (Primary)**

Each trip lifecycle event triggers a prediction:

```
Trip Event (Kafka) → Feature Assembly → Model Inference → Risk Score → Intervention Check
```

- **Trigger events:** `trip_requested`, `driver_matched`, `driver_location_update` (every 30s), `driver_arrived`, `eta_changed`.
- **Not every GPS ping** — throttle to meaningful state changes to avoid unnecessary compute.

**2. Batch Pre-Scoring (Secondary)**

For pre-dispatch decisions, score all pending requests every few seconds:

- "Should we even try to match this request, or is it likely to cancel regardless?"
- Used to prioritize dispatch queue ordering.

### Latency Optimization

| Component | Target | Approach |
|-----------|--------|----------|
| Feature fetch (Redis) | <10ms | Pre-computed features, connection pooling |
| Feature computation | <5ms | Simple arithmetic on fetched values |
| Model inference | <5ms | LightGBM native inference, no framework overhead |
| Intervention decision | <2ms | Simple threshold logic |
| **Total** | **<25ms** | Well within 50ms budget |

### Scaling

- Prediction service is **stateless** — horizontal scaling via Kubernetes.
- Partition Kafka topics by city for locality.
- Feature store (Redis cluster) sharded by rider/driver ID.
- Autoscale prediction pods based on trip QPS per city.

### Fallback & Graceful Degradation

- If feature store is unavailable: use default/mean feature values → still make prediction (slightly degraded accuracy).
- If model service is down: fall back to **rule-based heuristics** (e.g., cancel if wait time > 2× quoted ETA).
- If Kafka consumer lag spikes: skip old events, only process latest state per trip (deduplication by trip_id).

---

## Step 6: Evaluation Strategy

### Offline Evaluation

| Metric | Target | Why |
|--------|--------|-----|
| AUC-ROC | >0.82 | Overall discrimination |
| Log-Loss | <0.25 | Calibration-aware metric |
| PR-AUC | >0.45 | Important given class imbalance |
| Calibration Error (ECE) | <0.03 | Probabilities used directly for thresholding |
| Precision@10% | >0.40 | Top-decile targeting for interventions |

**Slice analysis:** Evaluate separately across:
- City / market
- Ride type (UberX, Pool, Black)
- Time of day (rush hour vs. late night)
- Surge vs. non-surge
- New riders vs. experienced riders
- New drivers vs. experienced drivers

### Online Evaluation (A/B Testing)

**Experiment setup:**
- **Control:** No cancellation prediction or interventions.
- **Treatment:** Cancellation prediction + interventions enabled.
- **Randomization unit:** Rider (not trip) — to avoid contamination from a rider having some predicted trips and some not.
- **Key metrics:**
  - Primary: Trip cancellation rate, completed trip rate
  - Secondary: Rider retention (7-day, 30-day), driver idle time, revenue per request
  - Guardrails: Cost of interventions (credits given), false intervention rate, rider NPS

**Marketplace interference consideration:**
- Cancellation prediction affects supply allocation (backup drivers, re-dispatch). This can create interference between treatment and control groups sharing the same driver pool.
- Mitigation: Use **switchback experiments** — alternate treatment/control by time window (e.g., 30-min blocks) within a city, rather than by user. Or run city-level holdout experiments.

### Shadow Mode Deployment

Before A/B:
1. Deploy model in **shadow mode** — predict on all trips, log predictions, but don't act on them.
2. Compare shadow predictions against actual outcomes for 1-2 weeks.
3. Validate calibration, precision@k, and feature stability.
4. Only then promote to live with interventions.

---

## Step 7: Monitoring & Observability

### Model Monitoring

| What | How | Alert Threshold |
|------|-----|-----------------|
| Prediction distribution drift | KL divergence of score distribution, daily | >0.1 KL divergence |
| Feature drift | PSI (Population Stability Index) per feature, daily | PSI > 0.2 |
| Actual cancel rate vs. predicted | Calibration check, hourly | >5% deviation |
| Model latency | p50/p95/p99, real-time | p99 > 30ms |
| Feature store freshness | Staleness check per feature group | Any feature > 2 hours stale |
| Intervention effectiveness | Cancel rate reduction in intervened trips | Drops below 5% lift |

### Operational Monitoring

- **Kafka consumer lag:** Per-partition lag monitoring. Alert if lag > 1 minute.
- **Feature store availability:** Redis cluster health. Automatic fallback to defaults.
- **Model serving health:** Error rate, throughput, pod CPU/memory.

### Feedback Loop & Retraining

```
Live Traffic → Predictions + Outcomes (logged)
                     │
                     ▼
              ┌──────────────┐
              │  Daily ETL    │  ← join predictions with outcomes
              └──────┬───────┘
                     ▼
              ┌──────────────┐
              │  Drift Check  │  ← automated, runs daily
              └──────┬───────┘
                     │
           ┌─────────┴────────┐
           ▼                  ▼
     [No Drift]        [Drift Detected]
     Continue               │
                             ▼
                    ┌──────────────┐
                    │  Auto-Retrain │  ← retrain on last 90 days
                    └──────┬───────┘
                           ▼
                    ┌──────────────┐
                    │  Validation   │  ← compare against champion model
                    └──────┬───────┘
                           ▼
                    ┌──────────────┐
                    │  Shadow Deploy│  ← 24-48 hours
                    └──────┬───────┘
                           ▼
                    ┌──────────────┐
                    │  Promote      │  ← automated if metrics pass
                    └──────────────┘
```

**Retraining cadence:** Weekly scheduled retrain with daily drift-triggered retrains as needed. The cancellation model is moderately sensitive to distribution shifts (new city launches, pricing changes, competitor activity).

---

## Step 8: Key Trade-offs & Design Decisions

### 1. Intervention Feedback Loop (Causal Challenge)

**Problem:** If we intervene (e.g., give a credit) and the rider doesn't cancel, we don't know if they would have cancelled without the intervention. This creates a **causal inference problem** in training data.

**Solutions:**
- **Holdout group:** Always keep a small control group (~5%) with no interventions for unbiased label collection.
- **Causal modeling:** Use uplift modeling or propensity score matching to estimate the true causal effect of interventions.
- **Intervention-aware labels:** Add an `intervention_applied` feature and treat intervened non-cancels differently during training.

### 2. Real-Time ETA Drift as a Feature

**Insight:** The single strongest predictor of rider cancellation is not the absolute wait time — it's the **ETA drift** (how much the wait has exceeded the originally quoted time). A 5-minute wait when quoted 3 minutes feels worse than a 7-minute wait when quoted 8.

```
ETA_drift = current_estimated_wait - originally_quoted_wait
Relative_drift = ETA_drift / originally_quoted_wait
```

This feature alone can capture ~30% of the model's signal.

### 3. Cold-Start Handling

- **New riders (no history):** Use location-level and cohort-level averages. Group by signup channel, device type, first ride type.
- **New drivers:** Use market-average cancel rates. Weight driver features lower in the model, lean more on trip/context features.
- **New cities:** Transfer learning from similar cities (population, density, transit availability). Fine-tune with initial data.

### 4. Gaming / Adversarial Considerations

- **Driver gaming:** Drivers might learn to cancel trips in ways that avoid penalty (e.g., waiting for rider to cancel first). Monitor for patterns.
- **Rider gaming:** Riders might game credits by creating conditions that trigger interventions. Cap intervention frequency per rider.

---

## Step 9: Iteration Roadmap

### V0: Rule-Based Baseline (Week 1-2)
- Simple rules: If `wait_time > 2 × quoted_ETA`, flag as high risk.
- If `driver_cancel_rate > 20%`, flag driver matches.
- Measure baseline cancel rate. Establish metrics.

### V1: LightGBM on Tabular Features (Week 3-6)
- Train rider-cancel and driver-cancel models separately.
- Top features: ETA drift, rider cancel history, driver pickup distance, surge multiplier, supply/demand ratio.
- Deploy in shadow mode → A/B test with basic interventions (ETA push notifications).

### V2: Add Real-Time Features + Richer Interventions (Week 7-12)
- Add streaming features: driver heading, ETA updates in real time.
- Expand interventions: credits, backup driver pre-queuing, proactive driver bonuses.
- Uplift modeling to measure causal effect of interventions.

### V3: Multi-Stage + Advanced (Month 4+)
- Stage-specific models with richer features per stage.
- Sequence model (LSTM/Transformer) over trip event stream for dynamic risk assessment.
- Integration with dispatch system: cancellation risk as a signal in driver-rider matching optimization.
- Cancel reason prediction for targeted interventions.

---

## Step 10: Impact Quantification (Back-of-Envelope)

```
Daily trips:           20M
Baseline cancel rate:  10% = 2M cancelled trips/day
Average trip revenue:  $15

If model + interventions reduce cancel rate by 1% (absolute):
  200K more completed trips/day
  200K × $15 = $3M/day additional revenue
  ~$1B/year revenue impact

Even a 0.2% improvement:
  40K trips/day × $15 = $600K/day = ~$220M/year

Cost of interventions (credits):
  If 5% of trips get a $2 credit: 1M × $2 = $2M/day
  Net: $3M - $2M = $1M/day net positive

ROI is very strong even with aggressive intervention spending.
```

---

## Summary

| Component | Choice | Rationale |
|-----------|--------|-----------|
| Model | LightGBM (separate rider/driver models) | Tabular data, fast inference, interpretable |
| Features | 50+ features across 6 categories | ETA drift is #1 signal |
| Serving | Event-driven via Kafka, <25ms | Real-time intervention opportunity |
| Calibration | Isotonic regression post-hoc | Probabilities drive expected-value intervention decisions |
| Evaluation | Shadow mode → switchback A/B test | Marketplace interference mitigation |
| Interventions | Threshold-based, expected-value optimized | Different actions at different risk levels |
| Retraining | Weekly + drift-triggered | Moderate distribution shift sensitivity |
| Key challenge | Causal feedback loop from interventions | Holdout group + uplift modeling |
