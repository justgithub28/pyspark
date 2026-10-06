# Solution: Trip Anomaly Detection System

## Step 0: Problem Clarification

**What are we building?** A real-time system that monitors active Uber trips and flags anomalous behavior — route deviations, suspicious stops, unexpected detours, unsafe driving patterns — to protect rider safety. This is distinct from fraud detection (which focuses on financial fraud); here the focus is **physical safety during an active trip**.

**Key clarifying questions & answers:**

- **What are we predicting?** Given a stream of GPS pings from an active trip, detect in real time whether the trip exhibits anomalous behavior that may indicate a safety risk.
- **Problem type:** **Real-time anomaly detection** on time-series GPS trajectories, combined with a **risk scoring** (regression) component.
- **Business goal:** Protect rider (and driver) safety. Reduce safety incidents. Enable proactive interventions (alerts, emergency contacts, live agent check-ins).
- **Users:** Riders on active trips (primary beneficiaries); drivers (also protected); Uber safety operations team (consumers of alerts).
- **Anomaly types to detect:**
  1. **Route deviation:** Driver significantly departs from expected route.
  2. **Suspicious stops:** Unplanned stop in unusual location (not traffic, not red light).
  3. **Unexpected detours:** Route is longer/different than optimal by a suspicious margin.
  4. **Unsafe driving:** Excessive speed, harsh braking, erratic acceleration (from phone sensors).
  5. **Trip prolongation:** Trip taking much longer than ETA without traffic justification.
  6. **Off-route drop-off:** Trip ending far from intended destination.
- **Scale:** Millions of concurrent active trips globally. Each trip generates GPS pings every 1–4 seconds. Hundreds of millions of GPS points per hour.
- **Latency:** Detection must occur within **10–30 seconds** of anomalous behavior — this is safety-critical, not batch.
- **Input:** Streaming GPS coordinates, timestamps, expected route, trip metadata, driver/rider history, sensor data (accelerometer, gyroscope).
- **Output:** Anomaly score (0–1) per trip, anomaly type classification, severity level (low/medium/high/critical), triggered intervention action.
- **False positive cost:** Moderate — unnecessary safety check-ins are annoying but not harmful.
- **False negative cost:** Very high — missing a genuine safety threat can result in harm.

**Success Metrics:**
- **Business:** Safety incident rate reduction, time-to-intervention for flagged trips, rider trust/NPS scores, false alarm rate on safety check-ins.
- **ML:** Precision/recall on anomaly detection, AUC, mean detection latency (time from anomaly onset to flag).

---

## Step 1: Problem Formulation

This is a **multi-signal real-time anomaly detection** problem combining:

1. **Trajectory anomaly detection:** Unsupervised/semi-supervised — detect GPS sequences that deviate from expected behavior (route deviation, unexpected stops).
2. **Risk scoring:** Supervised regression — given trip features so far, predict a continuous safety risk score.
3. **Anomaly type classification:** Supervised multi-label — classify the type of anomaly (deviation, stop, speed, detour).

**Approach:**
- **Semi-supervised:** Most trips are normal. We have a small set of labeled safety incidents (from post-trip reports). Train on normal trip patterns, detect deviations.
- **Online inference:** The model processes a continuous stream of GPS pings during each active trip and updates the risk score in real time.
- **Rule-based + ML hybrid:** Simple geometric rules catch obvious anomalies (e.g., >500m off route); ML catches subtle patterns (e.g., driver circling a block, gradually drifting from route).

---

## Step 2: System Overview (High-Level Architecture)

```
Active Trip GPS Stream (1-4 sec intervals)
         │
         ▼
┌─────────────────────┐
│  Stream Ingestion     │  ← Kafka topic: trip_gps_events
└────────┬────────────┘
         ▼
┌─────────────────────┐     ┌──────────────────┐
│  Rule Engine (L0)    │────▶│ Geo-Fence &       │
│  (Fast Heuristics)   │     │ Route Corridor    │
└────────┬────────────┘     └──────────────────┘
         │ passes or flagged
         ▼
┌─────────────────────┐     ┌──────────────────┐
│  ML Anomaly Scorer   │────▶│ Feature Store     │
│  (L1 Model)          │     │ + Trip State      │
└────────┬────────────┘     └──────────────────┘
         │
         ▼
┌─────────────────────┐
│  Risk Aggregator     │  ← combines L0 + L1 scores, temporal smoothing
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  Intervention Engine  │
└────────┬────────────┘
         │
         ├──▶ No action (score < 0.3)
         ├──▶ Silent monitoring (0.3–0.6) — alert ops team
         ├──▶ Rider check-in (0.6–0.8) — push notification: "Are you OK?"
         └──▶ Emergency response (>0.8) — notify emergency contacts, alert safety team
```

**Key Design Choice:** Process GPS pings as a **streaming pipeline**, maintaining per-trip state. The system must handle millions of concurrent trip state machines.

---

## Step 3: Data Collection

**Data Sources:**

| Source | Examples |
|--------|----------|
| **GPS pings** | Latitude, longitude, timestamp, accuracy, speed, bearing — every 1–4 seconds per active trip |
| **Expected route** | Polyline from routing engine (origin → destination via optimal path) |
| **Trip metadata** | Origin, destination, ETA at booking, trip type (UberX, Pool, etc.), time of booking |
| **Driver data** | Account age, total trips, safety score history, past anomaly flags, rating |
| **Rider data** | Account age, trip count, past safety reports filed, rating |
| **Sensor data** | Accelerometer, gyroscope from driver's phone (harsh braking, sudden turns, speed) |
| **Traffic data** | Real-time traffic conditions along route (explains expected slowdowns) |
| **Map data** | Road network, speed limits, one-way streets, construction zones |
| **Historical incidents** | Past safety reports with trip GPS traces (labeled anomalies) |

**Label Definition:**
- **Strong positive (anomaly):** Trips where a safety incident was reported AND confirmed by investigation (rare, ~0.001% of trips).
- **Weak positive:** Trips where rider reported feeling unsafe (noisy — some are about driving style, not danger).
- **Synthetic labels:** Inject artificial route deviations, stops, speed anomalies into normal trip traces for training.
- **Negative:** Trips completed normally with no reports (vast majority).
- **Continuously collected:** Every trip's GPS trace is logged; post-trip safety reports provide labels.

**Privacy Considerations:**
- GPS data is highly sensitive. Strict access controls. Data retained only as long as needed.
- Anonymize trip traces used for model training (strip rider/driver identifiers).
- Comply with GDPR right-to-erasure for trip data.

---

## Step 4: Data Processing & Storage

**Streaming Pipeline (real-time — primary):**
- GPS pings ingested via **Kafka** topic partitioned by trip_id.
- **Flink** streaming job maintains per-trip state:
  - Current position, heading, speed.
  - Distance from expected route.
  - Stop detection (speed < 2 km/h for >30 seconds).
  - Cumulative anomaly features (total deviation distance, number of stops, etc.).
- Enrichment: join with expected route (from routing service), traffic data, map features.
- Output: enriched feature vector per GPS ping → fed to ML model.

**Batch Pipeline (daily):**
- Compute driver-level and rider-level aggregate features (historical safety scores, trip patterns).
- Generate training data: complete trip traces with labels.
- Compute route-corridor models: what is the "normal" spatial distribution of trips between common origin-destination pairs.
- Tools: Spark, Airflow.

**Storage:**
- Raw GPS pings → partitioned in S3/HDFS by trip_id and date (hot storage for 7 days, cold archive beyond).
- Per-trip state → in-memory (Flink state backend, backed by RocksDB).
- Aggregate features → Feature Store (offline: Hive; online: Redis).
- Labeled training data → versioned in data warehouse.

---

## Step 5: Feature Engineering

### Real-Time Trajectory Features (computed per GPS ping)
- **Distance from expected route:** Perpendicular distance from current position to nearest point on expected route polyline.
- **Cumulative deviation:** Sum of off-route distances over last N pings.
- **Heading deviation:** Angle between current heading and expected heading on route.
- **Progress ratio:** Fraction of route completed vs fraction of ETA elapsed (lagging = suspicious if no traffic).
- **Speed vs speed limit:** Current speed relative to road speed limit.
- **Stop indicator:** Binary — is vehicle stopped? (speed < 2 km/h for >30s).
- **Stop duration:** How long has the current stop lasted?
- **Stop location type:** Is the stop on a road, parking lot, gas station, residential area? (reverse geocoding or POI lookup).
- **Distance to destination:** How far from the expected drop-off.
- **Ping frequency anomaly:** Sudden gaps in GPS pings (phone turned off?).

### Temporal / Sequence Features
- **Rolling speed variance:** Variance of speed over last 60 seconds (erratic driving).
- **Heading change rate:** Frequency of sharp turns (circling behavior).
- **Acceleration spikes:** From accelerometer — harsh braking, sudden acceleration.
- **Pattern of deviations:** Single deviation vs repeated deviations (one wrong turn vs systematic off-route).
- **Time since last anomalous ping.**

### Trip-Level Contextual Features
- **Time of day:** Late night trips are higher risk.
- **Trip area:** H3 hex of current location — some areas are inherently higher risk.
- **Trip type:** Pool (shared) trips have different norms than solo.
- **Requested vs actual route length ratio.**
- **Number of route recalculations by navigation.**

### Driver / Rider Features (from Feature Store)
- **Driver safety score:** Historical composite score from past trips.
- **Driver anomaly flag rate:** % of past trips flagged.
- **Driver total trips:** Experience level (new drivers more likely to deviate innocently).
- **Rider report history:** Has this rider frequently reported safety issues? (calibrate expectations).
- **Driver-rider match history:** Have they been paired before?

### Geo-Spatial Features
- **H3 hex risk score:** Historical anomaly rate in this hexagonal cell.
- **Road type:** Highway vs residential vs rural (rural roads have fewer alternatives).
- **Lighting conditions:** Proxy from time of day + area type.
- **Distance to nearest police station / hospital.**

### Feature Store Design
- **Online (real-time):** Per-trip state maintained in Flink (trajectory features). Driver/rider features in Redis (pre-fetched at trip start).
- **Offline:** Historical trip traces, driver aggregate features, H3 risk scores → Hive.
- **Train-serve consistency:** Trajectory features computed identically in training (from stored traces) and serving (from live stream). Same code path via shared library.

---

## Step 6: Model Selection

### Layer 0 — Rule-Based Heuristics (Fast Path)
- **Hard rules** that trigger immediate intervention:
  - Distance from route > 2 km for > 3 minutes → flag.
  - Speed > 160 km/h → flag.
  - Stopped for > 10 minutes in non-commercial area → flag.
  - GPS signal lost for > 5 minutes → flag.
- These run at every GPS ping with ~1ms latency.
- Catch ~20–30% of genuine anomalies with high precision.
- Act as safety net even if ML model fails.

### Layer 1 — ML Anomaly Scorer

**Approach A: Isolation Forest / Autoencoder (Unsupervised)**
- Train on normal trip trajectory feature vectors.
- At inference, compute anomaly score = reconstruction error (autoencoder) or isolation score.
- **Pros:** Doesn't need labeled anomaly data. Detects novel anomaly types.
- **Cons:** Higher false positive rate. Less discriminative for specific anomaly types.

**Approach B: Gradient Boosted Trees (Supervised) — Start Here**
- **LightGBM** trained on labeled data (safety incidents + synthetic anomalies).
- Input: all features from Section 5 computed at each GPS ping.
- Output: P(anomaly | features) and anomaly type probabilities.
- **Why start here:** Handles tabular features well, fast inference (~1ms per prediction), interpretable (SHAP), works with limited labeled data if augmented with synthetic examples.

**Approach C: LSTM / Temporal CNN (Sequence Model) — Scale To**
- Process the sequence of last N GPS pings (N=30, ~60 seconds) as a time series.
- **1D CNN or LSTM** learns temporal patterns: gradual drift, circling, stop-and-go.
- Captures patterns that individual-ping features miss.
- Input: sequence of (lat, lon, speed, heading, distance_from_route, stop_flag) for last 30 pings.
- Output: anomaly score, anomaly type.

**Approach D: Hybrid Ensemble (Production)**
- Combine rule-based (L0) + LightGBM (pointwise features) + LSTM (sequence patterns).
- Weighted average or stacking model to produce final risk score.
- Each model covers different failure modes.

### Risk Aggregator
- Don't alert on a single anomalous ping — require **temporal persistence**.
- Exponential moving average of anomaly scores over a 60-second window.
- Only trigger intervention when smoothed score exceeds threshold for >30 seconds.
- Prevents false alarms from GPS jitter, brief navigation recalculations, legitimate stops.

---

## Step 7: Training Pipeline

**Dataset Creation:**
- **Positive samples:** GPS traces from confirmed safety incidents (~5K–10K per year globally — very rare).
- **Synthetic positives:** Programmatically inject anomalies into normal trips:
  - Random route deviations (shift GPS points off-route).
  - Artificial stops in unusual locations.
  - Speed anomalies (artificially increase/decrease speed).
  - Generate ~100K synthetic anomalous traces.
- **Negative samples:** Random sample of normal completed trips (~1M traces).
- Feature extraction: compute all features from Section 5 at each GPS ping of each trace.

**Train/Validation/Test Split:**
- **Time-based:** Train on months 1–6, validate on month 7, test on month 8.
- **Stratified by anomaly type** to ensure rare types are represented.

**Class Imbalance:**
- ~99.9% of trips are normal. Extreme imbalance.
- Mitigation:
  - Synthetic anomaly augmentation (most impactful).
  - Focal loss / class-weighted loss.
  - Evaluate on AUC-PR (not accuracy — accuracy is meaningless at 99.9% negative rate).

**Training Schedule:**
- LightGBM: retrain monthly (anomaly patterns evolve slowly).
- LSTM: retrain quarterly (more expensive, needs more data).
- Rule thresholds: reviewed quarterly by safety team.

**Experiment Tracking:**
- MLflow: track hyperparameters, metrics, model versions.
- Critical: version both training data (which incidents were included) and model — regulatory requirement for safety systems.

---

## Step 8: Evaluation Metrics

### Offline Metrics

| Metric | Purpose |
|--------|---------|
| **Recall (detection rate)** | Primary — what % of true anomalies are caught? Target ≥ 90% for threats. |
| **Precision** | What % of flags are real anomalies? Target ≥ 30% (tolerant of false positives for safety). |
| **AUC-PR** | Better than AUC-ROC for extreme class imbalance. |
| **Mean detection latency** | How many seconds after anomaly onset does the model flag it? Target < 30s. |
| **False positive rate per 1000 trips** | Must be low enough that interventions don't overwhelm ops team. Target < 5 per 1000 trips. |
| **Per-anomaly-type recall** | Ensure all anomaly types are detected, not just the common ones. |

### Online Metrics

| Metric | Purpose |
|--------|---------|
| **Safety incident rate** | Post-trip safety reports per million trips (primary business metric) |
| **Time-to-intervention** | Median time from anomaly onset to intervention action |
| **Check-in response rate** | % of riders who respond to "Are you OK?" push notifications |
| **False alarm rate** | % of safety check-ins where rider confirms everything is fine |
| **Ops team alert volume** | Must be manageable — not flood the team |
| **Trip completion rate** | Ensure system doesn't cause unnecessary trip cancellations |

### Guardrail Metrics
- System latency: end-to-end from GPS ping to risk score update (< 5 seconds).
- Model serving error rate.
- GPS coverage: % of active trips with sufficient GPS ping frequency.

---

## Step 9: Model Serving

### Real-Time Streaming Inference (Primary)

This is a **streaming** system — not request/response. The model continuously processes GPS pings.

**Processing Flow (per GPS ping, < 5 seconds end-to-end):**

| Stage | Latency | Details |
|-------|---------|---------|
| GPS ping ingestion | ~50ms | Kafka consumer reads from trip_gps_events topic |
| State update | ~5ms | Flink updates per-trip state (position, speed, deviation) |
| Feature computation | ~10ms | Compute all trajectory features from updated state |
| L0 rule check | ~1ms | Hard rules — immediate flag if triggered |
| L1 model inference | ~3ms | LightGBM scoring on feature vector |
| L2 sequence model | ~15ms | LSTM on last 30 pings (only if L1 score > 0.2) |
| Risk aggregation | ~2ms | EMA smoothing over 60s window |
| Intervention decision | ~1ms | Map smoothed score → action |
| **Total** | **~87ms** | Per ping, well within 5-second budget |

**Infrastructure:**
- **Flink cluster:** Processes GPS streams, maintains per-trip state. Keyed by trip_id. Checkpointed to RocksDB for fault tolerance.
- **Model embedding:** LightGBM model loaded directly into Flink operators (no external model service call — minimizes latency). Model binary updated via sidecar when new version available.
- **LSTM service:** Separate gRPC service on GPU for sequence model. Called only for ambiguous cases (~10% of pings). Flink calls this asynchronously.
- **Intervention service:** Downstream service that sends push notifications, alerts ops team, contacts emergency services.

### Model Cascading (Cost Optimization)
1. **L0 rules:** Every ping (~1ms). Catches obvious anomalies.
2. **L1 LightGBM:** Every ping (~3ms). Low-cost, embedded in Flink.
3. **L2 LSTM:** Only when L1 score > 0.2 (~10% of pings, ~15ms). Expensive but more accurate.
- This cascading reduces GPU costs by ~90%.

### Fallback
- If ML model fails → L0 rules continue operating (never disabled).
- If Flink state is lost → rebuild from last checkpoint. During recovery, only L0 rules active.
- If GPS stream stops → itself is an anomaly signal → flag after 5-minute gap.

---

## Step 10: Scaling the System

- **Scale:** Millions of concurrent active trips. Each generates a ping every 1–4 seconds → millions of events per second globally.
- **Flink scaling:** Partition by trip_id. Each Flink task manager handles ~50K concurrent trips. Scale horizontally by adding task managers.
- **State management:** Per-trip state is ~2KB (last 30 pings + computed features). 1M concurrent trips = ~2GB total state. Fits in memory.
- **Kafka partitioning:** Partition trip_gps_events by trip_id to ensure all pings for a trip go to same Flink operator (stateful processing).
- **GPU scaling for LSTM:** Auto-scale GPU pods based on queue depth. Only ~10% of pings need LSTM → manageable load.
- **Geo-distribution:** Deploy Flink clusters per region to minimize GPS ping latency (process in the region where the trip is happening).
- **State TTL:** Trip state expires 30 minutes after trip completion. Prevents state accumulation.

---

## Step 11: Monitoring & Observability

### Data Monitoring
- **GPS ping frequency:** Alert if average ping rate drops (phone OS changes, SDK bugs).
- **GPS accuracy:** Monitor reported accuracy of GPS points. Low accuracy → increased false positives.
- **Feature distribution drift:** Monitor key features (speed distribution, deviation distances) across all active trips. Alert on sudden shifts.
- **Label pipeline health:** Monitor safety report volumes. Unusual drops may indicate logging issues.

### Model Monitoring
- **Anomaly score distribution:** Track global distribution of risk scores. Shifts indicate model drift or changing conditions (e.g., road construction causing widespread "deviations").
- **Flag rate:** % of active trips with risk score > threshold. Should be relatively stable. Sudden spikes need investigation.
- **Per-anomaly-type flag rate:** Monitor each type independently.
- **False alarm rate:** Track from rider check-in responses (rider says "I'm fine" → false alarm).
- **Detection latency:** Time from anomaly onset to flag — should remain < 30s.

### System Monitoring
- Flink lag: consumer lag on Kafka topic (must stay < 5 seconds).
- Flink checkpoint duration and failure rate.
- LSTM service latency and error rate.
- Intervention delivery latency (push notification delivery time).
- Dashboard: Grafana with PagerDuty for critical alerts (Flink lag > 10s, model error rate > 1%).

### Explainability
- For every flagged trip, log the **top contributing features** (SHAP for LightGBM, attention weights for LSTM).
- Safety ops team sees: "Trip flagged: route deviation of 1.2km for 4 minutes, driver heading away from destination, area risk score: high."
- Critical for trust and actionability.

---

## Step 12: Feedback Loop

**Continuous Improvement Cycle:**
1. Every intervention is logged: (trip_id, risk_score, anomaly_type, action_taken, outcome).
2. Outcomes collected:
   - Rider check-in response ("I'm fine" vs "I need help").
   - Post-trip safety reports.
   - Ops team investigation results (confirmed incident vs false alarm).
3. Confirmed incidents → strong positive labels for retraining.
4. False alarms → hard negative examples (tricky normal trips that look anomalous).
5. Monthly model retrain incorporates new labels.

**Avoiding Feedback Loop Bias:**
- **Detection bias:** We only investigate flagged trips. Unflagged trips with real anomalies go undetected. Mitigation: randomly sample ~0.1% of unflagged trips for human review (estimate false negative rate).
- **Intervention effect:** When we intervene (check-in notification), it may change behavior (driver corrects route). This means the "outcome" label is polluted. Track pre-intervention anomaly features as the true signal, not post-intervention outcomes.
- **Threshold creep:** As we add more labeled data, model gets better → flag rate drops → safety team raises thresholds → miss more. Track absolute recall on held-out incident data across model versions.

---

## Step 13: Experimentation (A/B Testing)

**Experiment Design:**
- **Shadow mode (primary approach):** New model runs alongside production model. Both compute risk scores. Only production model's actions are executed. Compare scores and flags.
- **Cannot do traditional A/B for safety:** We cannot allow a control group to receive worse safety protection.

**Evaluation Strategy:**
- **Shadow comparison:** New model flags X trips that old model missed. Human reviewers assess those trips — were they genuinely anomalous?
- **Threshold experiments:** A/B test different intervention thresholds (e.g., send check-in at 0.6 vs 0.7). Measure false alarm rate vs detection rate.
- **Intervention type experiments:** A/B test different intervention messages (e.g., "Are you OK?" vs "Tap if you need help" vs auto-share location with emergency contact).

**Challenges:**
- **Rare events:** True safety incidents are ~0.001% of trips. Need months of data for statistical significance on incident reduction.
- **Proxy metrics:** Use false alarm rate and detection rate on synthetic anomalies as faster proxies.
- **Ethical constraints:** Never deliberately reduce safety for a control group. Use one-sided tests: new model must be at least as safe as current model.

---

## Step 14: Failure Modes & Edge Cases

| Failure Mode | Mitigation |
|-------------|------------|
| **GPS jitter / tunnels** | GPS accuracy filter: ignore pings with accuracy > 50m. In tunnels, extrapolate from last known position + expected route. Don't flag during known tunnel segments. |
| **Construction / road closures** | Integrate real-time road closure data. If navigation recalculates route, update expected route accordingly. |
| **Driver taking a known shortcut** | Learn common alternative routes from historical data. Build route corridor (not single polyline) representing normal paths between OD pairs. |
| **Legitimate stops** (gas, bathroom, passenger request) | Classify stop location type (gas station, rest area = benign). Require stops to be in unusual locations AND prolonged to flag. |
| **New roads / map errors** | Cross-reference with map freshness. If route deviation follows a road not in our map, lower anomaly score. |
| **Shared rides (Pool)** | Multiple stops are expected. Use Pool-specific expected route with planned stops. |
| **Rural areas with poor GPS** | Lower confidence in GPS features. Lean more on speed/acceleration features from sensors. Wider route corridor tolerance. |
| **Model serving failure** | L0 rules always active (no ML dependency). Flink checkpointing enables fast recovery. |
| **Adversarial evasion** (driver spoofing GPS) | Detect GPS spoofing: check consistency between GPS speed and accelerometer. Sudden location jumps without corresponding acceleration → flag. |
| **Night-time trips in unfamiliar areas** | Higher base risk score for late-night + low-familiarity area. Lower intervention thresholds. |

---

## Step 15: Trade-offs Discussion

| Trade-off | Decision | Rationale |
|-----------|----------|-----------|
| **Recall vs False Alarm Rate** | High recall (≥90%), tolerate moderate false alarms (~5 per 1000 trips) | Safety-critical system — missing a real incident is far worse than an unnecessary check-in |
| **Real-time vs Batch** | Real-time streaming (not batch) | Safety requires intervention during the trip, not after. Batch analysis is supplementary for post-hoc review |
| **Rules vs ML** | Hybrid — rules as safety net, ML for nuance | Rules catch obvious cases instantly; ML catches subtle patterns. Rules never fail (no model dependency) |
| **Single model vs Cascade** | Cascade (L0 → L1 → L2) | Most pings are normal — don't waste GPU on them. Reserve expensive LSTM for ambiguous cases |
| **Sensitivity vs UX** | Tiered intervention (silent → check-in → emergency) | Don't alarm riders for low-confidence flags. Escalate proportionally to risk score |
| **Model embedded in Flink vs External service** | LightGBM embedded, LSTM external | Embedding avoids network hop (faster). LSTM is too large to embed but called rarely |
| **Privacy vs Safety** | Collect GPS during trips only, strict retention policies | GPS data essential for safety. Minimize retention, anonymize for training |
| **Global vs Regional model** | Global model with regional features (H3 risk scores, local speed limits) | Simpler to maintain. Regional patterns captured by geo-features |

---

## Step 16: Iterative Improvements

**Phase 1 (MVP):**
- L0 rule-based system only: route deviation >1km, speed >150km/h, stop >10min in unusual area.
- Simple distance-from-route threshold with temporal persistence (flag after 3 min off-route).
- Manual threshold tuning by safety team.
- Establish baseline flag rate and false alarm rate.

**Phase 2 (ML Scoring):**
- LightGBM anomaly scorer with ~30 tabular features.
- Route corridor model (normal distribution of paths between common OD pairs) replacing single-polyline route.
- Tiered intervention system (silent → check-in → emergency).
- Position-based stop classification (gas station vs random residential).

**Phase 3 (Sequence Model):**
- LSTM/Temporal CNN over GPS ping sequences for temporal pattern detection.
- Model cascading: L0 → L1 (LightGBM) → L2 (LSTM).
- Sensor fusion: accelerometer + gyroscope data for unsafe driving detection.
- GPS spoofing detection module.

**Phase 4 (Advanced Context):**
- Historical route corridor learning: per-OD-pair normal trajectory distributions using variational autoencoders.
- Graph neural networks on road network for context-aware deviation scoring.
- Multi-modal: combine GPS anomalies with in-app behavior (rider opened emergency button but didn't press, rider stopped interacting with phone).
- Predictive risk: score trip risk at dispatch time (before anomaly occurs) based on route, time, area, driver history.

**Phase 5 (Proactive Safety):**
- **Pre-trip risk scoring:** At dispatch, estimate trip risk → assign higher-safety-score drivers to higher-risk trips.
- **Real-time driver coaching:** If driving pattern is mildly anomalous (harsh braking), send gentle coaching nudge.
- **Cross-signal fusion:** Combine trip anomaly with chat abuse detection, rider app behavior, driver app behavior for holistic safety scoring.
- **Reinforcement learning:** Optimize intervention timing and type to maximize rider safety response rate while minimizing false alarm fatigue.
- **Federated learning:** Train on device sensor data without centralizing raw sensor streams (privacy-preserving).

---

## Summary Table

| Aspect | Details |
|--------|---------|
| **Problem Type** | Real-time streaming anomaly detection on GPS trajectories + risk scoring + anomaly type classification |
| **Input / Output** | Input: streaming GPS pings (lat, lon, speed, bearing, timestamp), expected route, trip/driver/rider metadata → Output: anomaly score (0–1), anomaly type, severity, intervention action |
| **Key Features** | Distance from expected route, stop detection (location + duration), speed vs limit, heading deviation, cumulative deviation, rolling speed variance, H3 area risk score, driver safety history, time of day |
| **Model Choice** | L0: rule-based heuristics; L1: LightGBM (per-ping features, embedded in Flink); L2: LSTM/Temporal CNN (sequence patterns, external GPU service); Risk aggregator: EMA smoothing |
| **Serving Mode** | Real-time streaming (Flink) — continuous processing of GPS pings, not request/response. Model cascade for cost efficiency |
| **Key Metrics (Offline)** | Recall ≥90%, AUC-PR, mean detection latency <30s, FP rate <5 per 1000 trips |
| **Key Metrics (Online)** | Safety incident rate, time-to-intervention, false alarm rate (from rider check-in responses), ops alert volume |
| **Latency Requirement** | < 5 seconds end-to-end (GPS ping → risk score update); ~87ms per ping processing; intervention within 30 seconds of anomaly onset |
