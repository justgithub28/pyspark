# Solution: Fraud and Abuse Detection System for Uber Trips and Accounts

---

## Step 0: Problem Clarification

**What are we solving?**
Build a system that detects fraudulent and abusive behavior across the Uber platform in real time. This spans multiple fraud surfaces:

1. **Payment fraud:** Stolen credit cards, chargebacks, promo abuse, fare manipulation
2. **Account fraud:** Fake accounts, account takeover (ATO), multi-accounting
3. **Trip fraud:** GPS spoofing by drivers, ghost rides (trips that didn't happen), collusion between rider and driver
4. **Promo/incentive abuse:** Referral fraud, coupon stacking, bonus gaming by drivers

**Clarifying questions:**
- **What are we predicting?** P(fraud | transaction/event) — the probability that a given event (trip request, payment, account action, promo redemption) is fraudulent.
- **Problem type?** Binary classification (fraud vs legitimate), with multiple specialized models per fraud type.
- **Business goal?** Minimize financial losses from fraud while maintaining a smooth user experience (minimize false positives that block legitimate users).
- **Users?** Both riders and drivers can be perpetrators or victims. Internal ops teams review flagged cases.
- **Constraints:**
  - Real-time: must score trip requests and payments at transaction time (< 100ms)
  - High precision critical — blocking a legitimate user is costly (churn, support tickets)
  - Extreme class imbalance: fraud rate ~0.1–1% of transactions
- **Scale:** Hundreds of millions of trips/month, billions of payment events, ~10K–50K QPS for real-time scoring.

**Input → Output:**
- Input: transaction/event features (user, device, payment, trip, location, behavioral signals)
- Output: fraud risk score (0–1) + fraud type classification + recommended action (allow / review / block)

**Success metrics:**
- Business: fraud loss rate ($ lost / $ gross bookings), false positive rate, user friction rate, manual review volume
- ML: Precision, Recall, AUC-PR (precision-recall curve — better than AUC-ROC for imbalanced data), detection rate at fixed FPR

---

## Step 1: Problem Formulation

**Primary formulation:** **Supervised binary classification** — predict P(fraud | event features).

**Multiple specialized models** (not one monolithic model):

| Fraud Surface | ML Formulation |
|---------------|----------------|
| Payment fraud | Binary classification: P(chargeback \| payment) |
| Account takeover | Anomaly detection + classification: is this login behavior anomalous? |
| Promo abuse | Binary classification: P(abuse \| promo_redemption) |
| Trip fraud (GPS spoofing) | Anomaly detection: does trip trajectory match expected route? |
| Collusion | Graph-based: detect suspicious rider-driver clusters |

**Learning paradigm:**
- Supervised learning for known fraud patterns (labeled historical data)
- Unsupervised / anomaly detection for novel fraud patterns (autoencoders, isolation forests)
- Semi-supervised: use small labeled set + large unlabeled data
- Online learning: fraud patterns evolve rapidly — models must adapt

**Why multiple models?** Each fraud type has different features, different base rates, and different cost structures. A single model can't optimize across all surfaces.

---

## Step 2: System Overview (High-Level Architecture)

```
┌────────────────┐    ┌────────────────┐    ┌──────────────────┐
│  Event Stream  │───▶│ Feature Engine  │───▶│  Feature Store    │
│  (Kafka)       │    │ (Flink)         │    │ (Online + Offline)│
└────────────────┘    └────────────────┘    └────────┬─────────┘
                                                      │
                           ┌──────────────────────────┘
                           ▼
              ┌──────────────────────┐
              │   Rules Engine       │ ← Hard rules (blocklists, velocity limits)
              │   (1st layer)        │
              └──────────┬───────────┘
                         │ not blocked
                         ▼
              ┌──────────────────────┐
              │   ML Scoring Service │ ← Multiple fraud models
              │   (2nd layer)        │
              └──────────┬───────────┘
                         │ risk score
                         ▼
              ┌──────────────────────┐
              │  Decision Engine     │ ← Thresholds, actions, routing
              │  (3rd layer)         │
              └──────────┬───────────┘
                    ┌────┼─────┐
                    ▼    ▼     ▼
               Allow  Review  Block
                         │
                         ▼
              ┌──────────────────────┐
              │   Human Review       │ ← Ops team reviews borderline cases
              │   Queue              │
              └──────────┬───────────┘
                         │ labels
                         ▼
              ┌──────────────────────┐
              │  Feedback Loop &     │
              │  Monitoring          │
              └──────────────────────┘
```

**Three-layer architecture:**
1. **Rules Engine:** Fast, deterministic checks (blocklisted cards, known fraud devices, velocity limits). Catches obvious fraud in < 5ms.
2. **ML Scoring:** Multiple specialized models score the event. Returns risk scores per fraud type.
3. **Decision Engine:** Combines rule output + ML scores + business logic → action (allow / step-up verification / manual review / block).

---

## Step 3: Data Collection

**Data sources:**

| Source | Examples |
|--------|----------|
| Payment data | Card BIN, payment method, billing address, chargeback history, card age |
| Account data | Account age, email domain, phone carrier, sign-up channel, verification status |
| Device data | Device fingerprint, IP address, device model, OS, app version, jailbroken/rooted flag |
| Behavioral data | Session patterns, click velocity, typing speed, app navigation patterns |
| Trip data | Pickup/dropoff locations, route taken vs expected, trip duration vs ETA, fare |
| Location data | GPS coordinates, H3 hex, geo-velocity (impossible travel detection) |
| Network/graph data | Connections between users sharing devices, IPs, payment methods, phone numbers |
| External data | IP reputation databases, card BIN databases, known fraud rings |

**Label generation:**
- **Chargebacks:** Payment processor reports chargebacks (delayed 30–90 days). This is the most reliable fraud label.
- **Manual review outcomes:** Ops team labels cases as fraud/legit (available within hours/days).
- **Rule triggers:** Hard rule violations serve as noisy but fast labels.
- **User reports:** Riders/drivers reporting suspicious activity.

**Delayed labels challenge:** Chargebacks can arrive 30–90 days later. Solutions:
- Use proxy labels (manual review, rule triggers) for faster signal
- Train with available labels, retrain when chargeback labels mature
- Maintain separate models for "fast labels" (hours) and "slow labels" (months)

**Data privacy:** PII anonymized/hashed, comply with GDPR/CCPA, device fingerprinting within policy bounds, data retention policies enforced.

---

## Step 4: Data Processing & Storage

**Streaming pipeline (Flink/Kafka) — critical path:**
- Real-time feature computation: velocity counts (transactions in last 1h/24h), session behavior aggregation
- Device fingerprint resolution
- Graph feature updates (new edges: user ↔ device, user ↔ IP, user ↔ payment)
- Event enrichment: join with account data, payment data, geo data

**Batch pipeline (Spark):**
- Daily aggregation of historical fraud patterns
- Graph construction and community detection
- Training dataset generation with mature labels
- Feature backfill for new features

**Storage:**
- Raw events → Data Lake (S3/HDFS) with encryption at rest
- Real-time features → Redis (velocity counters, session state)
- Graph data → Graph database (Neo4j / Neptune) for relationship queries
- Fraud labels → Hive/data warehouse with label maturity tracking
- Blocklists → Redis (low-latency lookups)

**Data quality:**
- Schema validation on all incoming events
- Monitor for logging gaps (missing events → blind spots for fraud)
- Validate label quality: track label flip rate (cases initially labeled legit that later become chargebacks)

---

## Step 5: Feature Engineering

### Identity & Account Features

| Feature | Description |
|---------|-------------|
| Account age | Days since registration |
| Verification level | Email/phone/ID verified |
| Email domain risk | Free email vs corporate, disposable email flag |
| Account changes recency | Password/email/phone changed in last 24h (ATO signal) |
| Number of payment methods | Unusually high → suspicious |

### Device & Session Features

| Feature | Description |
|---------|-------------|
| Device fingerprint hash | Unique device identifier |
| Device-account ratio | How many accounts on this device? |
| IP risk score | VPN/proxy/TOR detection, IP reputation |
| Geo-velocity | Distance between consecutive logins / time (impossible travel) |
| Session anomaly score | Deviation from user's typical session behavior |
| Jailbroken/rooted | Higher risk for GPS spoofing |

### Payment Features

| Feature | Description |
|---------|-------------|
| Card BIN risk | Known high-fraud BINs |
| Card age on platform | Newly added card → higher risk |
| Billing-shipping distance | Billing address far from pickup location |
| Payment failure rate | Multiple declined cards in session |
| Transaction velocity | # of transactions in last 1h, 6h, 24h |
| Average transaction amount vs current | Unusual spend pattern |

### Trip-Specific Features

| Feature | Description |
|---------|-------------|
| Trip distance vs straight-line | Excessive detour → fare manipulation |
| GPS consistency | Smoothness of GPS trace (spoofed GPS has characteristic noise patterns) |
| Pickup/dropoff anomaly | Trip starts/ends at same location, suspicious patterns |
| Driver-rider repeat pairing | Same pair taking suspiciously many trips (collusion) |
| Surge multiplier at request time | High-surge trips more attractive for fraud |

### Graph/Network Features

| Feature | Description |
|---------|-------------|
| Shared device count | Accounts sharing same device fingerprint |
| Shared IP count | Accounts sharing same IP |
| Shared payment instrument | Cards used across multiple accounts |
| Community cluster risk | Risk score of the user's graph neighborhood |
| Degree centrality | Highly connected accounts in fraud network |

### Temporal Features

| Feature | Description |
|---------|-------------|
| Time of day / day of week | Fraud patterns vary by time |
| Velocity features | Count of events in sliding windows (1h, 6h, 24h, 7d) |
| Time since last event | Dormant account suddenly active |
| Seasonality | Holiday fraud spikes |

**Feature Store:**
- **Online (Redis):** Velocity counters, device fingerprint mappings, real-time session features, graph degree counts. Updated in real-time via Flink.
- **Offline (Hive):** Historical aggregates, graph community features, batch-computed behavioral profiles. Updated daily.

**Train-serve consistency:** Critical for fraud — even small skew can degrade detection. Use log-and-wait: log all features at scoring time, join with labels later for training.

---

## Step 6: Model Selection

### Layer 1: Rules Engine (not ML, but essential)
- Blocklist lookups (known fraud devices, cards, IPs)
- Hard velocity limits (e.g., > 10 transactions in 1 hour → block)
- Impossible travel rules
- **Why?** Catches known patterns instantly, interpretable, easy to update

### Layer 2: ML Models

**Start simple:**
- **LightGBM / XGBoost** for each fraud surface (payment, account, trip, promo)
- Strong baseline, handles mixed feature types well, fast inference (< 5ms)
- Highly interpretable via SHAP — critical for fraud investigation and regulatory compliance

**Scale up:**
- **Deep Neural Network (DNN):** For payment fraud with rich behavioral sequences. Capture complex feature interactions.
- **Graph Neural Network (GNN):** For detecting fraud rings. Message-passing on user-device-payment graph to propagate risk signals through the network.
- **Autoencoder / Isolation Forest:** Unsupervised anomaly detection for novel fraud patterns not seen in training data.
- **Sequence model (LSTM/Transformer):** For session-level behavior modeling — detect ATO by identifying session behavior deviating from user's historical pattern.

**Model cascading:**
1. Rules engine (< 5ms) — block obvious fraud, allow obvious legit
2. Lightweight LightGBM (< 10ms) — score remaining events
3. Deep model (< 50ms) — only for borderline cases (score between thresholds)

**Why cascading?** Most events are clearly legitimate. Don't waste expensive model inference on them. Reserve deep models for the hard 5–10% of cases.

### Ensemble Strategy
- Final risk score = weighted combination of per-surface model scores
- Weights tuned to optimize precision at target recall

**Explainability:** SHAP values for every prediction — critical for:
- Ops team reviewing flagged cases ("why was this flagged?")
- Regulatory compliance
- Model debugging
- User-facing explanations ("Your payment was flagged because...")

---

## Step 7: Training Pipeline

**Dataset creation:**
- Positive samples: confirmed fraud (chargebacks, manual review = fraud, rule-triggered + confirmed)
- Negative samples: transactions with no chargeback after 90-day maturity window
- **Label maturity:** Only use labels that have had sufficient time to mature (90 days for chargebacks)

**Class imbalance (critical — fraud rate ~0.1–1%):**
- **SMOTE** or **ADASYN** for oversampling (use with care — can introduce artifacts)
- **Cost-sensitive learning:** Assign higher weight to fraud class. Weight ratio = cost of missed fraud / cost of false positive (~100:1 or higher)
- **Focal loss:** Down-weight easy negatives, focus learning on hard examples
- Use **AUC-PR** (not AUC-ROC) as primary metric — more informative for imbalanced data

**Train/val/test split:**
- **Temporal split only** — never random split (fraud patterns are non-stationary)
- Train: months 1–4, Validation: month 5, Test: month 6
- Validate on most recent data to simulate production

**Adversarial robustness:**
- Fraudsters adapt to detection — retrain frequently (daily for LightGBM, weekly for DNN)
- Monitor for concept drift: fraud patterns shift as adversaries learn to evade
- Periodically retrain from scratch (not just incremental) to avoid memorizing stale patterns

**Infrastructure:**
- Experiment tracking: MLflow
- Model registry with approval workflow (fraud models need ops team sign-off before deployment)
- Distributed training for GNN (full graph doesn't fit in single GPU memory)
- Hyperparameter tuning: Bayesian optimization, with AUC-PR as objective

---

## Step 8: Evaluation Metrics

### Offline Metrics

| Metric | Why |
|--------|-----|
| **AUC-PR** | Primary metric — better than AUC-ROC for imbalanced data |
| **Precision @ fixed recall** | e.g., "What precision do we get at 80% recall?" — directly maps to business trade-off |
| **Recall @ fixed FPR** | "How much fraud do we catch if we allow only 0.1% false positive rate?" |
| **F1-score (weighted)** | Harmonic mean, but must weight by cost |
| **Detection rate by fraud type** | Ensure no fraud surface is blind |

### Online Metrics

| Metric | Description |
|--------|-------------|
| **Fraud loss rate** | $ lost to fraud / $ gross bookings (primary business metric) |
| **False positive rate** | % of legitimate transactions blocked (impacts user experience) |
| **Manual review volume** | # cases sent to ops team per day (operational cost) |
| **Detection latency** | Time from fraud event to detection |
| **User friction rate** | % of users experiencing step-up verification |
| **Chargeback rate** | Tracked by payment processors — must stay below network thresholds |
| **Account takeover rate** | Successful ATOs per month |
| **Scam report rate** | User-reported fraud incidents |

**Offline ≠ Online:** Fraudsters adapt in real time. A model with great offline AUC-PR may degrade quickly online as adversaries find evasion patterns. Continuous monitoring is essential.

---

## Step 9: Model Serving (CRITICAL)

### Real-Time Scoring Path (< 100ms end-to-end)

**Request flow (on trip request / payment):**
1. Event arrives at scoring gateway
2. **Rules engine (< 5ms):** Blocklist check, hard velocity limits
   - If blocked → reject immediately
   - If clearly safe (whitelisted user, low-risk signals) → allow
3. **Feature assembly (< 20ms):**
   - Fetch real-time features from Redis (velocity counters, session state, device fingerprint)
   - Fetch pre-computed features from online feature store (user profile, historical aggregates)
   - Compute cross features on the fly
4. **ML scoring (< 30ms):**
   - Run LightGBM for primary scoring
   - If borderline (score between low and high threshold) → run deep model
5. **Decision engine (< 5ms):**
   - Combine rule + ML scores
   - Apply action thresholds:
     - Score < 0.1 → **Allow**
     - 0.1 ≤ Score < 0.7 → **Step-up verification** (OTP, selfie, ID check)
     - Score ≥ 0.7 → **Block** + queue for review

**Latency budget:** 5 + 20 + 30 + 5 = ~60ms (well within 100ms target)

### Async / Batch Scoring

- **Post-trip analysis:** Run deeper models (GNN on graph, sequence model on full session) after trip completion. If fraud detected → flag for recovery.
- **Daily batch sweeps:** Run anomaly detection models on all accounts. Detect patterns not visible in real-time (e.g., slow-burn multi-accounting).
- **Periodic graph analysis:** Recompute fraud ring communities weekly.

### Serving Infrastructure
- Model serving: ONNX Runtime for LightGBM (< 1ms inference), TensorFlow Serving for DNN
- Rules engine: custom in-memory engine with hot-reloadable rule configs
- Feature store: Redis cluster with read replicas
- Decision engine: configurable thresholds per market (different fraud patterns by country)

---

## Step 10: Scaling the System

- **QPS:** Payment scoring ~10K–50K QPS globally. Horizontally scale stateless scoring services behind load balancer.
- **Rules engine:** In-memory, O(1) lookups for blocklists. Replicated across all scoring pods. Hot-reload for rule updates.
- **Feature store (Redis):** Clustered with sharding by user_id. Read replicas for high throughput. Pipeline reads to batch multiple feature fetches.
- **Model serving:**
  - LightGBM: CPU-based, very fast (< 1ms). Can handle 10K+ QPS per pod.
  - DNN (cascaded): Only invoked for ~5–10% of events. GPU-based inference servers with auto-scaling.
- **Graph processing:** GNN inference is expensive. Run asynchronously, not in real-time path. Pre-compute graph embeddings daily, serve from cache.
- **Geo-partitioning:** Different fraud patterns by region. Deploy region-specific models + rules to reduce latency and improve relevance.
- **Blocklist size:** Millions of entries. Use Bloom filters for fast probabilistic checks, with Redis for confirmation.

---

## Step 11: Monitoring & Observability

**Model monitoring:**
- **Prediction distribution shift:** Monitor daily score distribution. If mean score drifts significantly → possible data issue or adversarial adaptation.
- **Feature drift:** Track distribution of key features (e.g., velocity counts, device fingerprint diversity). Alert on sudden shifts.
- **Detection rate trending:** Daily/weekly fraud detection rate by type. Alert if detection rate drops.
- **False positive rate trending:** Monitor blocks on known-good users.
- **Label delay monitoring:** Track chargeback arrival rate. Alert if chargebacks spike (model missing new fraud pattern).

**System monitoring:**
- Latency: p50 < 30ms, p95 < 60ms, p99 < 100ms for real-time scoring
- Error rate, timeout rate
- Feature store read latency and cache hit rate
- Rules engine rule hit rates (track which rules fire most)

**Adversarial monitoring (fraud-specific):**
- Track fraud attempt patterns: are fraudsters probing the system? (e.g., gradually increasing transaction amounts to find thresholds)
- Monitor for coordinated attacks (spike in account creations from same IP range)
- Track evasion patterns: fraud getting through → analyze missed cases for new patterns

**Alerting:**
- Automated alert if fraud loss rate exceeds threshold
- Alert if false positive rate spikes > 2x baseline
- Alert if model scoring latency exceeds SLA
- PagerDuty integration for critical spikes

---

## Step 12: Feedback Loop

**Closed loop:**
1. Model scores event → action taken (allow/review/block)
2. Outcome observed: chargeback (30–90d), manual review verdict (hours/days), user report
3. Labels flow back into training data
4. Model retrained daily (LightGBM), weekly (DNN), monthly (GNN)

**Fast feedback channels:**
- Manual review verdicts: ops team labels cases within hours → fast retraining signal
- User reports: rider/driver reports fraud → immediate label + investigation
- Rule triggers: serve as noisy but fast labels

**Slow feedback channels:**
- Chargebacks: 30–90 day delay. Most reliable label. Used for final model evaluation.

**Continuous training:**
- LightGBM retrained daily with latest mature labels
- DNN retrained weekly with expanded data window
- Graph features recomputed daily

**Bias risks & mitigation:**
- **Selection bias:** We only observe outcomes for transactions we allowed. Blocked transactions never generate chargebacks (no label). Mitigation: periodically allow a tiny random sample of borderline cases through (exploration) to collect unbiased labels.
- **Feedback loop amplification:** If model blocks users from certain demographics at higher rates → fewer data points from that demographic → model becomes more uncertain → blocks more. Mitigation: fairness monitoring by demographic, minimum exploration rate per segment.
- **Adversarial adaptation:** Fraudsters learn what gets blocked and adapt. Mitigation: don't expose exact reasons for blocks, inject randomness in thresholds, use ensemble to make evasion harder.

---

## Step 13: Experimentation (A/B Testing)

**Challenge:** Can't easily A/B test fraud models — allowing more fraud through to "test" is costly.

**Approaches:**

1. **Shadow mode:** New model scores all events in parallel with production model. Compare decisions. If new model catches more fraud without increasing false positives → promote.
2. **Backtest on labeled data:** Score historical events with new model. Compare detection rate and false positive rate on matured labels.
3. **Controlled rollout (canary):** Deploy new model to 5% of traffic. Monitor fraud loss rate and false positive rate for 1–2 weeks. Gradually increase.
4. **Holdout for exploration:** Reserve 1% of borderline cases for random allow/block to collect unbiased labels for evaluation.

**Metrics to track in experiment:**
- Primary: fraud detection rate at fixed FPR, fraud loss rate
- Secondary: manual review volume, user friction rate
- Guardrails: false positive rate must not increase > 10%, user churn must not increase

**Statistical considerations:**
- Low fraud base rate means large sample sizes needed for significance
- Use Bayesian A/B testing for faster convergence with rare events
- Minimum experiment duration: 4–6 weeks (to allow chargeback labels to mature)

---

## Step 14: Failure Modes & Edge Cases

| Failure Mode | Mitigation |
|-------------|------------|
| **New fraud pattern (zero-day)** | Unsupervised anomaly detection layer catches deviations from normal behavior even without labeled examples. Ops team escalation for manual pattern identification. |
| **Model scoring service down** | Circuit breaker → fall back to rules-only mode. Rules catch ~60% of known fraud. Allow low-risk transactions, block high-risk signals. |
| **Feature store latency spike** | Use cached/stale features with reduced confidence. Lower block threshold (be more conservative). |
| **Label poisoning** | Fraudster submits fake dispute → legitimate transaction labeled as fraud. Validate labels through multiple signals, require human confirmation for ambiguous cases. |
| **Cold start (new user)** | No behavioral history. Rely on device fingerprint, IP risk, payment method risk. Apply stricter thresholds for new accounts. |
| **Coordinated attack (fraud ring)** | Graph-based detection. Monitor for spikes in account creation, unusual referral patterns. Rate limit account creation per device/IP. |
| **False positive on VIP user** | Whitelist verified high-value accounts. Separate review queue for high-value users with faster SLA. |
| **GPS spoofing detection failure** | Cross-validate GPS with cell tower triangulation, Wi-Fi positioning. Check for GPS signal characteristics of spoofing apps. |
| **Cross-border fraud** | Different fraud patterns and regulations per country. Deploy country-specific models and rules. Shared global fraud ring detection. |

**Deployment safety:**
- All model deployments go through shadow mode (1 week) → canary (5% traffic, 1 week) → gradual rollout
- Rollback mechanism: instant switch back to previous model version if metrics degrade
- Ops team sign-off required for production deployment

---

## Step 15: Trade-offs Discussion

| Trade-off | Analysis |
|-----------|----------|
| **Precision vs Recall** | High recall (catch all fraud) → many false positives → user friction and churn. High precision (only block clear fraud) → more fraud slips through. Tune thresholds per market based on fraud loss tolerance. Use tiered actions (allow / verify / block) instead of binary decisions. |
| **Real-time vs Post-hoc detection** | Real-time prevents fraud before it happens but has latency constraints (limited features, simpler models). Post-hoc analysis catches more but damage is already done. Use both: real-time for prevention, post-hoc for recovery and model improvement. |
| **Rules vs ML** | Rules are interpretable, instant to deploy, catch known patterns. ML catches complex/novel patterns but is harder to debug. Use both in layers: rules as first filter, ML for the rest. |
| **Model complexity vs Latency** | GNN and deep sequence models are more powerful but too slow for real-time. Use model cascading: fast model for all, deep model for borderline cases only. |
| **User friction vs Security** | Step-up verification (OTP, selfie) catches more fraud but degrades experience. Apply proportionally: more friction for higher risk. Never add friction for clearly legitimate users. |
| **Exploration vs Exploitation** | Blocking all suspicious events means no label data for borderline cases. Allow a small controlled sample through for label collection. Cost: some fraud gets through. Benefit: better model over time. |
| **Global vs Local models** | Global model has more data but misses regional fraud patterns. Local models capture regional patterns but have less data. Use global model with regional fine-tuning and region-specific rules. |
| **Privacy vs Detection power** | More user data → better detection. But privacy regulations limit data usage. Use privacy-preserving techniques (federated learning, differential privacy) where required. Device fingerprinting must comply with platform policies. |

---

## Step 16: Iterative Improvements

**Phase 1 (MVP):**
- Rules engine with blocklists, velocity limits, known fraud patterns
- Single LightGBM model for payment fraud
- Manual review queue for flagged cases
- Basic monitoring dashboards

**Phase 2 (Multi-surface ML):**
- Specialized models per fraud type (payment, account, trip, promo)
- Model cascading (rules → LightGBM → DNN for borderline)
- SHAP-based explanations for ops team
- Automated retraining pipeline (daily)
- Real-time velocity features via Flink

**Phase 3 (Graph + Deep Learning):**
- Graph Neural Network for fraud ring detection
- Sequence model (Transformer) for session-level ATO detection
- Autoencoder for unsupervised anomaly detection (novel fraud patterns)
- Device fingerprint graph: detect device farms
- Cross-surface fusion: combine signals from all fraud surfaces

**Phase 4 (Advanced):**
- **Adversarial training:** Train models against simulated adversaries to improve robustness
- **Federated fraud detection:** Share fraud signals across Uber products (Rides, Eats, Freight) without sharing raw data
- **Real-time graph updates:** Streaming graph processing for instant fraud ring detection as new edges form
- **Behavioral biometrics:** Typing patterns, touch pressure, swipe gestures as soft authentication signals
- **LLM-assisted investigation:** Use LLMs to summarize fraud cases for investigators, generate investigation playbooks
- **Reinforcement learning for threshold optimization:** Learn optimal action thresholds that balance fraud loss vs user friction dynamically
- **Causal inference:** Measure true causal impact of fraud interventions (what would have happened if we hadn't blocked?)
- **Synthetic data generation:** Generate realistic fraud scenarios for training (GANs for fraud augmentation)

---

## Summary Table

| Aspect | Details |
|--------|---------|
| **Problem Type** | Binary classification (per fraud surface) + anomaly detection + graph-based clustering |
| **Input / Output** | Input: transaction/event features (user, device, payment, trip, graph, context) → Output: fraud risk score (0–1) + fraud type + recommended action (allow/verify/block) |
| **Key Features** | Transaction velocity, device fingerprint, IP risk, payment BIN risk, account age, geo-velocity, GPS consistency, graph connectivity, behavioral sequences |
| **Model Choice** | Rules engine (layer 1) → LightGBM (layer 2, all events) → DNN/GNN (layer 3, borderline cases). Autoencoder for novelty detection. |
| **Serving Mode** | Real-time scoring (< 100ms) with model cascading; async post-trip deep analysis; daily batch graph sweeps |
| **Key Metrics (Offline)** | AUC-PR, Precision @ fixed recall, Recall @ fixed FPR, detection rate by fraud type |
| **Key Metrics (Online)** | Fraud loss rate ($/bookings), false positive rate, manual review volume, user friction rate, chargeback rate |
| **Latency Requirement** | Real-time path: < 100ms (rules < 5ms, features < 20ms, ML < 30ms, decision < 5ms) |
