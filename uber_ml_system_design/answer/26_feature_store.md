# Solution: Feature Store — Critical ML Infrastructure for Uber

---

## Step 0: Problem Clarification

**What are we solving?**
Design a **Feature Store** — the central infrastructure layer that computes, stores, serves, and manages ML features across all of Uber's ML systems (ETA prediction, fraud detection, surge pricing, dispatch, recommendations, etc.).

A Feature Store solves the core problem of:
- **Duplication:** Every ML team reimplements the same feature computation logic independently
- **Train-serve skew:** Features computed differently offline (training) vs online (serving) → silent model degradation
- **Staleness:** Features aren't fresh enough for real-time decisions
- **Discoverability:** ML engineers don't know what features already exist

**Clarifying questions:**
- **What types of features?** Batch (daily aggregates), near-real-time (hourly), and real-time (per-request computed) features
- **Who are the users?** ML engineers building and serving models; data scientists exploring features for training; inference services fetching features at serving time
- **Consistency requirement?** Features used at training time must be identical to features served at inference time — zero tolerance for skew
- **Latency for serving?** Online feature reads must be < 10ms (p99) to fit within model serving SLAs
- **Scale?** Thousands of ML features, hundreds of models, millions of entities (users, drivers, trips, restaurants), billions of feature values, ~50K–100K QPS for online reads
- **Freshness requirements?** Varies: some features are fine daily (user tenure), others must be near-real-time (driver acceptance rate last 1 hour), others must be per-request (current location)

**Input → Output:**
- Input: raw event streams (trips, payments, GPS pings, clicks), batch data, entity IDs
- Output: a unified platform where features are computed once, stored consistently, and served to both training pipelines and online inference services

**Success metrics:**
- Business: reduction in ML development time (time-to-feature), reduction in train-serve skew incidents
- Platform: feature read latency (p99 < 10ms), feature freshness SLA adherence, feature reuse rate (% of features shared across teams), data pipeline reliability (SLA 99.9%)

---

## Step 1: Problem Formulation

A Feature Store is **infrastructure**, not a single ML model. But it must be designed with ML system design principles because it underpins every model at Uber.

**Core design problems to solve:**

| Problem | Solution Approach |
|---------|-------------------|
| Batch feature computation | Scheduled Spark/Hive jobs writing to offline store |
| Streaming feature computation | Flink streaming jobs writing to online store |
| Point-in-time correct joins | Time-travel queries — join features at the exact timestamp a training label was generated |
| Online serving | Low-latency key-value store (Redis) with < 10ms reads |
| Consistency guarantee | Single feature definition, dual writes to online + offline stores |
| Feature discovery | Metadata catalog with search, lineage, and documentation |
| Backfills | Re-compute historical features using the same logic as streaming pipeline |

**This is not a single ML model problem** — it's a **data systems + ML infrastructure** design problem. The framework still applies: we care about data, serving, monitoring, and trade-offs.

---

## Step 2: System Overview (High-Level Architecture)

```
┌─────────────────────────────────────────────────────────┐
│                   FEATURE REGISTRY                       │
│  (Metadata: feature definitions, owners, SLAs, lineage) │
└──────────────────────────┬──────────────────────────────┘
                           │ feature definitions
           ┌───────────────┼───────────────┐
           ▼               ▼               ▼
  ┌──────────────┐  ┌─────────────┐  ┌──────────────────┐
  │ Batch        │  │ Streaming   │  │ On-Demand /       │
  │ Computation  │  │ Computation │  │ Request-time      │
  │ (Spark/Hive) │  │ (Flink)     │  │ Computation       │
  └──────┬───────┘  └──────┬──────┘  └────────┬─────────┘
         │                 │                   │
         ▼                 ▼                   │
  ┌─────────────┐   ┌──────────────┐          │
  │ OFFLINE     │   │ ONLINE       │◀─────────┘
  │ STORE       │   │ STORE        │
  │ (Hive/S3)   │   │ (Redis/DDB)  │
  └──────┬──────┘   └──────┬───────┘
         │                 │
         ▼                 ▼
  ┌─────────────────────────────┐
  │      FEATURE SERVING API    │
  │  Training SDK  |  Online SDK │
  └──────┬───────────────┬──────┘
         │               │
         ▼               ▼
  ┌────────────┐  ┌───────────────┐
  │  Training  │  │  Inference    │
  │  Pipelines │  │  Services     │
  │  (offline) │  │  (real-time)  │
  └────────────┘  └───────────────┘
         │               │
         └───────┬────────┘
                 ▼
  ┌──────────────────────────────┐
  │  Monitoring & Observability  │
  └──────────────────────────────┘
```

**Three core stores:**
1. **Offline Store:** Hive/S3 — historical feature values for training data generation, supports time-travel
2. **Online Store:** Redis/DynamoDB — current feature values for real-time inference, < 10ms reads
3. **Feature Registry:** Metadata catalog — definitions, owners, SLAs, lineage, documentation

---

## Step 3: Data Collection

**Sources of raw data that feed the Feature Store:**

| Source | Examples | Feature Types Generated |
|--------|----------|------------------------|
| Trip events | Pickups, dropoffs, cancellations, fare | Driver/rider trip frequency, cancellation rate |
| GPS pings | Driver/rider location every 4s | Location features, movement patterns |
| Payment events | Transactions, chargebacks | Payment velocity, chargeback history |
| App events | Clicks, app opens, search queries | Engagement features, behavioral patterns |
| Driver events | Online/offline, acceptance, rejections | Acceptance rate, active hours |
| Restaurant/Eats events | Order placed, items viewed, ratings | Restaurant popularity, dish ratings |
| External data | Weather, events, traffic | Demand multipliers, context features |

**Label alignment (critical for ML correctness):**
- Features must be joinable with labels at the **exact timestamp** the label was generated
- Example: For a trip that started at 2:00 PM, the "driver acceptance rate" feature must be the value as of 2:00 PM — not today's value
- This is called **point-in-time correct (PIT) join** — a defining requirement for offline feature serving

**Data privacy & compliance:**
- PII features (user name, exact home address) must be anonymized or access-controlled
- GDPR right-to-deletion: ability to purge user features on request
- Data retention policies enforced per feature (e.g., behavioral features expire after 180 days)

---

## Step 4: Data Processing & Storage

### Batch Processing Pipeline (Spark/Hive)

**Schedule:** Hourly or daily depending on feature freshness SLA.

**What it does:**
- Read raw events from Data Lake (S3/HDFS)
- Compute aggregated features: rolling windows (7-day order count, 30-day driver rating, etc.)
- Write to Offline Store (Hive partitioned by entity + date) for training
- Dual-write to Online Store (Redis) for serving — materialize latest feature values

**Partition strategy:**
- Offline store partitioned by `(entity_type, entity_id, date)` for efficient PIT lookups
- Example: `user/2024-01-15/user_id=123 → { trip_count_7d: 12, avg_rating: 4.7 }`

### Streaming Pipeline (Flink/Kafka)

**Purpose:** Compute features that need sub-hourly freshness (e.g., driver acceptance rate last 1 hour, user search patterns in current session).

**What it does:**
- Consume event stream from Kafka
- Compute sliding window aggregations (count, sum, avg over last 5/15/60 minutes)
- Write directly to Online Store (Redis) with TTL
- Write to Offline Store at reduced frequency (hourly snapshots) for backfill-consistency

**Stream-batch lambda architecture → or Kappa:**
- Uber likely uses a **Kappa architecture** (streaming-only, no separate batch layer for feature computation where possible)
- Batch pipeline handles historical features and large-window aggregations
- Streaming handles real-time and near-real-time updates

### Storage Systems

| Store | Technology | Use Case | Characteristics |
|-------|-----------|----------|-----------------|
| Offline Store | Hive + S3/HDFS | Training data generation | Petabyte-scale, cheap, columnar (Parquet), supports time-travel partitioning |
| Online Store | Redis Cluster | Real-time inference | Sub-millisecond reads, in-memory, TTL support, key-value |
| Cold Online Store | DynamoDB/Cassandra | High-cardinality entities | Cheaper than Redis for less-frequently accessed features |
| Feature Registry | MySQL + Elasticsearch | Metadata and discovery | ACID for metadata, full-text search for discovery |

**TTL (Time-to-Live) management:**
- Each feature has a defined TTL in the online store
- Example: `driver_acceptance_rate_1h` has TTL = 1 hour
- Expired features → staleness alert → fallback to last known value or default
- Critical: models must handle missing/stale features gracefully (null handling strategy defined in feature spec)

### Data Quality Validation
- Schema validation on all incoming data (Great Expectations / TFX Data Validation)
- Completeness checks: alert if feature coverage drops below 95% of entities
- Range checks: flag anomalous feature values (acceptance rate > 1.0 is invalid)
- Freshness checks: verify features are updated within their declared SLA

---

## Step 5: Feature Engineering

### Feature Types and Computation Patterns

**Type 1: Batch Features (updated daily/hourly)**

| Feature | Entity | Computation | Window |
|---------|--------|-------------|--------|
| `user_trip_count_30d` | User | COUNT(trips) | Rolling 30 days |
| `driver_avg_rating_90d` | Driver | AVG(rating) | Rolling 90 days |
| `restaurant_order_count_7d` | Restaurant | COUNT(orders) | Rolling 7 days |
| `user_lifetime_trips` | User | COUNT(all trips) | All-time |
| `driver_acceptance_rate_30d` | Driver | accepted/offered | Rolling 30 days |

**Type 2: Near-Real-Time Features (updated every 5–60 minutes via streaming)**

| Feature | Entity | Computation | Window |
|---------|--------|-------------|--------|
| `driver_acceptance_rate_1h` | Driver | accepted/offered | Last 1 hour |
| `zone_demand_count_15m` | H3 Hex | COUNT(requests) | Last 15 minutes |
| `driver_trips_completed_today` | Driver | COUNT(completed trips) | Since midnight |
| `user_searches_last_30m` | User | COUNT(searches) | Last 30 minutes |

**Type 3: On-Demand / Request-Time Features (computed per request)**

| Feature | Source | Computation |
|---------|--------|-------------|
| `driver_distance_to_pickup` | Routing API | Real-time distance calculation |
| `current_surge_multiplier` | Surge model output | Live model output |
| `eta_to_pickup` | ETA model | Real-time inference |
| `weather_at_location` | Weather API | External API call |

On-demand features are NOT stored in the feature store — they are computed at serving time by the model serving layer and optionally logged for training.

### Feature Definition Standard

Each feature in the Feature Registry must specify:
```yaml
feature:
  name: driver_acceptance_rate_1h
  entity: driver
  type: float
  freshness_sla: 5_minutes
  ttl: 90_minutes
  null_handling: use_default(0.8)
  data_source: trip_events_kafka
  computation:
    type: streaming
    window: 1h
    logic: "COUNT(accepted) / COUNT(offered) WHERE driver_id = {id}"
  owner: marketplace_ml_team
  tags: [driver, supply, real_time]
  description: "Driver's ratio of accepted to offered trips in the last 1 hour"
```

### Feature Reuse
- Before computing a new feature, engineers search the Registry
- Reuse reduces compute cost, ensures consistency, and prevents drift
- Target: > 60% of features used in new models should be reused from existing catalog

### Point-in-Time Correct (PIT) Feature Joins (CRITICAL)

For training data generation:
```
Training row: (trip_id=T1, label=1, event_timestamp=2024-01-15 14:00:00)
Feature join: driver_acceptance_rate_1h AS OF 2024-01-15 14:00:00
              ↓
Correct value = value computed from events before 14:00:00
NOT the value computed today (which would be data leakage)
```
- Offline store stores feature values with timestamps
- PIT join scans back in time to find the most recent feature value before the label timestamp
- This is one of the hardest infrastructure challenges in Feature Store design

---

## Step 6: Model Selection

*This question is about infrastructure, not model selection per se. However, the Feature Store must support the full spectrum of models at Uber:*

**Models that consume the Feature Store:**

| Model | Feature Types Used | Freshness Required |
|-------|-------------------|-------------------|
| ETA prediction | Trip, route, driver features | Near-real-time (< 5 min) |
| Surge pricing | Zone demand/supply features | Near-real-time (< 5 min) |
| Fraud detection | User, payment, velocity features | Real-time (< 1 min) |
| Dispatch matching | Driver, rider, ETA features | Real-time (< 30 sec) |
| Dish recommendation | User, dish, context features | Daily batch |
| Driver repositioning | Zone, driver, demand features | Near-real-time |

**Feature Store design must accommodate all these needs simultaneously** — this is the core infrastructure challenge.

**Key design decision: One Feature Store vs. Multiple Specialized Stores**
- One centralized store → consistency, discoverability, reuse, but complex governance
- Multiple specialized stores → simpler per-team, but silos, duplication, skew
- **Recommendation:** Central Feature Store with tiered storage (Redis for hot features, DynamoDB for warm, Hive for cold/training), unified API

---

## Step 7: Training Pipeline (Feature Store's Role)

**How training pipelines use the Feature Store:**

```
1. Data Scientist defines training job:
   - Entities: all trips from last 6 months
   - Label: trip rating < 3 (negative experience)
   - Features: [user_trip_count_30d, driver_avg_rating_90d, eta_accuracy, surge_multiplier]
   - Timestamp: trip_start_time

2. Feature Store SDK:
   - Looks up feature definitions in Registry
   - Executes PIT joins on Offline Store (Hive)
   - Returns training DataFrame with correct historical feature values

3. Training job runs on result DataFrame
```

**PIT join implementation:**
- Offline store has `(entity_id, feature_name, value, effective_timestamp, expiry_timestamp)`
- For each (entity, label_timestamp), find `MAX(effective_timestamp) WHERE effective_timestamp <= label_timestamp`
- Implemented as an efficient Hive/Spark SQL query with range partitioning

**Training data versioning:**
- Training datasets are versioned with: feature schema version + data snapshot date
- Allows reproducibility: same dataset can regenerate the same model
- Stored as Parquet snapshots in S3 with metadata in Registry

**Backfills (critical feature):**
- When a new feature is defined, historical values must be computed ("backfilled") to enable training on past data
- Backfill uses the same transformation logic as the streaming pipeline but run on historical batch data
- Backfill must be idempotent and resumable (large historical datasets)
- Example: adding `driver_acceptance_rate_1h` as a new feature requires backfilling 12 months of history before it can be used in training

---

## Step 8: Evaluation Metrics

### Feature Store Platform Metrics

| Metric | Target | Description |
|--------|--------|-------------|
| **Online read latency** | p50 < 2ms, p99 < 10ms | Feature retrieval time for inference |
| **Feature freshness SLA adherence** | > 99.5% | % of features meeting declared freshness SLA |
| **Feature coverage** | > 99% | % of requested entities with non-null feature values |
| **Train-serve skew rate** | < 0.1% | % of features where training value distribution significantly differs from serving distribution |
| **Pipeline reliability** | 99.9% uptime | Feature computation pipelines completing successfully |
| **Feature reuse rate** | > 60% | % of features in new models pulled from existing catalog |
| **Time-to-feature** | < 1 week | Time to add a new feature end-to-end |
| **Backfill completion time** | < 24 hours for 1 year | Time to backfill a new feature |

### ML Impact Metrics (downstream)
- Reduction in model incidents caused by train-serve skew
- Improvement in model AUC after migrating to Feature Store (consistent features)
- Reduction in ML engineer time spent on feature engineering (hours/week)

---

## Step 9: Model Serving (CRITICAL — Feature Store's Online Layer)

### Online Feature Serving Architecture

**Request flow during model inference:**

```
Inference Service receives request (user_id=123, driver_id=456, location=...)
         │
         ▼
Feature Store SDK (batch multi-get call)
         │
         ├──▶ Redis Cluster: GET user:123:{feature_list}  (~1ms)
         ├──▶ Redis Cluster: GET driver:456:{feature_list} (~1ms)
         └──▶ (Optional) On-demand computation for request-time features
         │
         ▼
Feature vector assembled
         │
         ▼
Model inference (~5–50ms)
         │
         ▼
Response returned
```

**Batch multi-get optimization:**
- Instead of N individual Redis reads (one per feature), issue a single pipelined MGET command
- Reduces round-trip latency from N × 1ms to ~1–2ms total for all features
- Critical for models with 100+ features

**Feature vector schema validation:**
- At serving time, validate that retrieved features match the schema expected by the model
- Alert on type mismatches, null rates above threshold
- Use feature schema version tied to model version to detect drift

### Handling Missing / Stale Features

**Missing feature strategies (defined per feature in Registry):**
- `use_default(value)`: Return a pre-defined default (e.g., median acceptance rate = 0.8)
- `use_global_aggregate`: Return the global average for the entity type
- `fail_request`: Block the inference (only for mission-critical features)
- `degrade_gracefully`: Use a simpler fallback model that doesn't need this feature

**Staleness detection:**
- Each Redis entry has a TTL + a `last_updated` timestamp
- At read time, check if `now - last_updated > staleness_threshold`
- If stale → use default value + emit staleness metric + alert

### Caching Strategy

**Two-level caching:**
1. **L1 — In-process cache:** The inference service caches frequently accessed features in memory (LRU cache, 1–5 minute TTL). Eliminates Redis round-trip for hot entities.
2. **L2 — Redis cluster:** Primary online store. Handles the majority of requests.

**Cache invalidation:**
- TTL-based expiry (set per feature based on freshness SLA)
- On update: write-through — streaming pipeline writes new value + updates TTL

---

## Step 10: Scaling the System

**Online store (Redis) scaling:**
- Cluster mode with consistent hashing (shard by entity_id)
- Read replicas for read-heavy workloads (inference is 10:1 reads vs writes)
- ~50K–100K QPS for online reads → Redis cluster easily handles with horizontal scaling
- Memory: estimate ~1 KB per entity per feature × 50M entities × 500 features ÷ average hot set → ~10–50 GB hot data in Redis (cold data in DynamoDB)

**Offline store (Hive/S3) scaling:**
- Petabyte-scale handled by distributed Spark/Hive on HDFS/S3
- Partition pruning: always query by (entity_type, date_range) to minimize data scan
- Columnar storage (Parquet/ORC) for efficient column-subset reads in training

**Streaming pipeline (Flink) scaling:**
- Scale Flink task managers horizontally based on event throughput
- Partition by entity_id for parallel processing without cross-partition coordination
- Backpressure handling: if downstream Redis write is slow, buffer in Kafka

**Feature Registry scaling:**
- Metadata store (MySQL) handles thousands of features — not a scaling bottleneck
- Elasticsearch for full-text feature search — scales to millions of documents if needed

**Multi-region deployment:**
- Feature Store deployed in each region (US, EU, APAC) independently
- Online store is region-local (low latency for inference)
- Global Registry for discovery, but each region has its own compute and storage
- Cross-region replication for disaster recovery (async replication for offline store)

---

## Step 11: Monitoring & Observability

### Feature Health Dashboard

**Per-feature metrics tracked:**
- **Freshness:** Time since last successful update. Alert if > 2× declared SLA.
- **Coverage:** % of entity reads that return non-null values. Alert if < 95%.
- **Value distribution:** Mean, std, p5/p50/p95 of feature values over time. Alert on sudden distribution shifts (data drift).
- **Null rate trend:** Gradual increase in nulls → upstream data issue.
- **Update frequency:** Actual update rate vs expected rate.

### Train-Serve Skew Detection (CRITICAL)

Train-serve skew is the silent killer of ML models. Monitoring it is a top priority.

**Method:**
1. Log all feature values served at inference time (with model ID + entity + timestamp)
2. At training time, log features used in training dataset
3. Periodically compare distributions: KL divergence, PSI (Population Stability Index)
4. Alert if PSI > 0.2 for any critical feature (indicates significant distribution shift)

**Common causes of skew:**
- Different code paths for batch vs streaming computation
- Different null handling logic in training vs serving
- Feature backfill bug (historical recomputation using wrong logic)
- Timezone handling inconsistency

### System Monitoring
- Redis: memory utilization, hit rate, eviction rate, latency p50/p99
- Flink: job lag (how far behind real-time), checkpoint success rate, throughput
- Spark: job success rate, duration trend
- Pipeline SLA: alert on-call if feature update is > 15 minutes late

### Lineage Tracking
- Track which models use which features
- Impact analysis: "If feature X breaks, which models are affected?"
- This is critical for incident response and safe deprecation of features

---

## Step 12: Feedback Loop

**Feature Store's feedback loop is about continuous improvement of features themselves:**

**Signal 1: Model performance monitoring**
- If a model's AUC drops in production, investigate: are the feature distributions drifting?
- Feature drift report automatically generated on model degradation alert

**Signal 2: Feature importance tracking**
- Periodically recompute SHAP values on production data
- If a feature's importance drops to near-zero → candidate for deprecation
- If a new raw signal correlates with labels → candidate for a new feature

**Signal 3: Usage analytics**
- Track which features are read most (hot features → cache more aggressively)
- Track which features are never used (stale features → deprecate to save cost)

**Feature lifecycle management:**
- `proposed` → `experimental` → `production` → `deprecated`
- Deprecated features: serve for 90-day sunset period (give dependent models time to migrate), then remove

**Backfill-triggered improvements:**
- When a new streaming feature is added, automatically trigger backfill job
- After backfill completes, ML teams are notified via Registry that the feature is ready for training use

---

## Step 13: Experimentation (A/B Testing)

**How the Feature Store supports experimentation:**

**Feature versioning for experiments:**
- An A/B test may test "feature V1 vs feature V2" (e.g., different window sizes for acceptance rate)
- Feature Store supports feature versioning: `driver_acceptance_rate_1h_v1` vs `_v2`
- Both versions served simultaneously during experiment
- After experiment concludes, winning version promoted, losing version deprecated

**Experiment isolation:**
- Ensure experiment groups receive the same feature values consistently (no cross-contamination)
- Feature values are deterministic given entity + timestamp — no randomness in feature computation
- Experiment assignment is a separate system (not the Feature Store's responsibility)

**Counterfactual logging:**
- For causal inference experiments, log not just the feature served but also the "what would have been served" under control/treatment
- Enables post-hoc causal analysis

**Shadow features in experiments:**
- New features can be computed and logged in shadow mode (not used in model) for validation
- Validate distribution, coverage, freshness before promoting to production
- Compare shadow feature values against ground truth to verify correctness before live use

---

## Step 14: Failure Modes & Edge Cases

| Failure Mode | Impact | Mitigation |
|-------------|--------|------------|
| **Redis cluster goes down** | All real-time inference loses features | Circuit breaker → fall back to DynamoDB cold store; or use in-process L1 cache with extended TTL. Alert immediately. |
| **Streaming pipeline lag** | Features become stale | Monitor Flink job lag. Alert at 5-minute lag. Auto-scale Flink workers. Staleness threshold in serving layer returns default. |
| **Train-serve skew** | Silent model degradation | PSI monitoring on all features. Automatic alert. On-call investigation. Feature pipeline review. |
| **Backfill failure mid-run** | Incomplete historical features | Make backfill idempotent and checkpointed. Resume from last checkpoint. Validate coverage before marking backfill complete. |
| **PIT join returning wrong values** | Data leakage into training | Automated PIT join validation: sample 1% of joins and verify values against raw event logs. |
| **Feature schema change (breaking)** | Models fail at inference | Semantic versioning for feature schemas. Breaking changes require new feature name. Registry enforces backward compatibility. Models declare feature schema version they depend on. |
| **Entity ID collision** | Wrong features served | Use namespaced entity keys: `user:{id}`, `driver:{id}`, not just `id`. Validate entity types at write and read. |
| **Clock skew between systems** | PIT join errors | Use UTC everywhere, NTP synchronization, and use event timestamps (not processing timestamps) for all feature computations. |
| **Feature deletion while models depend on it** | Model failures | Registry tracks all model → feature dependencies. Block deletion if any production model depends on the feature. |
| **Cold start: new entity** | No features available | Define coverage targets and default values per feature. New user/driver gets global defaults until enough events accumulate. |

---

## Step 15: Trade-offs Discussion

| Trade-off | Analysis |
|-----------|----------|
| **Freshness vs Cost** | Real-time streaming features (Flink) cost 5–10× more to compute than daily batch features. Only invest in streaming freshness if the model actually needs it. Audit: does ETA model meaningfully improve with 1-minute vs 1-hour acceptance rate? If not, use batch. |
| **Centralized vs Decentralized** | Central Feature Store → consistency, reuse, governance, but organizational overhead and bottleneck. Decentralized → each team owns features, faster iteration, but duplication and skew. Hybrid: central platform + team ownership of feature definitions. |
| **Online store: Redis vs DynamoDB** | Redis: < 1ms reads, higher cost, memory-limited. DynamoDB: ~5ms reads, cheaper, virtually unlimited storage. Tier: hot/frequently-accessed features in Redis, warm features in DynamoDB. |
| **Lambda vs Kappa architecture** | Lambda (batch + streaming separately): more complex, but batch pipeline easier to reason about for large windows. Kappa (streaming only): simpler codebase, but large-window aggregations (30-day counts) in streaming are memory-intensive. Uber likely uses Lambda for large-window batch features and Kappa for short-window streaming features. |
| **Pre-computed vs On-demand features** | Pre-computed: always available, low serving latency, but storage cost and potential staleness. On-demand: always fresh, no storage needed, but compute cost at serving time and latency. Use pre-computed for most features; on-demand only for inherently real-time signals (current location, live routing distance). |
| **Feature granularity** | Fine-grained features (1-minute window) → more information, more storage, more compute. Coarse-grained (1-day window) → cheaper, potentially less predictive. Compute multiple granularities and let model selection determine importance. |
| **Strict consistency vs Availability** | Between CP (consistent but potentially unavailable) and AP (available but possibly stale). For feature store online serving: prefer **availability** (AP) — serving a slightly stale feature value is far better than timing out a ride request. Redis is AP by default. |

---

## Step 16: Iterative Improvements

**Phase 1 (MVP Feature Store):**
- Batch feature computation (daily Spark jobs)
- Offline store (Hive/S3) with basic PIT join support
- Online store (Redis) with manual write pipeline
- Basic Feature Registry (spreadsheet or lightweight DB)
- Serve features to 2–3 pilot models

**Phase 2 (Streaming + Registry):**
- Flink-based streaming pipeline for near-real-time features
- Proper Feature Registry with search, lineage, ownership
- Unified SDK for training and serving
- Train-serve skew monitoring dashboard
- TTL management and staleness alerting
- Feature reuse rate tracking

**Phase 3 (Production-Grade):**
- PIT-correct joins automated via SDK (no manual SQL)
- Automated backfill pipeline triggered on new feature creation
- Multi-level caching (L1 in-process + L2 Redis)
- Impact analysis ("which models break if feature X fails?")
- Feature deprecation workflow
- Multi-region support

**Phase 4 (Advanced):**
- **On-demand feature computation:** ML engineers declare transformation logic; feature store computes it at request time for features that can't be pre-materialized
- **Feature sharing across products:** Share features across Rides, Eats, Freight, and Delivery within privacy constraints
- **Automated feature discovery:** ML system recommends existing features that correlate with a new model's label (feature suggestion engine)
- **Embeddings as features:** Store and serve high-dimensional user/item embeddings as first-class feature types (with ANN lookup support)
- **Feature importance feedback:** Automatically deprecate features with persistently low SHAP importance across all consuming models
- **Privacy-preserving features:** Differential privacy for features derived from sensitive user data; federated computation for cross-company features
- **Self-serve feature creation UI:** Non-engineers can define simple aggregation features via GUI without writing Spark/Flink code

---

## Summary Table

| Aspect | Details |
|--------|---------|
| **Problem Type** | ML Infrastructure — data systems design for feature computation, storage, and serving |
| **Input / Output** | Input: raw event streams, batch data, entity IDs → Output: consistent, fresh, versioned feature values for both training and online inference |
| **Key Features** | Batch features (daily Spark), streaming features (Flink, sub-hourly), on-demand request-time features; all defined in Feature Registry with freshness SLAs and null-handling policies |
| **Model Choice** | N/A (infrastructure) — Feature Store serves all Uber ML models: ETA, fraud, surge, dispatch, recommendations |
| **Serving Mode** | Online: Redis key-value store with batch multi-get (< 10ms p99). Offline: Hive/S3 with point-in-time correct joins for training. Streaming: Flink dual-writes to both stores. |
| **Key Metrics (Offline)** | PIT join correctness, backfill completion time, feature coverage, train-serve skew (PSI) |
| **Key Metrics (Online)** | Read latency (p99 < 10ms), freshness SLA adherence (> 99.5%), feature coverage (> 99%), pipeline reliability (99.9% uptime) |
| **Latency Requirement** | Online feature read: p99 < 10ms (Redis). Feature update lag: per-feature SLA (5 min for streaming, 1 hour for batch). |
