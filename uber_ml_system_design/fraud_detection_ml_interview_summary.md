# Mock ML System Design Interview Summary
## Topic: Fraud Transaction Detection System
### Role: ML Engineer (Payment / Banking Domain)

---

## Interview Overview

| Attribute | Detail |
|---|---|
| **Topic** | Fraud Transaction Detection ML System |
| **Domain** | Large Payment Processing Company (e.g. Stripe, PayPal, Bank) |
| **Duration** | ~45 minutes |
| **Focus Areas** | Problem Scoping, Feature Engineering, Modeling, Monitoring, Production Risks |

---

## 1. Problem Framing & Scoping

### What Was Asked
Define the ML problem — what are we predicting, who are the stakeholders, and what does success look like?

### Candidate's Answer
- Predict probability of a transaction being fraudulent or legitimate
- Output: probability score → decision (approve / reject / need_review)
- Framed as a real-time ML problem
- Assumed labeled historical data exists

### Clarifications Asked (Good Practice)
- Daily transaction throughput → **~10 million/day (~115 TPS, peaks 3-5x)**
- Latency requirement → **Under 300ms**

### Interviewer Notes
- Good instinct to ask clarifying questions before jumping to solution
- Jumped to imbalance handling before finishing architecture — **pacing issue**
- Should have also asked about: regulatory constraints, supported fraud types, chargeback SLAs

---

## 2. High Level Architecture

### Candidate's Design

```
Transaction → Kafka Topic → Worker
                               ↓
                    Real-time Feature Computation
                               ↓
                         Feature Store
                    (online + offline features)
                               ↓
                         Fraud Model
                               ↓
                      Decision Service
                   (approve / reject / review)
                               ↓
              Fraud Categorization Model (batch, async)
```

### Strengths
- Kafka for ingestion — correct and scalable
- Feature store separating online vs offline features — production-grade thinking
- Three-bucket decision (approve / reject / review) — practical and mature
- Async batch model for fraud categorization — good decoupling of latency-sensitive components

### Gaps
- Did not mention fallback strategy if model times out
- Did not mention how the decision is returned to the payment authorization flow
- Circuit breaker / graceful degradation not mentioned initially

---

## 3. Feature Engineering

### Offline (Precomputed) Features

| Feature | Why Useful |
|---|---|
| Avg daily transaction count (30d, 365d) — user | Baseline behavior |
| Avg daily transaction amount (30d, 365d) — user | Spending baseline |
| Receiver transaction count & amount (30d, 365d) | Receiver risk profile |
| Fraud rate for receiver | Direct fraud signal |
| Account age on platform (user & receiver) | New accounts = higher risk |

### Online (Real-time) Features

| Feature | Why Useful |
|---|---|
| Transaction amount | Direct signal |
| Transaction count in last 5m, 30m, 1h (user & receiver) | Velocity — card testing detection |
| Avg transaction amount in last 5m, 30m, 1h | Velocity amount pattern |
| is_trusted_device | Device fingerprint signal |
| is_trusted_location | Geo anomaly signal |
| is_new_account (user & receiver) | New account risk |
| Balance (user & receiver) | Account state |
| Day of week, hour of day | Temporal patterns |

### Interviewer Feedback
**Strengths:** Multi-window velocity features, fraud_rate for receiver, trusted device/location signals

**Gaps Identified:**
- Missing transaction-level context: transaction type, merchant category code (MCC), currency, cross-border flag
- `balance_amount` for receiver — potential **training-serving skew** risk (may not be available at inference time)
- Missing **behavioral deviation features** — e.g. deviation from user's normal transaction time, location, or amount patterns. A 3am transaction in a foreign country by a user who always transacts at 10am in Mumbai is a strong signal even if it's not fraud in isolation

---

## 4. Handling Class Imbalance

### Candidate's Techniques
- Synthetic data generation for fraud class (SMOTE-like)
- Undersampling legitimate transactions
- Oversampling fraud transactions
- Weighted cost function with higher penalty for missed fraud (false negatives)

### Interviewer Notes
- Correct techniques mentioned
- XGBoost's `scale_pos_weight` parameter directly handles imbalance — worth mentioning
- Should have been discussed in modeling section, not architecture section (pacing)

---

## 5. Model Selection

### Primary Model: XGBoost

**Reasons Given:**
- High interpretability (feature importance)
- Fast inference — fits 300ms constraint
- Handles imbalanced data well
- Handles mixed numerical and categorical features
- Handles missing values natively
- Fast retraining

**Interviewer Pushback:**
- Feature importance = **global interpretability** only
- For fraud disputes, need **local interpretability** (why was this specific transaction flagged?)
- Recommended approach: **SHAP values** for per-prediction explanations

### Complementary Model 1: Isolation Forest (Anomaly Detection)

**Reasons Given:**
- No labeled data required — unsupervised
- Scales well to high dimensional data
- Fast inference
- Catches **zero-day / unknown fraud patterns** that supervised models miss

**Interviewer Notes:**
- Correct choice
- Key consideration: Isolation Forest outputs an **anomaly score**, not a probability — needs normalization before combining with XGBoost output

### Complementary Model 2: RNN / LSTM (Sequence Model)

**Reasons Given:**
- Captures temporal patterns in transaction sequences
- Models user behavior over time — XGBoost misses sequential dependencies

**Interviewer Notes:**
- Sophisticated addition — strong signal
- Variable length history: candidate suggested **padding to fixed window (e.g. last 5 transactions)**
- Alternative approaches worth knowing: masking, mean pooling, or Transformer with positional encoding

### Ensemble / Combination Strategy

**Candidate's Approach:**
- Start with **rule-based combination** (simpler, faster to deploy)
- Graduate to a **meta-model** (stacking) after validating with A/B testing
- Conservative fallback: if any model gives high fraud signal → route to review

**Latency Consideration:**
- All three models run **in parallel** — end-to-end latency = max of individual latencies
- Meta-model adds minimal overhead on top

**Key Challenge — Score Normalization:**
- XGBoost outputs probability (0-1)
- Isolation Forest outputs anomaly score (different scale)
- Must **normalize/calibrate** scores before combining

---

## 6. Evaluation Metrics

### Offline Metric: PR-AUC over ROC-AUC

**Candidate's Reasoning:**
- Dataset is heavily imbalanced (0.1% fraud)
- ROC-AUC is misleading for imbalanced datasets — a dumb model that predicts all transactions as legitimate gets high TN rate for free, inflating ROC score
- PR-AUC focuses only on the minority class (fraud) — ignores true negatives entirely
- More sensitive and informative for fraud detection

**Interviewer Verdict:** Correct reasoning, well explained.

### Threshold Selection

**Candidate's Approach:**
- Dynamic thresholds based on **transaction amount** — higher amount → stricter threshold
- New vs established receiver as a threshold modifier
- Two thresholds for three buckets: below T1 = approve, above T2 = reject, between = review

**Interviewer Notes — Cost Function Framework (for future prep):**

```
Expected Cost = P(fraud) × cost_FN + P(legit) × cost_FP

Where:
  cost_FN = financial loss from missed fraud (e.g. full transaction amount)
  cost_FP = customer frustration, churn, support cost (typically lower)

Optimal threshold = point where expected cost of approving = expected cost of rejecting
                  = cost_FP / (cost_FP + cost_FN)
```

---

## 7. Model Monitoring & Drift Detection

### Candidate's Monitoring Metrics

| Metric | Purpose |
|---|---|
| % fraudulent transactions (multiple time windows) | Outcome monitoring |
| No. of transactions marked for review | Queue health |
| No. of review-marked transactions later found legitimate | False positive rate proxy |
| Total transaction volume (multiple windows) | Traffic health |
| Fraud rate by user segment / geography | **Fairness monitoring** |

### Interviewer Feedback
**Strength:** Fairness monitoring unprompted — impressive, shows maturity

**Gaps:**
- Daily retraining may not be frequent enough for fast-moving attack patterns
- Need **safe deployment pipeline** for retrained models (canary, shadow mode, rollback)
- User complaints = delayed, incomplete feedback signal. Additional signals: chargebacks, bank disputes, internal analyst labels, rule-based catches
- Missing **input drift monitoring** — detecting feature distribution shifts *before* label degradation appears (e.g. using PSI — Population Stability Index, or KL divergence on feature distributions)

---

## 8. Feedback Loop Design

### Candidate's Design
- User complaints → labeled fraud data → daily retraining
- Reviewer decisions → Kafka topic → real-time feature store update
- Receiver flagged as fraud in real time → protects other users immediately
- Per-user risk settings updated (e.g. "always review" flag)

### Interviewer Notes
- Real-time feature store update on confirmed fraud is excellent — fast propagation
- Per-user risk escalation is a production-grade feature
- Should supplement user complaints with: chargeback signals, internal analyst decisions, rule engine catches

---

## 9. Human Review Pipeline

### Candidate's Design

**Step-up Authentication (OTP):**
- For borderline transactions, send OTP to registered mobile to verify user identity
- Correct mechanism but this is **user self-verification**, not human analyst review

**Review Queue Prioritization:**
- High amount transactions get higher priority
- Small amount transactions not completely neglected
- Reviewer decisions fed back into system via Kafka

**Interviewer Clarification:**
- OTP = step-up auth (ask the user to verify)
- Human review = internal fraud analyst reviews the transaction
- These are **two different tools** for different scenarios:
  - OTP: user is reachable, transaction is borderline, low analyst cost
  - Human review: high value transaction, user unreachable, complex pattern requiring judgment

**Suggested SLA Framework:**
- Transactions above threshold (e.g. $10,000) → reviewed within 1 hour
- All other review-flagged transactions → reviewed within 24 hours

---

## 10. Production Risks & Failure Modes

### Risks Identified by Candidate

| Risk | Mitigation |
|---|---|
| New/unknown fraud pattern | Rule engine for fast response while model retrains |
| Model inference delay | Track avg latency; fallback to review if >300ms |
| Compute failure | Auto-scaling load balancer, health checks, new pod creation |
| Feature store staleness | Fallback to review on stale/missing features |

### Additional Risks Raised by Interviewer

| Risk | Description | Mitigation |
|---|---|---|
| **Training data poisoning** | Fraudsters make legitimate transactions look fraudulent to manipulate model over time | Anomaly detection on training data before retraining; monitor label quality |
| **Feature store staleness** | Real-time features (velocity counts) become stale/incorrect during outage; model makes silent bad decisions | Feature freshness checks; flag stale features; fallback to review |

### Candidate's Gap
- Training data poisoning not addressed
- Compute failure mitigation was generic — for production: **multi-region deployment + circuit breakers**

---

## Overall Interview Assessment

### Strengths
- Strong system design instincts (Kafka, feature store, parallel model serving)
- Practical production thinking (fallback to review, rule engine, A/B testing)
- Fairness monitoring raised unprompted — shows maturity
- Progressive improvement when challenged
- Good clarifying questions on throughput and latency

### Areas to Improve

| Area | Gap | What to Practice |
|---|---|---|
| **Problem scoping** | Jumped to solutions before finishing architecture | Always fully scope → architecture → features → modeling |
| **ML precision** | PR-AUC reasoning correct but needed prompting | Practice explaining evaluation metrics unprompted |
| **Quantitative answers** | Thresholds and SLAs stated qualitatively | Practice putting numbers: "$10k transactions reviewed in 1hr" |
| **Cost function** | Understood intuition but couldn't formalize | Memorize: `E[Cost] = P(fraud)×cost_FN + P(legit)×cost_FP` |
| **Local interpretability** | Not mentioned | Study SHAP values for per-prediction explanations |
| **Data drift** | Outcome monitoring only | Add: PSI, KL divergence on feature distributions |

### Verdict
> Likely to **pass a mid-level screen**. For a **senior ML engineer role** at Uber or equivalent, needs sharper precision on ML fundamentals and more confident end-to-end structure without needing prompting from the interviewer.

---

## Key Concepts to Study Before Next Interview

1. **PR-AUC vs ROC-AUC** — when and why to use each
2. **SHAP values** — local vs global interpretability
3. **Cost-sensitive threshold derivation** — mathematical formulation
4. **Population Stability Index (PSI)** — input drift detection
5. **Isolation Forest** — anomaly score normalization and calibration
6. **Shadow mode / canary deployments** — safe model rollout
7. **Training data poisoning** — detection and mitigation strategies
8. **Feature store architecture** — online vs offline, staleness handling
9. **Step-up authentication vs human review** — when to use each
10. **Sequence models for fraud** — LSTM, Transformer, variable-length handling

---

*Interview conducted: April 2026 | Preparation target: Uber ML Engineer*
