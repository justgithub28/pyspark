# Solution: Abusive/Threatening Language Detection in Rider-Driver In-App Chat

## Step 0: Problem Clarification

**What are we building?** A system that monitors in-app chat messages exchanged between riders and drivers in real time, detects abusive or threatening language, and triggers appropriate interventions (warnings, message blocking, escalation to safety team).

**Key clarifying questions & answers:**

- **What are we predicting?** Given a chat message (plus conversation context), classify whether it contains abusive, threatening, or harassing content — and its severity level.
- **Problem type:** Multi-label, multi-class **text classification** with a safety-critical twist.
- **Categories of abuse:**
  - **Harassment / Insults:** Slurs, personal attacks, demeaning language.
  - **Threats:** Physical violence, intimidation ("I know where you live").
  - **Sexual harassment:** Unwanted sexual comments, solicitation.
  - **Discrimination:** Racist, sexist, homophobic language.
  - **Non-abusive but concerning:** Passive aggression, complaints (should NOT trigger intervention).
- **Business goal:** Protect rider and driver safety, reduce harmful interactions, comply with platform safety regulations, minimize false positives (don't punish legitimate messages).
- **Users:** Both riders and drivers sending messages through in-app chat.
- **Scale:** Hundreds of millions of trips/month, ~10–30% involve in-app chat. Millions of messages per day.
- **Latency constraint:** < 200ms per message (must detect and intervene before the recipient reads the message, or immediately after).
- **Input:** Chat message text, conversation history, user metadata, trip context.
- **Output:** Abuse classification (abusive/not), abuse category, severity score (low/medium/high/critical).
- **Intervention actions:** Warning to sender, message redaction/blocking, notification to safety team, account review, trip cancellation for critical threats.

**Success Metrics:**
- **Business:** Reduction in safety incidents reported via support, repeat offender reduction, user retention (especially for victims of abuse), platform trust score.
- **ML:** Precision (minimize false positives — don't censor legitimate messages), Recall (catch real abuse — especially threats), AUC, F1 per abuse category.

---

## Step 1: Problem Formulation

This is a **multi-label text classification** problem with **severity regression**.

- **Supervised learning** trained on labeled chat messages (human-annotated abuse labels).
- **Multi-label:** A single message can be both threatening AND discriminatory.
- **Multi-class severity:** Each abuse type has a severity level (low / medium / high / critical).
- **Online inference:** Every message must be classified in real time before or as it is delivered.
- **Asymmetric cost:**
  - **False negative on a threat** = safety risk → very high cost.
  - **False positive on benign message** = user frustration, censorship concern → moderate cost.
  - We need **high recall for threats** (critical safety) and **high precision overall** (avoid over-censorship).
- **Hierarchical decision:** First classify abusive vs not-abusive, then categorize the abuse type and severity.

---

## Step 2: System Overview (High-Level Architecture)

```
Chat Message Sent
       │
       ▼
┌──────────────────┐
│  Message Gateway  │  ← intercepts every outbound message
└──────┬───────────┘
       ▼
┌──────────────────┐     ┌──────────────────────┐
│  Pre-Filter       │────▶│  Keyword/Regex        │
│  (Rule-Based L0)  │     │  Blocklist            │
└──────┬───────────┘     └──────────────────────┘
       │  passes filter or flagged
       ▼
┌──────────────────┐     ┌──────────────────────┐
│  ML Classifier    │────▶│  Feature Store         │
│  (L1 Model)       │     │  (User history, trip)  │
└──────┬───────────┘     └──────────────────────┘
       │
       ▼
┌──────────────────┐
│  Decision Engine  │  ← maps (category, severity) → intervention action
└──────┬───────────┘
       │
       ├──▶ Allow (deliver message normally)
       ├──▶ Warn (deliver + show warning to sender)
       ├──▶ Block (redact message, notify sender)
       └──▶ Escalate (alert safety team, possible trip cancellation)
```

**Components:**
- **Message Gateway:** Intercepts all chat messages synchronously.
- **Pre-Filter (L0):** Fast keyword/regex check for known slurs, threat phrases → instant block for obvious violations.
- **ML Classifier (L1):** Contextual NLP model for nuanced detection (sarcasm, coded language, context-dependent abuse).
- **Decision Engine:** Maps model output to actions based on severity thresholds and business rules.
- **Feedback Loop:** Human review of escalated and appealed cases → labels for retraining.
- **Monitoring:** Track detection rates, false positive rates, appeal rates.

---

## Step 3: Data Collection

**Data Sources:**

| Source | Examples |
|--------|----------|
| **Chat messages** | Raw text of rider-driver messages (anonymized for training) |
| **Conversation context** | Previous messages in the same chat thread (last 5–10 messages) |
| **User metadata** | Account age, trip count, prior abuse reports, prior warnings issued |
| **Trip context** | Trip status (en route, waiting, completed), trip duration, cancellation history |
| **Safety reports** | User-reported incidents referencing chat abuse |
| **Human annotations** | Expert-labeled messages with abuse category + severity |
| **Support tickets** | Complaints mentioning in-app chat harassment |

**Label Definition:**
- **Primary labels:** Annotated by trained safety specialists (not crowdsourced — abuse annotation requires cultural sensitivity training).
- **Label categories:** {not_abusive, harassment, threat, sexual_harassment, discrimination, spam}.
- **Severity:** {none, low, medium, high, critical}.
- **Multi-annotator agreement:** Each message labeled by 3+ annotators, majority vote with adjudication for disagreements.
- **Weak labels:** User-reported messages as noisy positives (some reports are retaliatory/false). Model self-reported abuse as a feature, not a ground truth.
- **Active learning:** Model flags low-confidence predictions → routed to human reviewers → labels fed back into training.

**Privacy & Compliance:**
- Chat data is highly sensitive. Must comply with GDPR, CCPA.
- Training data anonymized (strip names, phone numbers, addresses).
- Data access restricted to authorized safety ML team.
- Retention policies: raw messages stored for limited time, labels retained longer.

---

## Step 4: Data Processing & Storage

**Batch Pipeline (daily):**
- Aggregate user-level abuse features: number of past warnings, reports received, report-to-trip ratio.
- Rebuild annotated training datasets from human review pipeline.
- Compute word/phrase abuse frequency statistics across the corpus.
- Tools: Spark, Airflow.

**Streaming Pipeline (real-time):**
- Message arrives → tokenized → features extracted → model inference → action taken.
- Session-level context: previous messages in the conversation maintained in a short-lived cache (Redis, TTL = trip duration).
- User-level real-time signals: has this user sent abusive messages earlier in this trip?
- Tools: Kafka for message bus, Flink for stream processing.

**Data Quality:**
- Schema validation on chat logs (message text, sender_id, trip_id, timestamp required).
- Deduplication of messages (retry logic can cause duplicates).
- Handle encoding issues (emoji, Unicode, mixed-language text).
- Filter bot/system messages from training data.

**Storage:**
- Raw chat logs → encrypted data lake (S3), access-controlled.
- Annotated datasets → versioned in ML data warehouse.
- Features → offline feature store (Hive) + online feature store (Redis).
- Model artifacts → model registry (MLflow).

---

## Step 5: Feature Engineering

### Text Features (Primary)
- Raw message text (consumed by NLP model directly).
- Message length, word count.
- Presence of ALL CAPS (shouting indicator).
- Exclamation mark / question mark density.
- Emoji sentiment (e.g., 🖕, 🔪 as abuse signals).
- Character repetition ("whaaaat", "nooooo") — frustration signal.
- Language detected (for routing to language-specific models).

### Conversation Context Features
- Previous N messages in thread (N=5) — enables context-aware classification.
- Conversation sentiment trajectory (sentiment increasing or decreasing?).
- Message position in conversation (first message vs. deep in thread).
- Time gap since last message (rapid-fire messages may signal escalation).
- Is this a reply or an unprompted message?

### User Behavioral Features
- Number of prior abuse warnings (lifetime, last 30d).
- Number of times reported by others.
- Account age (newer accounts may be higher risk).
- Total trips completed (trust signal).
- Past message abuse rate (% of messages flagged).
- User type: rider vs driver.

### Trip Context Features
- Trip status: waiting for pickup, en route, post-trip.
- Is trip running late? (frustration trigger).
- Was there a route change? (potential dispute trigger).
- Surge pricing active? (heightened emotions).
- Number of cancellations by this user recently.

### Cross Features
- User abuse history × message toxicity score (repeat offender + toxic message = escalate).
- Trip delay × message sentiment (delayed trip + negative sentiment = likely frustration, not necessarily abuse).

### Feature Store
- **Offline:** User-level aggregates (abuse history, trip counts) → Hive, refreshed daily.
- **Online:** Conversation context cache (Redis, TTL = trip duration), user abuse counters (Redis), trip status (from trip service API).
- **Train-serve consistency:** Log all features used at inference time; replay for training to prevent skew.

---

## Step 6: Model Selection

### Layer 0 — Rule-Based Pre-Filter (Fast Path)
- **Keyword/regex blocklist:** Known slurs, threat phrases, explicit language.
- Catches ~30–40% of obvious abuse with near-zero latency (~1ms).
- Maintained manually + augmented by mining patterns from confirmed abuse.
- **Limitation:** Cannot catch coded language, sarcasm, context-dependent abuse, misspellings ("fck", "b1tch").
- Acts as a fast short-circuit: if blocklist match with high confidence → block immediately without ML inference.

### Layer 1 — ML Classifier (Primary)

**Start simple:**
- Fine-tuned **DistilBERT** (or smaller BERT variant) for multi-label classification.
  - Input: [CLS] message_text [SEP] context_messages [SEP]
  - Output: Multi-label probabilities for each abuse category + severity score.
  - Why DistilBERT: 6 layers (vs BERT's 12), 60% faster, retains ~97% accuracy. Fits latency budget.
  - Pre-trained on general text, fine-tuned on Uber's annotated abuse dataset.

**Scale to:**
- **Multi-lingual model:** XLM-RoBERTa for global markets (handles 100+ languages).
- **Conversation-aware model:** Feed last 5 messages as context using a hierarchical attention architecture — important for detecting escalation patterns ("you're late" → "this is ridiculous" → "I'll hurt you").
- **Ensemble:** DistilBERT + lightweight CNN (character-level) for catching obfuscated text ("f.u.c.k", "b!tch"). CNN handles character patterns; BERT handles semantics.

**Model Cascading (Cost Optimization):**
1. L0 (regex): if match → block (1ms).
2. L1 (lightweight model): if clearly benign (score < 0.05) → allow. If clearly abusive (score > 0.95) → block/warn (10ms).
3. L2 (heavy model): for ambiguous cases (0.05 < score < 0.95), invoke the full conversation-aware model (~50ms).
- This reduces average inference cost — most messages are benign.

### Threshold Tuning (CRITICAL for safety systems)
- **Threat detection:** Low threshold (high recall) — better to over-flag threats than miss them.
- **Harassment detection:** Balanced threshold — moderate precision and recall.
- **Different thresholds per category** tuned via precision-recall curves on validation data.
- Thresholds reviewed monthly by the safety policy team.

---

## Step 7: Training Pipeline

**Dataset Creation:**
- ~100K–500K annotated messages (expert-labeled).
- Augmented with synthetic examples: paraphrases of abusive messages, adversarial misspellings.
- Balanced across abuse categories (natural distribution is heavily skewed toward non-abusive).

**Class Imbalance:**
- ~95% of messages are non-abusive. Severe imbalance.
- Techniques:
  - **Focal loss:** Down-weights easy negatives, focuses on hard examples.
  - **Class-weighted cross-entropy:** Higher weight for minority classes (threats, sexual harassment).
  - **Oversampling:** SMOTE on text embeddings for rare categories.
  - **Hard negative mining:** Include tricky non-abusive messages (complaints, sarcasm) that look abusive but aren't.

**Train/Validation/Test Split:**
- **Time-based split:** Train on months 1–3, validate on month 4, test on month 5.
- **Stratified by abuse category** to ensure rare categories are represented.

**Training Schedule:**
- Full retrain: monthly (abuse language evolves, new slurs emerge).
- Fine-tune on recent data: weekly (adapt to trending patterns).
- Blocklist update: daily/on-demand (new terms from human review pipeline).

**Multi-lingual Training:**
- Shared base model (XLM-RoBERTa) with language-specific classification heads.
- Or: per-language fine-tuned models for top-5 languages, shared model for the long tail.

**Experiment Tracking:**
- MLflow for hyperparameters, metrics, model artifacts.
- Version both data and model together — reproducibility is critical for safety systems (regulatory audits).

---

## Step 8: Evaluation Metrics

### Offline Metrics

| Metric | Purpose |
|--------|---------|
| **Recall (per category)** | Primary for threats — must catch ≥95% of true threats |
| **Precision (overall)** | Minimize false positives — don't censor legitimate messages |
| **F1 (per category)** | Balanced measure per abuse type |
| **AUC-ROC** | Overall discrimination ability |
| **AUC-PR** | Better than ROC for imbalanced data |
| **False Positive Rate** | % of benign messages incorrectly flagged (< 0.5% target) |
| **Severity RMSE** | Accuracy of severity scoring |

### Category-Specific Targets

| Category | Recall Target | Precision Target |
|----------|--------------|-----------------|
| Threats | ≥ 95% | ≥ 70% |
| Sexual harassment | ≥ 90% | ≥ 75% |
| Discrimination | ≥ 85% | ≥ 80% |
| Harassment/insults | ≥ 80% | ≥ 85% |

### Online Metrics

| Metric | Purpose |
|--------|---------|
| **Intervention rate** | % messages triggering action (monitor for sudden changes) |
| **Appeal rate** | % of blocked messages appealed by users (proxy for false positives) |
| **Appeal overturn rate** | % of appeals upheld (direct FP measure) |
| **Safety incident rate** | Chat-related safety reports per million trips (primary business metric) |
| **Repeat offender rate** | % users who re-offend after warning |
| **User satisfaction** | Survey scores on "feeling safe" |

### Guardrail Metrics
- Latency: p50, p95, p99 of message delivery delay due to classification.
- Model error rate (serving failures).
- Disparate impact: flag rates across demographic groups (fairness).

---

## Step 9: Model Serving

### Real-Time Inference (Primary — Synchronous)

Every chat message is classified **before delivery** to the recipient.

**Request Flow (< 200ms total):**

| Stage | Latency | Details |
|-------|---------|---------|
| Message intercept | ~2ms | Gateway captures outbound message |
| L0 regex check | ~1ms | Keyword blocklist scan |
| Feature fetch | ~10ms | User abuse history + trip context from Redis |
| L1 model inference | ~20ms | DistilBERT classification (GPU) |
| L2 model (if needed) | ~50ms | Heavy model for ambiguous cases only (~10% of messages) |
| Decision engine | ~2ms | Map (category, severity) → action |
| **Total (typical)** | **~35ms** | Most messages processed in <50ms |
| **Total (ambiguous)** | **~85ms** | With L2 cascade, still within budget |

**Infrastructure:**
- Model served via Triton Inference Server on GPU (batched inference for throughput).
- Online feature store: Redis cluster for user features and conversation context.
- Decision engine: lightweight rule engine (configurable thresholds per category).
- Message queue: if model service is temporarily down, queue messages with a short timeout (500ms), then fall back to rule-based only.

### Async Post-Processing (Secondary)
- For messages that were allowed through, run a **batch re-analysis** within 1 hour using the heavier model.
- If reclassified as abusive → retroactively flag, alert safety team, potentially warn user.
- Catches cases missed by real-time inference (coded language, evolving context).

### Model Optimization
- **DistilBERT** already distilled from BERT (6 layers vs 12).
- **ONNX Runtime:** Export model to ONNX for optimized CPU/GPU inference (~2x speedup).
- **Quantization:** FP16 inference on GPU → negligible accuracy loss, ~1.5x throughput improvement.
- **Dynamic batching:** Triton batches concurrent requests (batch size 8–16) for GPU efficiency.
- **Tokenizer optimization:** Pre-compiled tokenizer with vocabulary pruning.

---

## Step 10: Scaling the System

- **QPS:** Millions of messages/day → peak ~1K–5K messages/second during rush hours.
- **GPU scaling:** Auto-scale GPU inference pods based on message QPS. Each GPU can handle ~500–1000 inferences/second with batching.
- **L0 pre-filter reduces ML load:** ~60% of messages are clearly benign (short, polite) → L0 allows them without ML inference. ~30% caught by keyword filter. Only ~10% need full ML pipeline.
- **Model cascading reduces cost further:** Only ambiguous cases hit the heavy L2 model.
- **Horizontal scaling:** Stateless classification service, auto-scaled via Kubernetes HPA.
- **Caching:** Cache user abuse history features (TTL = 1 hour). No message-level caching (each message is unique).
- **Geo-routing:** Route messages to nearest inference cluster to minimize network latency.
- **Language-based routing:** Route to language-specific model shards when available.

---

## Step 11: Monitoring & Observability

### Data Monitoring
- **Label distribution drift:** Monitor % of messages flagged as abusive per day. Sudden spikes may indicate new abuse patterns or model regression.
- **Vocabulary drift:** Track new words/phrases appearing in flagged messages → feed into blocklist updates.
- **Annotation pipeline health:** Monitor annotator throughput, inter-annotator agreement (Cohen's κ). Alert if agreement drops below 0.7.

### Model Monitoring
- **Prediction score distribution:** Monitor mean confidence scores. Shift indicates data drift.
- **Per-category flag rate:** Track each abuse category independently. A spike in one category may signal a new trend.
- **Appeal overturn rate:** Rising overturns = model is generating more false positives → investigate.
- **Recall estimation:** Periodically sample "allowed" messages and have humans review for missed abuse (estimating false negatives).

### System Monitoring
- Message classification latency: p50, p95, p99 per stage.
- Model serving error rate and timeout rate.
- Message delivery delay introduced by classification.
- GPU utilization and queue depth on inference service.
- Dashboards: Grafana with PagerDuty alerts for latency spikes, error rate > threshold, or sudden flag rate changes.

### Explainability Logging
- For every flagged message, log the **top contributing tokens** (attention weights or SHAP on text) → helps human reviewers understand why the model flagged it.
- Critical for appeals: reviewer can see "model flagged because of tokens: [threat, kill, you]."

---

## Step 12: Feedback Loop

**Human-in-the-Loop Pipeline:**
1. Messages flagged as high-severity → routed to safety specialists for review.
2. Users can **appeal** blocked messages → reviewed by human moderators.
3. Human decisions (confirm abuse / overturn) flow back as labels for retraining.
4. Active learning: model routes low-confidence predictions (0.3–0.7 range) to human review queue for annotation.

**Continuous Improvement Cycle:**
- Weekly: new annotations from appeals + active learning → fine-tune model.
- Monthly: full retrain with expanded dataset.
- Daily: update keyword blocklist with new slurs/patterns identified by reviewers.

**Avoiding Feedback Loop Bias:**
- **Selection bias:** We only get human labels for flagged messages (not allowed ones). Periodically sample random "allowed" messages for review to estimate false negative rate.
- **Confirmation bias:** Reviewers may agree with model flags without independent judgment. Blind review protocol: reviewers don't see model's prediction before labeling.
- **Evolving language:** Abuse language evolves rapidly (new slurs, coded language). Active vocabulary monitoring + periodic adversarial red-teaming by safety team.

---

## Step 13: Experimentation (A/B Testing)

**Experiment Design:**
- **Randomize at user level** — consistent experience per user.
- Control: current model. Treatment: new model version.
- **Shadow mode first:** New model runs in parallel, logs predictions, but doesn't take action. Compare predictions with current model and human labels for 1 week.
- **Canary rollout:** 5% of traffic → monitor appeal rate, false positive rate, incident rate.
- **Full rollout:** If metrics stable after 1 week canary.

**Primary Metrics:**
- Appeal overturn rate (proxy for false positives).
- Safety incident rate from chat (proxy for false negatives).
- User-reported "feeling safe" scores.

**Guardrails:**
- Message delivery latency must not increase by >10ms at p95.
- Overall flag rate should not change by >20% (sudden jump = likely regression).

**Challenges:**
- **Ethical constraint:** Cannot A/B test by intentionally allowing abuse through for the control group. Instead, use **shadow mode** — both models run, but only the safer model's actions are applied.
- **Rare events:** Threats are rare (~0.01% of messages). Need large sample sizes or focus on recall for threat category using offline evaluation.
- **Multi-lingual:** Test per-language model improvements separately in relevant markets.

---

## Step 14: Failure Modes & Edge Cases

| Failure Mode | Mitigation |
|-------------|------------|
| **Coded language / dog whistles** ("let's meet at the 'park'" as a threat) | Conversation context model picks up threatening trajectory. Red-team regularly. Human review for ambiguous cases. |
| **Sarcasm / jokes** ("I'm going to kill you 😂" between friends) | Context features: emoji, conversation tone, user relationship (repeat rides). Higher threshold when positive context signals present. |
| **Misspellings / obfuscation** ("f.u.c.k", "b1tch", Unicode lookalikes) | Character-level CNN in ensemble. Text normalization layer (strip special chars, Unicode canonicalization). Adversarial training with synthetic obfuscations. |
| **Non-English / code-switching** (mixing languages mid-message) | Multi-lingual model (XLM-RoBERTa). Language detection → route to appropriate model. |
| **Legitimate complaints flagged** ("Your driving is terrible, I'm going to report you") | Train on hard negatives — complaints that sound aggressive but aren't abusive. Distinguish criticism from abuse. |
| **Model serving failure** | Fall back to L0 keyword filter only. Queue messages for async ML re-analysis. Circuit breaker pattern. Never block message delivery entirely — prefer to deliver and flag async. |
| **Adversarial evasion** (users learn what triggers the filter) | Regular red-teaming. Monitor for patterns of near-threshold messages. Update model with adversarial examples. |
| **Over-censorship in certain dialects** (AAVE, regional slang flagged incorrectly) | Fairness auditing: measure false positive rates across demographic groups. Dialect-aware training data. |
| **New user with no history** | Rely on text features and conversation context only. Conservative thresholds (slightly higher recall). |
| **Rapid escalation** (conversation turns abusive suddenly) | Session-level monitoring: if 2+ messages flagged in one conversation → auto-escalate regardless of individual severity. |

---

## Step 15: Trade-offs Discussion

| Trade-off | Decision | Rationale |
|-----------|----------|-----------|
| **Recall vs Precision** | Favor recall for threats (≥95%), balanced for other categories | Missing a genuine threat is a safety risk; false positives on harassment cause user frustration but are recoverable via appeal |
| **Synchronous vs Async classification** | Synchronous (block before delivery) for high-severity; allow + async re-check for ambiguous | Threats must be caught pre-delivery. Minor harassment can be flagged post-delivery to avoid latency penalty. |
| **Rule-based vs ML** | Hybrid (rules for obvious cases, ML for nuanced) | Rules are fast, interpretable, and auditable. ML catches what rules miss. Together they cover the full spectrum. |
| **Single model vs Per-language models** | Shared multi-lingual base + per-language fine-tuning for top languages | Reduces maintenance burden while preserving quality for high-volume languages |
| **Privacy vs Model quality** | Anonymize training data, limit retention | Regulatory compliance is non-negotiable. Slight accuracy loss from anonymization is acceptable. |
| **User experience vs Safety** | Default to safety — block first, allow appeal | For a safety-critical system, erring on the side of caution is the right call. Fast appeal process mitigates UX impact. |
| **Model complexity vs Latency** | Model cascading (cheap → expensive) | Most messages are benign — don't pay the cost of the heavy model for every message. Reserve it for ambiguous cases. |
| **Automation vs Human review** | Auto-act on high-confidence predictions, human review for medium confidence | Fully automated = scalable but risky. Fully manual = accurate but doesn't scale. Hybrid balances both. |

---

## Step 16: Iterative Improvements

**Phase 1 (MVP):**
- Keyword blocklist (L0) + fine-tuned DistilBERT on ~50K annotated messages.
- Binary classification: abusive vs not-abusive.
- Actions: block obviously abusive, allow rest.
- Establish baseline flag rate, appeal rate, incident rate.

**Phase 2 (Multi-Category + Severity):**
- Expand to multi-label classification (harassment, threat, sexual, discrimination).
- Add severity scoring.
- Differentiate interventions: warn vs block vs escalate based on category + severity.
- Add conversation context (last 5 messages) to model input.

**Phase 3 (Multi-Lingual + Robustness):**
- Deploy XLM-RoBERTa for multi-lingual support.
- Character-level CNN ensemble for obfuscation robustness.
- Adversarial training with synthetic misspellings and evasion patterns.
- Active learning pipeline with human-in-the-loop annotation.

**Phase 4 (Advanced Context + Fairness):**
- Conversation-level model: RNN/Transformer over full message sequence to detect escalation patterns.
- Incorporate trip context (delays, cancellations) to distinguish frustration from abuse.
- Comprehensive fairness audit: equalize false positive rates across dialects, demographics.
- Real-time escalation detection: flag conversations that are trending toward abuse before a specific message crosses the line.

**Phase 5 (Proactive Safety):**
- **Predictive intervention:** Identify conversations likely to turn abusive based on early signals (trip delays, user history) and proactively send calming messages or offer support options.
- **Multi-modal:** Extend to voice messages (speech-to-text → classify) and images shared in chat.
- **Reinforcement learning:** Optimize intervention strategies (warning text, timing) to maximize behavior change and minimize repeat offenses.
- **Cross-channel signals:** Combine chat abuse detection with ride behavior (route deviations, unusual stops) for holistic safety scoring.
- **LLM-based explanation:** Generate human-readable explanations for flagged messages to assist safety reviewers.

---

## Summary Table

| Aspect | Details |
|--------|---------|
| **Problem Type** | Multi-label text classification with severity scoring; safety-critical NLP |
| **Input / Output** | Input: chat message, conversation context, user metadata, trip context → Output: abuse category labels, severity score, intervention action |
| **Key Features** | Message text (tokenized), conversation context (last 5 messages), user abuse history, trip status/delays, emoji/caps/punctuation signals, character-level patterns |
| **Model Choice** | L0: keyword/regex blocklist; L1: fine-tuned DistilBERT (multi-label); L2: conversation-aware Transformer (for ambiguous cases); ensemble with character-level CNN for obfuscation |
| **Serving Mode** | Real-time synchronous inference (< 200ms) with model cascading; async batch re-analysis for missed cases |
| **Key Metrics (Offline)** | Recall ≥95% (threats), Precision ≥80% (overall), AUC-PR, F1 per category, FPR < 0.5% |
| **Key Metrics (Online)** | Safety incident rate, appeal overturn rate, intervention rate, repeat offender rate, user "feeling safe" score |
| **Latency Requirement** | < 200ms total; L0 ~1ms, feature fetch ~10ms, L1 ~20ms, L2 ~50ms (cascaded, only for ambiguous) |
