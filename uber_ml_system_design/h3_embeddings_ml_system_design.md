# H3 Embeddings in Demand Forecasting (Uber ML System Design)

## Problem
We want to convert H3 index (hex id) into a meaningful representation for ML models.

---

## Why raw H3 index doesn't work
- Arbitrary ID
- No spatial meaning
- Model can't understand proximity

---

## Approach 1: One-Hot Encoding
- Each hex = one feature
- Not scalable
- No spatial relation

---

## Approach 2: Learnable Embeddings (Recommended)

### Idea
H3 index → embedding vector

### Architecture
H3 → Embedding Layer → Dense Layers → Prediction

### PyTorch Example
```python
import torch.nn as nn

class DemandModel(nn.Module):
    def __init__(self, num_hexes, emb_dim):
        super().__init__()
        self.hex_embedding = nn.Embedding(num_hexes, emb_dim)

        self.fc = nn.Sequential(
            nn.Linear(emb_dim + other_features_dim, 128),
            nn.ReLU(),
            nn.Linear(128, 1)
        )

    def forward(self, hex_id, other_features):
        hex_emb = self.hex_embedding(hex_id)
        x = torch.cat([hex_emb, other_features], dim=1)
        return self.fc(x)
```

---

## Approach 3: Pretrained Embeddings

### 1. Word2Vec-style (ride sequences)
- Treat ride paths as sentences
- Learn co-occurrence patterns

### 2. Demand similarity
- Similar demand patterns → similar embeddings

### 3. Graph-based (Node2Vec)
- Nodes = H3 cells
- Edges = neighbors
- Captures spatial structure

---

## Hybrid Approach (Best Practice)
- Pretrain embeddings
- Fine-tune during model training

---

## Enhancements

### Hierarchical Embeddings
- Use multiple H3 levels
- Capture coarse + fine patterns

### Neighbor Aggregation
- Combine embedding with neighbors

### Cold Start
- Use parent hex
- Use lat/lng fallback

---

## Interview Summary Answer

"I would treat H3 as a categorical feature and learn embeddings end-to-end. To improve spatial awareness, I would pretrain embeddings using Node2Vec or Word2Vec-style approaches. I would also use hierarchical H3 levels and neighbor aggregation for better spatial representation."
