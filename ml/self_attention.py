import numpy as np


def softmax(x):
    x = x - np.max(x, axis = -1, keepdims = True)
    exponent = np.exp(x)

    return exponent / (np.sum(exponent, axis=-1, keepdims = True))

def selfattention(Q, K, V, QW, KW, VW):
    # Input = (batch_size, seq_len, emb_dim)

    batch_size, seq_len, emb_dim = Q.shape

    Q = Q @ QW
    K = K @ KW
    V = V @ VW

    scores = K @ Q.transpose(0, 2, 1) / np.sqrt(emb_dim)
    attention_weights = softmax(scores)

    return attention_weights @ V




