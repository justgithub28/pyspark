import numpy as np


class KNN:
    def __init__(self, k):
        if k <= 0:
            raise ValueError(f"k must be a positive integer, got {k}")
        self.k = k

    def distance(self, x1, x2):
        return np.sqrt(np.sum((x1 - x2) ** 2))

    def fit(self, X, y):
        if self.k > len(X):
            raise ValueError(f"k ({self.k}) cannot be greater than number of training samples ({len(X)})")
        self.X = np.array(X)
        self.y = np.array(y)

    def predict(self, X):
        result = []
        for x in np.array(X):
            dists = np.linalg.norm(self.X - x, axis=1)  # vectorized Euclidean distance
            indexes = np.argsort(dists)[: self.k]
            votes = self.y[indexes]
            result.append(np.bincount(votes.astype(int)).argmax())  # majority vote
        return np.array(result)






