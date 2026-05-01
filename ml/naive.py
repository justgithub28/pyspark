import numpy as np

class CategoricalNB:
    def __init__(self):
        self.class_probs = {}
        self.feature_probs = {}
    
    def fit(self, X, y):
        X = np.array(X)
        y = np.array(y)
        self.n_samples, self.n_features = X.shape
        self.classes = np.unique(y)

        y_values, y_counts = np.unique(y, return_counts=True)
        self.class_probs = dict(zip(y_values, y_counts / self.n_samples))

        for cls in self.classes:
            X_cls = X[y == cls]
            feature_samples, _ = X_cls.shape

            self.feature_probs[cls] = {}

            for i in range(self.n_features):
                feature_values = X_cls[:, i]
                unique_values, counts = np.unique(feature_values, return_counts=True)

                feature_probs = dict(zip(unique_values, counts / feature_samples))

                self.feature_probs[cls][i] = feature_probs
        

    def predict(self, X):
        X = np.array(X)
        predictions = []

        for x in X:
            class_scores = {}

            for cls in self.classes:
                log_prob = np.log(self.class_probs[cls])

                for feature in range(self.n_features):
                    value = x[feature]

                    log_prob += np.log(self.feature_probs[cls][feature].get(value, 1e-10))
            
                class_scores[cls] = log_prob
            
            predictions.append(max(class_scores, key=lambda cls: class_scores[cls]))
        
        return predictions

class GaussianNB:
    def __init__(self):
        self.class_probs = {}
        self.feature_stats = {}
    
    def fit(self, X, y):
        X = np.array(X)
        y = np.array(y)
        self.n_samples, self.n_features = X.shape
        self.classes = np.unique(y)

        y_values, y_counts = np.unique(y, return_counts=True)
        self.class_probs = dict(zip(y_values, y_counts / self.n_samples))

        for cls in self.classes:
            X_cls = X[y == cls]
            feature_samples, _ = X_cls.shape

            self.feature_stats[cls] = {}

            for i in range(self.n_features):
                feature_values = X_cls[:, i]
                self.feature_stats[cls][i] = {
                    "mean": np.mean(feature_values),
                    "std": np.std(feature_values)
                }
        

    def predict(self, X):
        X = np.array(X)
        predictions = []

        for x in X:
            class_scores = {}

            for cls in self.classes:
                log_prob = np.log(self.class_probs[cls])

                for feature in range(self.n_features):
                    value = x[feature]
                    mean = self.feature_stats[cls][feature]['mean']
                    std = self.feature_stats[cls][feature]['std']
                    variance = std ** 2
                    curr_prob = np.log(1 / np.sqrt(2 * np.pi * variance) * np.exp(-(value - mean)**2 / (2 * variance)))
                    log_prob += curr_prob
            
                class_scores[cls] = log_prob
            
            predictions.append(max(class_scores, key=lambda cls: class_scores[cls]))
        
        return predictions
            