import numpy as np

class LinearRegression:
    def __init__(self, learning_rate, epochs):
        self.learning_rate = learning_rate
        self.epochs = epochs
        self.weights = None
        self.bias = None
        self.losses = []
        self.reg = 0.01
    
    def scale(self, X, train = True):
        if train:
            self.mean = np.mean(X, axis = 0)
            self.std = np.std(X, axis = 0)

        return (X - self.mean) / (self.std + 1e-10)
    
    def fit(self, X, y, scale = True):

        if scale:
            # Assuming only numerical features in X
            X = self.scale(X, True)

        n_smaples, n_features = X.shape

        self.weights = np.random.randn(n_features)
        self.bias = np.random.randn()

        for _ in range(self.epochs):
            y_pred = np.dot(X, self.weights) + self.bias

            loss = ((1/n_smaples) * np.sum((y_pred - y) ** 2)) +  (self.reg / n_smaples) * np.sum(self.weights**2)
            self.losses.append(loss)

            dz = y_pred - y
            dw = (1 / n_smaples) * np.dot(X.T, dz) + (self.reg / n_smaples) * self.weights
            db = (1 / n_smaples) * np.sum(dz)

            self.weights -= self.learning_rate * dw
            self.bias -= self.learning_rate*db

        
    def predict(self, X, scale = True):
        if scale:
            X = self.scale(X, False)

        y_pred = np.dot(X, self.weights) + self.bias
        return y_pred



