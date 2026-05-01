import numpy as np

class LogisticRegression:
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

    def sigmoid(self, z):
        z = np.clip(z, -500, 500)
        return ( 1 / ( 1 + np.exp(-z)))
    
    # Numerically stable
    def stable_sigmoid(self, z):
        return np.where(z >= 0,
                        1 / (1 + np.exp(-z)),
                        np.exp(z) / (1 + np.exp(z)))
    
    def fit(self, X, y, scale = True):

        if scale:
            # Assuming only numerical features in X
            X = self.scale(X, True)

        n_smaples, n_features = X.shape

        self.weights = np.random.randn(n_features)
        self.bias = np.random.randn()

        for _ in range(self.epochs):
            z = np.dot(X, self.weights) + self.bias
            # y_pred = self.sigmoid(z)

            y_pred = np.clip(self.sigmoid(z), 1e-15, 1 - 1e-15)
            loss = -(1/n_smaples) * np.sum(y * np.log(y_pred) + (1- y)* np.log( 1 - y_pred)) + (self.reg  / (2*n_smaples)) * np.sum(self.weights**2)
            self.losses.append(loss)

            dz = y_pred - y
            dw = (1 / n_smaples) * np.dot(X.T, dz) + (self.reg / n_smaples) * self.weights
            db = (1 / n_smaples) * np.sum(dz)

            self.weights -= self.learning_rate * dw
            self.bias -= self.learning_rate*db

        
    def predict(self, X, scale = True, thresold=0.5):
        if scale:
            X = self.scale(X, False)

        z = np.dot(X, self.weights) + self.bias
        return (self.sigmoid(z) > thresold).astype(int)



