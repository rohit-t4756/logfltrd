import re

import numpy as np
from sklearn.base import BaseEstimator, TransformerMixin
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import IsolationForest
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import RobustScaler
from sklearn.utils.validation import check_is_fitted

# | Config
# Column positions in a feature row: [normalised_message, level, retry_count, message_length]
TEXT_COLUMN = 0
NUMERIC_COLUMNS = [1, 2, 3]

# Words, with mask tokens like [NUM] kept whole so they count as one known word
WORD_PATTERN = re.compile(r"\[[a-z]+\]|\w+")

# Scores below this are anomalies; 0 is the cut-off predict() uses with contamination="auto"
DEFAULT_THRESHOLD = 0.0


# | Feature transformers

class OovRate(BaseEstimator, TransformerMixin):
    """
    description: Learns the training vocabulary; scores each message by the fraction of its words never seen in training
    calls: None
    args: None
    out: n x 1 array of unseen-word fractions (from transform)
    """

    @staticmethod
    def _words(message):
        """
        description: Split a message into lowercase words, keeping mask tokens whole
        calls: None
        args: message (str)
        out: list of str
        """
        return WORD_PATTERN.findall(message.lower())

    def fit(self, X, y=None):
        """
        description: Store every word seen in the training messages
        calls: _words() - split each message into words
        args: X (1D array of messages), y (ignored; required by the scikit-learn interface)
        out: self
        """
        vocabulary = set()
        for message in X:
            vocabulary.update(self._words(message))
        # Trailing underscore marks a fitted attribute, which check_is_fitted() looks for
        self.vocabulary_ = vocabulary
        return self

    def transform(self, X):
        """
        description: Fraction of each message's words that are not in the training vocabulary
        calls:
            check_is_fitted() - raise NotFittedError if fit() has not run
            _words() - split each message into words
        args: X (1D array of messages)
        out: n x 1 numpy array of floats in [0, 1]
        """
        check_is_fitted(self, "vocabulary_")
        rates = np.zeros((len(X), 1))
        for i, message in enumerate(X):
            words = self._words(message)
            # Precaution: An empty message has no words, so leave its rate at 0 instead of dividing by zero
            if words:
                rates[i, 0] = sum(word not in self.vocabulary_ for word in words) / len(words)
        return rates


# | Row building and pipeline

def entries_to_rows(entries):
    """
    description: Turn LogEntry messages into feature rows; Shared by training and live scoring so both build identical features
    calls: None
    args: entries (iterable of log_pb2.LogEntry)
    out: n x 4 numpy object array of [normalised_message, level, retry_count, message_length]
    """
    rows = [[entry.normalised_message, entry.level, entry.metadata.retry_count, len(entry.normalised_message)] for entry in entries]
    return np.array(rows, dtype=object).reshape(-1, 4)


def build_pipeline():
    """
    description: Build the unfitted model; text features + OOV rate + scaled numbers, fed into an IsolationForest
    calls:
        TfidfVectorizer() - char n-grams so unseen word variants still share sub-word pieces
        OovRate() - fraction of unseen words
        RobustScaler() - median/IQR scaling of level, retry_count and message_length
        IsolationForest() - anomaly scoring
    args: None
    out: sklearn Pipeline
    """
    features = ColumnTransformer([
        ("char_ngrams", TfidfVectorizer(analyzer="char_wb", ngram_range=(3, 5), sublinear_tf=True), TEXT_COLUMN),
        ("oov_rate", OovRate(), TEXT_COLUMN),
        ("numeric", RobustScaler(), NUMERIC_COLUMNS),
    ])
    return Pipeline([
        ("features", features),
        ("forest", IsolationForest(contamination="auto", random_state=42)),
    ])


def score_rows(model, rows, threshold=DEFAULT_THRESHOLD):
    """
    description: Score feature rows and flag anomalies; Shared by training and live scoring so both use the same rule
    calls:
        check_is_fitted() - raise NotFittedError if the model has not been fitted
        decision_function() - anomaly score per row
    args: model (fitted Pipeline), rows (output of entries_to_rows), threshold (float, scores below it are flagged)
    out: (scores, is_anomaly); lower scores are more anomalous
    """
    check_is_fitted(model)
    scores = model.decision_function(rows)
    return scores, scores < threshold
