import re
from collections import Counter
from math import sqrt

import numpy as np
from sklearn.base import BaseEstimator
from sklearn.utils.validation import check_is_fitted

from logfltrd.proto_schemas import log_pb2

# | Config
# Column positions in a feature row: [normalised_message, level]
TEXT_COLUMN = 0
LEVEL_COLUMN = 1

# Scores below this are anomalies; 1 means the same words as a routine message, 0 means nothing in common.
# Tuned on the middle part of BGL and Thunderbird
DEFAULT_THRESHOLD = 0.7
# Unfamiliar messages below this level are treated as routine
DEFAULT_MIN_LEVEL = log_pb2.LOG_LEVEL_WARN
# Scores kept in memory, so a repeated message is only compared once
MAX_CACHED_SCORES = 100_000

# File paths, and mask tokens such as [NUM]; both change too much to say what a message means
PATH_PATTERN = re.compile(r"(?<![\w/])(?:/+[^\s/:,;()'\"]+){2,}/*")
MASK_PATTERN = re.compile(r"\[[A-Za-z]+\]")
# The gap in names like NullPointer, so each part counts as a word
CAMEL_CASE_PATTERN = re.compile(r"(?<=[a-z])(?=[A-Z])")
WORD_PATTERN = re.compile(r"[^\W\d_]{2,}")
# Stands in for the words of a message that has none, such as "[NUM]"
NO_WORDS = frozenset(["<no words>"])


# | Row building

def message_words(message):
    """
    description: Reduce a normalised message to the set of words that say what it's about
    calls: None
    args: message (str, normalised_message)
    out: frozenset of lowercase str; never empty
    """
    text = MASK_PATTERN.sub(" ", PATH_PATTERN.sub(" ", message))
    text = CAMEL_CASE_PATTERN.sub(" ", text).lower()
    return frozenset(WORD_PATTERN.findall(text)) or NO_WORDS


def entries_to_rows(entries):
    """
    description: Turn LogEntry messages into feature rows; Shared by training and live scoring so both build identical features
    calls: None
    args: entries (iterable of log_pb2.LogEntry)
    out: n x 2 numpy object array of [normalised_message, level]
    """
    rows = [[entry.normalised_message, entry.level] for entry in entries]
    return np.array(rows, dtype=object).reshape(-1, 2)


# | Model

class FamiliarityModel(BaseEstimator):
    """
    description: Remembers the messages seen in healthy logs; Scores a new one by how many words it shares with the closest of them
    calls: None
    args: min_level (int LogLevel, unfamiliar messages below it are treated as routine)
    out: None
    """

    def __init__(self, min_level=DEFAULT_MIN_LEVEL):
        self.min_level = min_level

    def fit(self, X, y=None):
        """
        description: Store each distinct message once; Routine ones with the highest level they were seen at
        calls: message_words() - reduce each message to its words
        args:
            X - output of entries_to_rows()
            y - optional, True for each row known to be an anomaly
        out: self
        """
        labels = np.zeros(len(X), dtype=bool) if y is None else np.asarray(y, dtype=bool)
        routine, known_bad = {}, set()
        # Optimisation: logs repeat a lot, so handle each distinct row once
        for message, level, is_bad in set(zip(X[:, TEXT_COLUMN], X[:, LEVEL_COLUMN], labels.tolist())):
            words = message_words(message)
            if is_bad:
                known_bad.add(words)
            else:
                routine[words] = max(level, routine.get(words, 0))
        # Trailing underscore marks a fitted attribute, which check_is_fitted() looks for
        self.routine_ = list(routine.items())
        self.known_bad_ = [(words, 0) for words in known_bad]
        self.exact_routine_, self.exact_known_bad_ = routine, dict.fromkeys(known_bad, 0)
        self.routine_index_ = self._build_index(self.routine_)
        self.known_bad_index_ = self._build_index(self.known_bad_)
        self._cache = {}
        return self

    @staticmethod
    def _build_index(references):
        """
        description: Map each word to the reference messages containing it, so scoring skips the ones with nothing in common
        calls: None
        args: references (list of (words, level))
        out: dict of word -> list of positions in references
        """
        index = {}
        for position, (words, _) in enumerate(references):
            for word in words:
                index.setdefault(word, []).append(position)
        return index

    @staticmethod
    def _closest(words, exact, references, index, level=0):
        """
        description: Similarity to the closest reference message; Shared words over the average size of the two (cosine similarity)
        calls: None
        args:
            words - frozenset from message_words()
            exact - dict of the same references, words -> level
            references - list of (words, level)
            index - output of _build_index()
            level - int, references seen only below this level don't count
        out: float in [0, 1]
        """
        # Optimisation: most messages match a reference exactly, and nothing can score higher
        if exact.get(words, -1) >= level:
            return 1.0
        shared = Counter()
        for word in words:
            shared.update(index.get(word, ()))
        best = 0.0
        for position, count in shared.items():
            reference_words, reference_level = references[position]
            if reference_level >= level:
                best = max(best, count / sqrt(len(words) * len(reference_words)))
        return best

    def _score(self, message, level):
        """
        description: Score one message; 0 if it's closer to a known anomaly than to anything routine
        calls:
            message_words() - reduce the message to its words
            _closest() - compare it with the known anomalies and the routine messages
        args: message (str, normalised_message), level (int LogLevel)
        out: float in [0, 1]; lower is more anomalous
        """
        words = message_words(message)
        # A routine message at a higher level than ever before is news, so only compare with ones seen at this level or above
        familiarity = self._closest(words, self.exact_routine_, self.routine_, self.routine_index_, level)
        known_bad = self._closest(words, self.exact_known_bad_, self.known_bad_, self.known_bad_index_)
        if known_bad >= DEFAULT_THRESHOLD and known_bad >= familiarity:
            return 0.0
        # Precaution: Some sources send no level (0); treat those as if they could be severe
        if log_pb2.LOG_LEVEL_UNSPECIFIED < level < self.min_level:
            return 1.0
        return familiarity

    def decision_function(self, X):
        """
        description: Score feature rows; The name scikit-learn uses for anomaly scores
        calls:
            check_is_fitted() - raise NotFittedError if fit() has not run
            _score() - score one message
        args: X (output of entries_to_rows)
        out: numpy array of floats in [0, 1]; lower is more anomalous
        """
        check_is_fitted(self, "routine_")
        scores = np.empty(len(X))
        for i, (message, level) in enumerate(X):
            key = (message, level)
            score = self._cache.get(key)
            if score is None:
                # Precaution: Stop a source with endless new messages from filling the memory
                if len(self._cache) >= MAX_CACHED_SCORES:
                    self._cache.clear()
                score = self._cache[key] = self._score(message, level)
            scores[i] = score
        return scores

    def __getstate__(self):
        """
        description: Leave the cache out of the saved model
        calls: None
        args: None
        out: dict
        """
        return {**super().__getstate__(), "_cache": {}}


def score_rows(model, rows, threshold=DEFAULT_THRESHOLD):
    """
    description: Score feature rows and flag anomalies; Shared by training and live scoring so both use the same rule
    calls:
        check_is_fitted() - raise NotFittedError if the model has not been fitted
        decision_function() - familiarity score per row
    args: model (fitted FamiliarityModel), rows (output of entries_to_rows), threshold (float, scores below it are flagged)
    out: (scores, is_anomaly); lower scores are more anomalous
    """
    check_is_fitted(model, "routine_")
    scores = model.decision_function(rows)
    return scores, scores < threshold
