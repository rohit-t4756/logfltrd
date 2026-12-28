import argparse

import numpy as np
from sklearn.metrics import classification_report, confusion_matrix, precision_recall_fscore_support

from logfltrd.proto_schemas import log_pb2
from logfltrd.features import DEFAULT_THRESHOLD, FamiliarityModel, entries_to_rows, score_rows
from logfltrd.log_generator import ANOMALY_TEMPLATES
from logfltrd.normaliser import normalise_message
from logfltrd.paths import DATA_DIR, MODEL_DIR
from logfltrd.utilities.model_persistence import ModelPersistence
from logfltrd.utilities.reader import Reader

# | Config
BASELINE_FILE = "train_baseline.bin"
# Optional; known anomalies that are in the baseline, one message per line, so they don't count as routine
KNOWN_BAD_FILE = "known_bad.txt"
VALIDATION_FILES = ["val_mixed.bin", "val_realistic.bin"]
MODEL_FILE = "logfltrd_model.joblib"

# Crash messages built from words the model never saw in training
UNSEEN_CRASH_MESSAGES = [
    "Kernel panic: segfault in module ext4",
    "Disk quota exhausted on volume 7",
    "Certificate chain validation failed for upstream gateway",
    "Unhandled IllegalStateException in worker thread 12",
]

# Fixed text before the first {placeholder} of each anomaly template; used to label records
ANOMALY_PREFIXES = tuple(template.split("{")[0] for template, _, _ in ANOMALY_TEMPLATES)


def is_known_anomaly(message):
    """
    description: Label a raw message as an anomaly if it comes from one of the generator's anomaly templates
    calls: None
    args: message (str, original_message)
    out: bool
    """
    return message.startswith(ANOMALY_PREFIXES)


def read_known_bad(path):
    """
    description: Read the known anomalies from a text file and normalise them
    calls: normalise_message() - mask volatile values like the normaliser stage does
    args: path (Path, one message per line)
    out: set of str; empty if the file doesn't exist
    """
    if not path.exists():
        return set()
    return {normalise_message(line.strip()) for line in path.read_text().splitlines() if line.strip()}


# | Trainer

class Trainer:
    """
    description: Runs the training flow; fit > transform > model_save > model_evaluate
    calls: None
    args: reader (Reader), persistence (ModelPersistence)
    out: None
    """

    def __init__(self, reader, persistence):
        self.reader = reader
        self.persistence = persistence
        self.model = FamiliarityModel()
        self.training_file = None
        self.training_records = 0

    def fit(self, filename, known_bad=frozenset()):
        """
        description: Read the baseline dump and fit the model on it
        calls:
            reader.read() - load LogEntry records
            entries_to_rows() - build feature rows
            model.fit() - remember the routine messages
        args: filename (str, baseline dump), known_bad (set of normalised messages that are anomalies)
        out: None
        """
        rows = entries_to_rows(self.reader.read(filename))
        self.model.fit(rows, [message in known_bad for message in rows[:, 0]])
        self.training_file = filename
        self.training_records = len(rows)
        print(f"Fitted on {self.training_records} records from {filename}: {len(self.model.routine_)} routine messages, {len(self.model.known_bad_)} known anomalies.")

    def transform(self, rows):
        """
        description: Score feature rows with the fitted model
        calls: score_rows() - shared scoring rule; raises NotFittedError if fit() has not run
        args: rows (output of entries_to_rows)
        out: (scores, is_anomaly); lower scores are more anomalous
        """
        return score_rows(self.model, rows)

    def model_save(self):
        """
        description: Persist the fitted model with its cut-off and training details
        calls: persistence.save() - write the model and sidecar
        args: None
        out: Path of the saved model
        """
        metadata = {"training_file": self.training_file, "records": self.training_records, "threshold": DEFAULT_THRESHOLD}
        model_path = self.persistence.save(self.model, MODEL_FILE, metadata)
        print(f"Saved model to {model_path}.")
        return model_path

    def model_evaluate(self, filename):
        """
        description: Score a labelled validation dump; Print and return precision, recall, F1 and the confusion matrix
        calls:
            reader.read() - load LogEntry records
            is_known_anomaly() - ground-truth label per record
            transform() - score the records
        args: filename (str, validation dump)
        out: dict of metrics
        """
        entries = list(self.reader.read(filename))
        labels = np.array([is_known_anomaly(entry.original_message) for entry in entries])
        _, flagged = self.transform(entries_to_rows(entries))

        precision, recall, f1, _ = precision_recall_fscore_support(labels, flagged, average="binary", pos_label=True, zero_division=0)
        matrix = confusion_matrix(labels, flagged, labels=[False, True])

        print(f"\n== {filename}: {len(entries)} records, {labels.sum()} anomalies, {flagged.sum()} flagged")
        print(classification_report(labels, flagged, labels=[False, True], target_names=["routine", "anomaly"], zero_division=0))
        print(f"Confusion matrix [[TN FP] [FN TP]]:\n{matrix}")

        return {"precision": precision, "recall": recall, "f1": f1,
                "confusion_matrix": matrix.tolist(), "records": len(entries),
                "anomalies": int(labels.sum()), "flagged": int(flagged.sum())}

    def evaluate_unseen(self, messages=UNSEEN_CRASH_MESSAGES):
        """
        description: Check whether crash messages made of unseen words are flagged; Print each one's score
        calls:
            normalise_message() - mask volatile values like the normaliser stage does
            transform() - score the messages
        args: messages (list of str)
        out: int, number of messages flagged
        """
        entries = []
        for message in messages:
            entry = log_pb2.LogEntry()
            entry.original_message = message
            entry.normalised_message = normalise_message(message)
            entry.level = log_pb2.LOG_LEVEL_ERROR
            entries.append(entry)

        scores, flagged = self.transform(entries_to_rows(entries))

        print(f"\n== Unseen crash messages: {flagged.sum()} of {len(messages)} flagged")
        for message, score, is_flagged in zip(messages, scores, flagged):
            print(f"  {'FLAGGED' if is_flagged else 'missed '}  score={score:.2f}  {message}")
        return int(flagged.sum())


if __name__ == '__main__':
    """
    description: Build the reader, persistence and trainer; Run fit > model_save > model_evaluate > evaluate_unseen
    calls:
        Trainer.fit() - fit on the baseline dump
        Trainer.model_save() - persist the model
        Trainer.model_evaluate() - metrics per validation dump
        Trainer.evaluate_unseen() - zero-day check
    args: CLI arguments
    out: None
    """

    # | | | Initialise
    parser = argparse.ArgumentParser(description="Train the model on a dump of healthy logs, save it and evaluate it.")
    parser.add_argument('--train', default=BASELINE_FILE, help=f'Dump of healthy logs in ./data (default {BASELINE_FILE})')
    args = parser.parse_args()
    reader = Reader(DATA_DIR)
    persistence = ModelPersistence(MODEL_DIR)
    trainer = Trainer(reader, persistence)

    # | | | Operation
    trainer.fit(args.train, read_known_bad(DATA_DIR / KNOWN_BAD_FILE))
    trainer.model_save()
    for validation_file in VALIDATION_FILES:
        # Precaution: Validation dumps are optional; skip any that have not been captured
        if not (DATA_DIR / validation_file).exists():
            print(f"\n== {validation_file}: not found in {DATA_DIR}; skipping.")
            continue
        trainer.model_evaluate(validation_file)
    trainer.evaluate_unseen()
