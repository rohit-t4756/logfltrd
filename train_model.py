import json
import struct
import warnings
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
import sklearn
from sklearn.metrics import classification_report, confusion_matrix, precision_recall_fscore_support
from sklearn.utils.validation import check_is_fitted

from logfltrd import log_pb2
from logfltrd.features import build_pipeline, entries_to_rows
from logfltrd.log_generator import ANOMALY_TEMPLATES
from logfltrd.normaliser import MAX_RECORD_SIZE, DecodeError, normalise_message
from logfltrd.paths import DATA_DIR, MODEL_DIR

# | Config
BASELINE_FILE = "train_baseline.bin"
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


# | Reader

class Reader:
    """
    description: Reads length-prefixed LogEntry records from .bin dumps
    calls: None
    args: data_dir (folder holding the dumps)
    out: None
    """

    def __init__(self, data_dir):
        self.data_dir = Path(data_dir)
        self.length_prefix = struct.Struct('>I')

    def read(self, filename):
        """
        description: Yield every complete record in a dump; Stop at damage and keep the records before it
        calls: ParseFromString() - decompile bytes back into a LogEntry
        args: filename (str, inside data_dir)
        out: generator of log_pb2.LogEntry
        """
        with open(self.data_dir / filename, 'rb') as dump:
            while True:
                # Read next log size
                size_bytes = dump.read(4)
                # End of stream: no size bytes means the dump is finished
                if not size_bytes:
                    return

                # Precaution: Partial size bytes means the dump was cut off mid-record
                if len(size_bytes) < 4:
                    print(f"{filename}: truncated length prefix; discarding it.")
                    return

                payload_size = self.length_prefix.unpack(size_bytes)[0]
                # Precaution: An implausible size means the framing is corrupt; stop instead of reading an arbitrary amount
                if payload_size > MAX_RECORD_SIZE:
                    print(f"{filename}: corrupt length prefix ({payload_size} bytes); stopping.")
                    return

                # Read payload
                payload_bytes = dump.read(payload_size)
                # Precaution: Fewer bytes than the size promised means the dump was cut off mid-record
                if len(payload_bytes) < payload_size:
                    print(f"{filename}: truncated record; discarding it.")
                    return

                log_entry = log_pb2.LogEntry()
                try:
                    log_entry.ParseFromString(payload_bytes)
                except DecodeError:
                    # Reason: Framing is intact, so skip only this record and continue with the next
                    print(f"{filename}: undecodable record; skipping it.")
                    continue
                yield log_entry


# | ModelPersistence

class ModelPersistence:
    """
    description: Saves and loads the fitted pipeline with joblib, plus a JSON sidecar describing it
    calls: None
    args: model_dir (folder for the model files)
    out: None
    """

    def __init__(self, model_dir):
        self.model_dir = Path(model_dir)

    def _sidecar_path(self, filename):
        """
        description: Path of the JSON sidecar that sits next to a model file
        calls: None
        args: filename (str, model file name)
        out: Path
        """
        return (self.model_dir / filename).with_suffix(".json")

    def save(self, model, filename, metadata):
        """
        description: Write the fitted pipeline and a sidecar with the scikit-learn version and training details
        calls:
            joblib.dump() - persist the whole fitted pipeline (vocabularies, scaler stats, trees)
        args: model (fitted Pipeline), filename (str), metadata (dict of training details)
        out: Path of the saved model
        """
        self.model_dir.mkdir(parents=True, exist_ok=True)
        model_path = self.model_dir / filename
        joblib.dump(model, model_path)

        # Reason: joblib files only load reliably with the scikit-learn version that wrote them
        sidecar = {"sklearn_version": sklearn.__version__, "saved_at": datetime.now(timezone.utc).isoformat(), **metadata}
        self._sidecar_path(filename).write_text(json.dumps(sidecar, indent=2))
        return model_path

    def load(self, filename):
        """
        description: Load a saved pipeline; Warn if it was saved with a different scikit-learn version
        calls: joblib.load() - read the fitted pipeline back
        args: filename (str)
        out: fitted Pipeline
        """
        sidecar_path = self._sidecar_path(filename)
        if sidecar_path.exists():
            saved_version = json.loads(sidecar_path.read_text()).get("sklearn_version")
            if saved_version != sklearn.__version__:
                warnings.warn(f"{filename} was saved with scikit-learn {saved_version}, but {sklearn.__version__} is installed; scores may differ.", UserWarning)
        return joblib.load(self.model_dir / filename)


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
        self.pipeline = build_pipeline()
        self.training_file = None
        self.training_records = 0

    def fit(self, filename):
        """
        description: Read the baseline dump and fit the pipeline on it
        calls:
            reader.read() - load LogEntry records
            entries_to_rows() - build feature rows
            pipeline.fit() - fit features and IsolationForest
        args: filename (str, baseline dump)
        out: None
        """
        rows = entries_to_rows(self.reader.read(filename))
        self.pipeline.fit(rows)
        self.training_file = filename
        self.training_records = len(rows)
        print(f"Fitted on {self.training_records} records from {filename}.")

    def transform(self, rows):
        """
        description: Score feature rows with the fitted pipeline
        calls:
            check_is_fitted() - raise NotFittedError if fit() has not run
            pipeline.decision_function() - anomaly score per row
        args: rows (output of entries_to_rows)
        out: (scores, is_anomaly); lower scores are more anomalous, and a score below 0 is what predict() flags as -1
        """
        check_is_fitted(self.pipeline)
        scores = self.pipeline.decision_function(rows)
        return scores, scores < 0

    def model_save(self):
        """
        description: Persist the fitted pipeline with its training details
        calls: persistence.save() - write the model and sidecar
        args: None
        out: Path of the saved model
        """
        metadata = {"training_file": self.training_file, "records": self.training_records}
        model_path = self.persistence.save(self.pipeline, MODEL_FILE, metadata)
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
        description: Check whether crash messages made of unseen words are flagged; Print each one's score and OOV rate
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

        rows = entries_to_rows(entries)
        scores, flagged = self.transform(rows)
        oov_rates = self.pipeline.named_steps["features"].named_transformers_["oov_rate"].transform(rows[:, 0])

        print(f"\n== Unseen crash messages: {flagged.sum()} of {len(messages)} flagged")
        for message, score, is_flagged, oov in zip(messages, scores, flagged, oov_rates[:, 0]):
            print(f"  {'FLAGGED' if is_flagged else 'missed '}  score={score:+.3f}  oov={oov:.2f}  {message}")
        return int(flagged.sum())


if __name__ == '__main__':
    """
    description: Build the reader, persistence and trainer; Run fit > model_save > model_evaluate > evaluate_unseen
    calls:
        Trainer.fit() - fit on the baseline dump
        Trainer.model_save() - persist the model
        Trainer.model_evaluate() - metrics per validation dump
        Trainer.evaluate_unseen() - zero-day check
    args: None
    out: None
    """

    # | | | Initialise
    reader = Reader(DATA_DIR)
    persistence = ModelPersistence(MODEL_DIR)
    trainer = Trainer(reader, persistence)

    # | | | Operation
    trainer.fit(BASELINE_FILE)
    trainer.model_save()
    for validation_file in VALIDATION_FILES:
        # Precaution: Validation dumps are optional; skip any that have not been captured
        if not (DATA_DIR / validation_file).exists():
            print(f"\n== {validation_file}: not found in {DATA_DIR}; skipping.")
            continue
        trainer.model_evaluate(validation_file)
    trainer.evaluate_unseen()
