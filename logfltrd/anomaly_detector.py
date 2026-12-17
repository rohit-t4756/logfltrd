import os
import sys
from itertools import batched

from logfltrd.proto_schemas import log_pb2, pre_request_pb2
from logfltrd.features import DEFAULT_THRESHOLD, entries_to_rows, score_rows
from logfltrd.paths import MODEL_DIR
from logfltrd.utilities.model_persistence import ModelPersistence
from logfltrd.utilities.reader import Reader
from logfltrd.utilities.writer import Writer

# | Config
MODEL_FILE = "logfltrd_model.joblib"
DEFAULT_ACCEPT_LEVEL = log_pb2.LOG_LEVEL_FATAL      # Logs at or above this level are always forwarded, whatever the score


def is_default_accept(entry, level=DEFAULT_ACCEPT_LEVEL):
    """
    description: Deterministic rule; True when the log is severe enough to forward without the model
    calls: None
    args:
        entry - log_pb2.LogEntry
        level - int LogLevel, lowest level that is default-accepted
    out: bool
    """
    return entry.level >= level


def score_stream(entries, model, threshold=DEFAULT_THRESHOLD, batch_size=1):
    """
    description: Score LogEntry records in batches; Yield each one with the model verdict and the default-accept verdict kept apart
    calls:
        entries_to_rows() - build the same feature rows used in training
        score_rows() - shared scoring rule
        is_default_accept() - deterministic level rule
    args:
        entries - iterable of log_pb2.LogEntry
        model - fitted Pipeline
        threshold - float, scores below it are flagged
        batch_size - int, records scored per model call; 1 keeps alert latency lowest
    out: generator of (log_pb2.LogEntry, float score, bool model_flag, bool default_accept)
    """
    for batch in batched(entries, batch_size):
        scores, flagged = score_rows(model, entries_to_rows(batch), threshold)
        for entry, score, model_flag in zip(batch, scores.tolist(), flagged.tolist()):
            yield entry, score, model_flag, is_default_accept(entry)


def process_stream(entries, model, threshold=DEFAULT_THRESHOLD, batch_size=1):
    """
    description: Score LogEntry records in batches; Yield each one with its score and verdict (model flag or default-accept)
    calls:
        score_stream() - model score plus both verdicts
    args:
        entries - iterable of log_pb2.LogEntry
        model - fitted Pipeline
        threshold - float, scores below it are flagged
        batch_size - int, records scored per model call; 1 keeps alert latency lowest
    out: generator of (log_pb2.LogEntry, float score, bool is_anomaly); score is always the real model score
    """
    for entry, score, model_flag, default_accept in score_stream(entries, model, threshold, batch_size):
        yield entry, score, model_flag or default_accept


def to_request_log(entry, score):
    """
    description: Build the RequestLog sent downstream to the HTTP receiver from a flagged LogEntry and its score
    calls: None
    args:
        entry - log_pb2.LogEntry
        score - float, anomaly score from process_stream()
    out: pre_request_pb2.RequestLog
    """
    request_log = pre_request_pb2.RequestLog(
        service=entry.service,
        level=entry.level,
        trace_id=entry.trace_id,
        original_message=entry.original_message,
        anomaly_score=score,
    )
    request_log.timestamp.CopyFrom(entry.timestamp)
    request_log.metadata.ip = entry.metadata.ip
    request_log.metadata.retry_count = entry.metadata.retry_count
    return request_log


if __name__ == '__main__':
    """
    description: Load the model and its cut-off; Score every log from stdin; Forward model-flagged and default-accept logs; Report counts on stop
    calls:
        ModelPersistence.load() - read the fitted pipeline
        ModelPersistence.load_metadata() - read the sidecar for the cut-off
        Reader.read_stream() - break stdin into logs
        score_stream() - score each log; keep model flag and default-accept apart for the summary
        to_request_log() - package a flagged log with its score
        Writer.write() - frame each RequestLog onto stdout for the HTTP receiver
    args: None
    out: None
    """

    # | | | Initialise
    persistence = ModelPersistence(MODEL_DIR)
    try:
        model = persistence.load(MODEL_FILE)
    except FileNotFoundError:
        # Reason: No trained model yet; point at the fix instead of a traceback
        print(f"No model at {MODEL_DIR / MODEL_FILE}; run train_model.py first.", file=sys.stderr)
        sys.exit(1)
    threshold = persistence.load_metadata(MODEL_FILE).get("threshold", DEFAULT_THRESHOLD)
    reader = Reader()
    # Live mode: flagged logs are rare and urgent, so flush each one to the next stage
    writer = Writer(sys.stdout.buffer, live=True)

    # | | | Operation
    print(f"Anomaly detector started (threshold {threshold}).", file=sys.stderr)
    seen = 0
    flagged = 0
    # Default-accepted logs the model alone would have let go
    default_accepted = 0
    try:
        for entry, score, model_flag, default_accept in score_stream(reader.read_stream(sys.stdin.buffer, "stdin"), model, threshold):
            seen += 1
            if model_flag or default_accept:
                # Anomaly: hand entry and score to the HTTP shipper 
                flagged += 1
                if not model_flag:
                    default_accepted += 1
                writer.write(to_request_log(entry, score).SerializeToString())
            # Routine log: let it go
        writer.flush()
    except KeyboardInterrupt:
        # Reason: Shutdown using keyboard
        print("\nAnomaly detector shut down.", file=sys.stderr)
    except BrokenPipeError:
        # Reason: Next stage exited
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        print("Downstream closed the pipe. Anomaly detector shut down.", file=sys.stderr)
    finally:
        print(f"Anomaly detector stopped after {seen} records ({flagged} flagged, {default_accepted} by default-accept, {reader.skipped} skipped).", file=sys.stderr)