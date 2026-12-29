import argparse
import os
import sys
import signal
from itertools import batched

from google.protobuf.message import DecodeError

from logfltrd.proto_schemas import log_pb2, pre_request_pb2
from logfltrd.features import DEFAULT_THRESHOLD, entries_to_rows, score_rows
from logfltrd.paths import MODEL_DIR
from logfltrd.utilities.model_persistence import ModelPersistence
from logfltrd.utilities.producer import Producer
from logfltrd.utilities.consumer import Consumer
from logfltrd.utilities.dead_letter import DeadLetterQueue, TOO_LARGE, UNDECODABLE

from prometheus_client import Counter, start_http_server
from logfltrd.config import ALWAYS_FORWARD_FATAL, METRICS_PORTS, METRICS_HOST

# | Config
MODEL_FILE = "logfltrd_model.joblib"
DEFAULT_ACCEPT_LEVEL = log_pb2.LOG_LEVEL_FATAL      # Logs at or above this level are always forwarded, whatever the score
LOGS_SEEN = Counter("logfltrd_detector_logs_seen_total", "Logs scored by anomaly detector")
LOGS_FORWARDED = Counter("logfltrd_detector_logs_forwarded_total", "Logs forwarded by anomaly detector as anomalies", ["reason"])

def is_default_accept(entry, level=DEFAULT_ACCEPT_LEVEL, enabled=ALWAYS_FORWARD_FATAL):
    """
    description: Deterministic rule; True when the log is severe enough to forward without the model
    calls: None
    args:
        entry - log_pb2.LogEntry
        level - int LogLevel, lowest level that is default-accepted
        enabled - bool, False leaves every log to the model
    out: bool
    """
    return enabled and entry.level >= level


def score_stream(entries, model, threshold=DEFAULT_THRESHOLD, batch_size=1, forward_fatal=ALWAYS_FORWARD_FATAL):
    """
    description: Score LogEntry records in batches; Yield each one with the model verdict and the default-accept verdict kept apart
    calls:
        entries_to_rows() - build the same feature rows used in training
        score_rows() - shared scoring rule
        is_default_accept() - deterministic level rule
    args:
        entries - iterable of log_pb2.LogEntry
        model - fitted FamiliarityModel
        threshold - float, scores below it are flagged
        batch_size - int, records scored per model call; 1 keeps alert latency lowest
        forward_fatal - bool, False leaves FATAL logs to the model
    out: generator of (log_pb2.LogEntry, float score, bool model_flag, bool default_accept)
    """
    for batch in batched(entries, batch_size):
        scores, flagged = score_rows(model, entries_to_rows(batch), threshold)
        for entry, score, model_flag in zip(batch, scores.tolist(), flagged.tolist()):
            yield entry, score, model_flag, is_default_accept(entry, enabled=forward_fatal)


def process_stream(entries, model, threshold=DEFAULT_THRESHOLD, batch_size=1, forward_fatal=ALWAYS_FORWARD_FATAL):
    """
    description: Score LogEntry records in batches; Yield each one with its score and verdict (model flag or default-accept)
    calls:
        score_stream() - model score plus both verdicts
    args:
        entries - iterable of log_pb2.LogEntry
        model - fitted FamiliarityModel
        threshold - float, scores below it are flagged
        batch_size - int, records scored per model call; 1 keeps alert latency lowest
        forward_fatal - bool, False leaves FATAL logs to the model
    out: generator of (log_pb2.LogEntry, float score, bool is_anomaly); score is always the real model score
    """
    for entry, score, model_flag, default_accept in score_stream(entries, model, threshold, batch_size, forward_fatal):
        yield entry, score, model_flag or default_accept


def parse_args(argv=None):
    """
    description: Read the detector's options from the command line
    calls: None
    args: argv (list of str or None for sys.argv)
    out: argparse.Namespace
    """
    parser = argparse.ArgumentParser(description="Score normalised logs and forward the unusual ones.")
    parser.add_argument("--forward-fatal", action=argparse.BooleanOptionalAction, default=ALWAYS_FORWARD_FATAL,
                        help="forward every FATAL log, even ones the model knows are routine (default: $ALWAYS_FORWARD_FATAL, or on)")
    return parser.parse_args(argv)


def decode_log_entry(log_bytes):
    """
    description: Decode one normalised log from a Kafka message value
    calls: ParseFromString() - decode bytes into a LogEntry
    args: log_bytes (bytes, one Kafka message value)
    out: log_pb2.LogEntry, or None if the record can't be decoded
    """
    entry = log_pb2.LogEntry()
    try:
        entry.ParseFromString(log_bytes)
    except DecodeError:
        # Reason: One bad record; skip it and keep going
        print("Undecodable record.", file=sys.stderr)
        return None
    return entry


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
        normalised_message=entry.normalised_message,
        anomaly_score=score,
    )
    request_log.timestamp.CopyFrom(entry.timestamp)
    request_log.metadata.ip = entry.metadata.ip
    request_log.metadata.retry_count = entry.metadata.retry_count
    return request_log


if __name__ == '__main__':
    """
    description: Load the model and its cut-off; Score every normalised log from Kafka; Forward model-flagged and default-accept logs; Report counts on stop
    calls:
        parse_args() - CLI options
        ModelPersistence.load() - read the fitted model
        ModelPersistence.load_metadata() - read the sidecar for the cut-off
        Consumer.consume() - yield normalised logs; commit each after it is handled
        decode_log_entry() - decode one log
        score_stream() - score each log; keep model flag and default-accept apart for the summary
        to_request_log() - package a flagged log with its score
        Producer.produce() - send each RequestLog to the anomalous topic for the HTTP receiver
        DeadLetterQueue.send() - set aside a log that can't be decoded or sent on
    args: CLI arguments
    out: None
    """

    # | | | Initialise
    args = parse_args()
    persistence = ModelPersistence(MODEL_DIR)
    try:
        model = persistence.load(MODEL_FILE)
    except FileNotFoundError:
        # Reason: No trained model yet; point at the fix instead of a traceback
        print(f"No model at {MODEL_DIR / MODEL_FILE}; run train_model.py first.", file=sys.stderr)
        sys.exit(1)
    threshold = persistence.load_metadata(MODEL_FILE).get("threshold", DEFAULT_THRESHOLD)
    p = Producer()
    dead_letters = DeadLetterQueue(p, "detector")
    c = Consumer(os.getenv("DETECTOR_GROUP", "detector_group"))
    # Graceful shutdown: finish and commit the current record, then exit
    signal.signal(signal.SIGINT, c.stop)
    signal.signal(signal.SIGTERM, c.stop)

    start_http_server(METRICS_PORTS['detector'], addr=METRICS_HOST)
    # | | | Operation
    print(f"Anomaly detector started (threshold {threshold}, FATAL rule {'on' if args.forward_fatal else 'off'}).", file=sys.stderr)
    seen = 0
    flagged = 0
    skipped = 0
    # Default-accepted logs the model alone would have let go
    default_accepted = 0
    try:
        for msg in c.consume(['log_normalizer']):
            entry = decode_log_entry(msg.value())
            if entry is None:
                dead_letters.send(msg, UNDECODABLE)
                skipped += 1
                continue
            for entry, score, model_flag, default_accept in score_stream([entry], model, threshold, forward_fatal=args.forward_fatal):
                seen += 1
                LOGS_SEEN.inc()
                if model_flag or default_accept:
                    # Anomaly: hand entry and score to the HTTP shipper 
                    # Pass the incoming key through so a key chosen upstream keeps its partitioning
                    if not p.produce(to_request_log(entry, score).SerializeToString(), 'log_anomaly_detector', key=msg.key()):
                        dead_letters.send(msg, TOO_LARGE)
                        continue
                    flagged += 1
                    if not model_flag:
                        default_accepted += 1
                    LOGS_FORWARDED.labels(reason="flagged by ML model" if model_flag else "log level fatal").inc()
                # Routine log: let it go
    finally:
        c.close()
        p.close()
        print(f"Anomaly detector stopped after {seen} records ({flagged} flagged, {default_accepted} by default-accept, {skipped} skipped).", file=sys.stderr)
