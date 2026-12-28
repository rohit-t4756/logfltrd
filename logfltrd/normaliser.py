import re
import os
import sys
import signal

# MAX_RECORD_SIZE is re-exported for callers that import it from here
from logfltrd.utilities.reader import MAX_RECORD_SIZE
from logfltrd.proto_schemas import log_pb2

from google.protobuf.message import DecodeError

from logfltrd.utilities.producer import Producer
from logfltrd.utilities.consumer import Consumer

from prometheus_client import Counter, start_http_server
from logfltrd.config import METRICS_PORTS, METRICS_HOST

# | Config
LOGS_SEEN = Counter("logfltrd_normaliser_logs_seen_total", "Logs seen by normaliser")
LOGS_NORMALISED = Counter("logfltrd_normaliser_logs_forwarded_total", "Logs normalised by normaliser")

# | Initialisation

# | | Regex patterns
# a. Matches the IPv4 pattern while also checking for valid IP
STRICT_IP_PATTERN = re.compile(
    r"\b(?:(?:25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])\.){3}"
    r"(?:25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])\b"
)

# b. Matches "payload:" and everything after it
PAYLOAD_PATTERN = re.compile(r'(?<=payload: ).*')

# c. Matches canonical UUIDs (8-4-4-4-12 hex groups)
UUID_PATTERN = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)

# d. Matches 0x-prefixed hex, or bare hex runs of 8+ chars that mix letters and digits
#    (the mix requirement keeps ordinary words like "deadline" or "accepted" intact)
HEX_PATTERN = re.compile(
    r"\b0[xX][0-9a-fA-F]+\b"
    r"|\b(?=[0-9a-fA-F]*[a-fA-F])(?=[0-9a-fA-F]*[0-9])[0-9a-fA-F]{8,}\b"
)

# e. Matches any sequence of digits
DIGIT_PATTERN = re.compile(r'\d+')

# | Operation

def normalise_message(message):
    """
    description: Use regex .sub method to pattern match and replace tokens in the log message
    calls: None
    args: String
    out: String
    """
    # Pattern.sub() method is used to strip away volatile data.
    # Order matters: digits are replaced last so they don't break the other patterns
    msg = STRICT_IP_PATTERN.sub("[ip]", message)
    msg = PAYLOAD_PATTERN.sub("[PAYLOAD]", msg)
    msg = UUID_PATTERN.sub("[UUID]", msg)
    msg = HEX_PATTERN.sub("[HEX]", msg)
    msg = DIGIT_PATTERN.sub("[NUM]", msg)

    return msg

def process_log_entry(log_bytes):
    """
    description: Decode one raw log; Normalise its message; Re-serialise to bytes
    calls:
        ParseFromString() - decode bytes into a LogEntry
        normalise_message() - Normalise payload/ log message field
        SerializeToString() - Recompile normalised log back to bytes
    args: log_bytes (bytes, one Kafka message value)
    out: bytes, or None if the record can't be decoded
    """
    log_entry = log_pb2.LogEntry()
    try:
        log_entry.ParseFromString(log_bytes)
    except DecodeError:
        # Reason: One bad record; skip it and keep going
        print("Undecodable record; skipping it.", file=sys.stderr)
        return None

    # Normalise the log message
    log_entry.normalised_message = normalise_message(log_entry.original_message)

    return log_entry.SerializeToString()


if __name__ == "__main__":
    """
    description: Consume raw logs; Normalise each one; Produce it to the normalised topic; Commit its offset once delivered
    calls:
        Consumer.consume() - yield raw logs; commit each after it is handled
        process_log_entry() - decode, normalise and re-serialise one log
        Producer.produce() - send the normalised log and wait for its delivery
    args: None
    out: None
    """

    # | | | Initialise producer and consumer
    p = Producer()
    c = Consumer(os.getenv("NORMALISER_GROUP", "normaliser_group"))
    # Graceful shutdown: finish and commit the current record, then exit
    signal.signal(signal.SIGINT, c.stop)
    signal.signal(signal.SIGTERM, c.stop)

    start_http_server(METRICS_PORTS['normaliser'], addr=METRICS_HOST)
    # | | | Operation
    print("Normaliser started.", file=sys.stderr)
    processed = 0
    try:
        for msg in c.consume(['log_generator']):
            LOGS_SEEN.inc()
            serialised_normalised_log_entry = process_log_entry(msg.value())
            if serialised_normalised_log_entry is not None:
                # Pass the incoming key through so a key chosen upstream keeps its partitioning
                p.produce(serialised_normalised_log_entry, 'log_normalizer', key=msg.key())
                LOGS_NORMALISED.inc()
            processed += 1
    finally:
        c.close()
        p.close()
        print(f"Normaliser stopped after {processed} records.", file=sys.stderr)
