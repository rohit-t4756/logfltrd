import re
import os
import sys
import signal
from ipaddress import IPv6Address

# MAX_RECORD_SIZE is re-exported for callers that import it from here
from logfltrd.utilities.reader import MAX_RECORD_SIZE
from logfltrd.proto_schemas import log_pb2

from google.protobuf.message import DecodeError

from logfltrd.utilities.producer import Producer
from logfltrd.utilities.consumer import Consumer
from logfltrd.utilities.dead_letter import DeadLetterQueue, TOO_LARGE, UNDECODABLE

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

# f. Matches email addresses
EMAIL_PATTERN = re.compile(r"\b[\w.+-]+@[\w-]+(?:\.[\w-]+)+\b")

# g. Matches the user name in a home folder path
HOME_PATTERN = re.compile(r"(?<![\w/])(/(?:home|Users)/)[^\s/:,;'\"()\[\]]+")

# h. Matches hardware addresses: 4 or more hex pairs joined by colons
HEX_PAIRS_PATTERN = re.compile(r"(?<![\w:])[0-9a-fA-F]{2}(?::[0-9a-fA-F]{2}){3,}(?![\w:])")

# i. Matches anything that could be an IPv6 address; mask_ipv6() checks whether it really is one
IPV6_CANDIDATE_PATTERN = re.compile(r"(?<![\w:])(?=[0-9a-fA-F:]*:[0-9a-fA-F]*:)[0-9a-fA-F:]{3,}(?:\d*(?:\.\d{1,3}){3})?(?![\w:])")

# | Operation

def mask_ipv6(match):
    """
    description: Mask an IPv6 address; Leave times such as 12:30:45 and names such as a::b alone
    calls: IPv6Address() - raises ValueError if the text isn't a valid address
    args: match (re.Match from IPV6_CANDIDATE_PATTERN)
    out: str
    """
    text = match.group()
    # Precaution: A lone "::" is a valid address, but in a log it's usually punctuation
    if not any(char.isdigit() for char in text):
        return text
    try:
        IPv6Address(text)
    except ValueError:
        # Reason: Not an address; the later patterns still mask its digits
        return text
    return "[ip]"


def normalise_message(message):
    """
    description: Use regex .sub method to pattern match and replace tokens in the log message
    calls: None
    args: String
    out: String
    """
    # Pattern.sub() method is used to strip away volatile data.
    # Order matters: digits are replaced last so they don't break the other patterns
    # Email and IPv6 come first because both can contain something that looks like an IPv4 address
    msg = EMAIL_PATTERN.sub("[EMAIL]", message)
    msg = HEX_PAIRS_PATTERN.sub("[HEX]", msg)
    msg = IPV6_CANDIDATE_PATTERN.sub(mask_ipv6, msg)
    msg = STRICT_IP_PATTERN.sub("[ip]", msg)
    msg = PAYLOAD_PATTERN.sub("[PAYLOAD]", msg)
    msg = HOME_PATTERN.sub(r"\1[USER]", msg)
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
        print("Undecodable record.", file=sys.stderr)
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
        DeadLetterQueue.send() - set aside a log that can't be decoded or sent on
    args: None
    out: None
    """

    # | | | Initialise producer and consumer
    p = Producer()
    dead_letters = DeadLetterQueue(p, "normaliser")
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
            if serialised_normalised_log_entry is None:
                dead_letters.send(msg, UNDECODABLE)
            # Pass the incoming key through so a key chosen upstream keeps its partitioning
            elif p.produce(serialised_normalised_log_entry, 'log_normalizer', key=msg.key()):
                LOGS_NORMALISED.inc()
            else:
                dead_letters.send(msg, TOO_LARGE)
            processed += 1
    finally:
        c.close()
        p.close()
        print(f"Normaliser stopped after {processed} records.", file=sys.stderr)
