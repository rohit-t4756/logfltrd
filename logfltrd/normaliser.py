import re
import os
import sys
import signal

# MAX_RECORD_SIZE is re-exported for callers that import it from here
from logfltrd.utilities.reader import MAX_RECORD_SIZE
from logfltrd.proto_schemas import log_pb2
from logfltrd.config import KAFKA_CONFIG, TOPIC

from google.protobuf.message import DecodeError

from confluent_kafka import Producer, Consumer, KafkaError, KafkaException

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

def process(log_BYTES, protobuf_type = log_pb2.LogEntry):
    log_entry = protobuf_type()
    try:
        log_entry.ParseFromString(log_BYTES)
    except DecodeError:
        print(f"Undecodable record; skipping it.", file=sys.stderr)
        return
    
    # Normalise the log message
    log_entry.normalised_message = normalise_message(log_entry.original_message)

    return log_entry.SerializeToString()
    
# | | Producer
def make_producer():
    return Producer({**KAFKA_CONFIG, "acks": "all", "enable.idempotence": True})

def producer_callback(err, msg):
    if err:
        print(f"FAILED {msg.key()} : {err}", file=sys.stderr)
    else:
        print(f"Sent {msg.key().decode()} -> partition {msg.partition()} at offset {msg.offset()}", file=sys.stderr)

def produce(serialised_normalised_log_entry_BYTES, producer):
    producer.produce(TOPIC['log_normalizer'], key="LOG_NORMALIZER", value=serialised_normalised_log_entry_BYTES, on_delivery=producer_callback)
    producer.poll(0)
    producer.flush()    # I don't know if this is necessary.

# | | Consumer
def make_consumer():
    return Consumer({
        **KAFKA_CONFIG,
        "group.id" : os.getenv("NORMALISER_GROUP", "normaliser_group"),
        "auto.offset.reset" : "earliest",
        "enable.auto.commit" : False,
    })

def consume(consumer : Consumer):
    consumer.subscribe([TOPIC['log_generator']])

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    while running:
        msg = consumer.poll(0.5)

        # Check validity of the message
        if msg is None:
            continue
        if msg.error():
            raise KafkaException(msg.error())
        
        yield msg

        consumer.commit(message=msg, asynchronous=False)


if __name__ == "__main__":
    """
    description: Initialise argument parser and parse args; Process input stream
    calls:
        process_stream() - read input bytes; process and normalise the log; 
    args: None
    out: None
    """

    # | | | Initialise producer and consumer
    producer = make_producer()
    consumer = make_consumer()

    # | | | Operation
    try:
        for msg in consume(consumer):
            try:
                serialised_normalised_log_entry_BYTES = process(msg.value())
                if (serialised_normalised_log_entry_BYTES):
                    produce(serialised_normalised_log_entry_BYTES, producer)
            except KafkaException as e:
                # Reason: Only an oversized record is safe to skip; anything else must stop the loop so its offset is never committed
                if e.args[0].code() == KafkaError.MSG_SIZE_TOO_LARGE:
                    print(f"Record of {len(serialised_normalised_log_entry_BYTES)} bytes exceeds the broker's size limit; skipping it.", file=sys.stderr)
                else:
                    raise
    finally:
        consumer.close()
        producer.close()
