import argparse
import os
import sys
import signal
import time

from google.protobuf.message import DecodeError

from logfltrd.config import DESTINATIONS
from logfltrd.proto_schemas import pre_request_pb2
from logfltrd.utilities.consumer import Consumer
from logfltrd.utilities.dead_letter import DESTINATION, DeadLetterQueue, UNDECODABLE, read_headers
from logfltrd.utilities.producer import Producer
from logfltrd.utilities.http_shipper import HttpShipper, DEFAULT_TIMEOUT

from prometheus_client import start_http_server
from logfltrd.config import METRICS_PORTS, METRICS_HOST

# | Config
DEFAULT_DEST = "log_service"    # Key into config.DESTINATIONS
DEFAULT_BATCH_SIZE = 50         # Records per POST
DEFAULT_MAX_WAIT = 2.0          # Seconds a partial batch may wait before it is sent anyway
POLL_TIMEOUT = 0.5              # Seconds per poll while no batch is open, so a stop request is noticed quickly


# | Batching

def decode_request_log(record_bytes):
    """
    description: Decode one flagged log from a Kafka message value
    calls: ParseFromString() - decode bytes into a RequestLog
    args: record_bytes (bytes, one Kafka message value)
    out: pre_request_pb2.RequestLog, or None if the record can't be decoded
    """
    record = pre_request_pb2.RequestLog()
    try:
        record.ParseFromString(record_bytes)
    except DecodeError:
        # Reason: One bad record; skip it and keep going
        print("Undecodable record.", file=sys.stderr)
        return None
    return record


def batch_messages(consumer, batch_size=DEFAULT_BATCH_SIZE, max_wait=DEFAULT_MAX_WAIT):
    """
    description: Group polled messages into batches; A batch closes when it has hit batch_size or its oldest message has waited max_wait seconds; The caller commits after handling each batch
    calls: Consumer.poll() - fetch the next message
    args:
        consumer - subscribed Consumer; stops when consumer.running turns False
        batch_size - int, most messages per batch
        max_wait - float, seconds before a partial batch is released
    out: generator of lists of confluent_kafka.Message
    """
    batch = []
    deadline = None
    while consumer.running:
        # Empty batch: poll briefly so a stop request is noticed; Open batch: never wait past its deadline
        timeout = POLL_TIMEOUT if deadline is None else max(0.0, min(POLL_TIMEOUT, deadline - time.monotonic()))
        msg = consumer.poll(timeout)

        if msg is not None:
            if not batch:
                # First message of a batch: start its max_wait clock
                deadline = time.monotonic() + max_wait
            batch.append(msg)

        if batch and (len(batch) >= batch_size or time.monotonic() >= deadline):
            yield batch
            batch, deadline = [], None

    # Stop requested: hand over the partial batch so it is sent and committed before exit
    if batch:
        yield batch


# | Sending

class DryRunShipper(HttpShipper):
    """
    description: Stand-in for HttpShipper that prints each body as JSON to stdout instead of POSTing
    calls: None
    args: same as HttpShipper
    out: None
    """

    def post(self, body):
        sys.stdout.write(self.format.to_text(body) + "\n")
        sys.stdout.flush()
        return 0


def handle_batch(batch, shipper, dead_letters, dest, wait):
    """
    description: Send one batch of messages; Set aside the ones that can't be decoded or that the destination rejects
    calls:
        read_headers() - skip replayed records meant for another destination
        decode_request_log() - decode each message
        HttpShipper.send() - deliver them, retrying until it is handled
        DeadLetterQueue.send() - set a record aside
    args:
        batch - list of confluent_kafka.Message
        shipper - HttpShipper
        dead_letters - DeadLetterQueue
        dest - str, key into config.DESTINATIONS
        wait - callable taking seconds; returns False if the process is stopping
    out: bool, True once every message is handled, so the batch can be committed
    """
    records, messages = [], {}
    for msg in batch:
        # A replayed record names the destination that failed; the others already have it
        if read_headers(msg).get(DESTINATION, dest) != dest:
            continue
        record = decode_request_log(msg.value())
        if record is None:
            dead_letters.send(msg, UNDECODABLE, dest)
            continue
        records.append(record)
        messages[id(record)] = msg
    if not records:
        return True
    return shipper.send(records, wait, lambda record, reason: dead_letters.send(messages[id(record)], reason, dest))


# | CLI

def parse_args(argv=None):
    """
    description: Read the shipper options from the command line; Without --url, use the destination's own URL
    calls: None
    args: argv (list of str or None for sys.argv)
    out: argparse.Namespace
    """
    parser = argparse.ArgumentParser(description="Batch flagged RequestLog records from Kafka and POST them to one destination.")
    parser.add_argument("--dest", choices=DESTINATIONS, default=DEFAULT_DEST, help=f"where to send flagged logs; run one process per destination (default {DEFAULT_DEST})")
    parser.add_argument("--url", default=None, help="override the destination's URL")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE, help="records per POST")
    parser.add_argument("--max-wait", type=float, default=DEFAULT_MAX_WAIT, help="seconds before a partial batch is sent")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT, help="seconds per HTTP request")
    parser.add_argument("--dry-run", action="store_true", help="print each JSON batch to stdout instead of POSTing")
    args = parser.parse_args(argv)
    # Precaution: A zero or negative batch size would never fill and a negative wait would spin
    if args.batch_size < 1 or args.max_wait < 0:
        parser.error("--batch-size must be at least 1 and --max-wait at least 0")
    if args.url is None:
        args.url = DESTINATIONS[args.dest]["url"]
    return args


if __name__ == '__main__':
    """
    description: Consume flagged RequestLog records from Kafka; Batch them by count or wait time; POST each batch to the chosen destination; Commit once it is handled; Report counts on stop
    calls:
        parse_args() - CLI options
        batch_messages() - group polled messages into batches
        handle_batch() - deliver each batch, and set aside what can't be delivered
        Consumer.wait() - pause between retries without leaving the group
        Consumer.commit() - store the batch's offsets once it is handled
    args: None
    out: None
    """

    # | | | Initialise
    args = parse_args()
    dest = DESTINATIONS[args.dest]
    shipper_class = DryRunShipper if args.dry_run else HttpShipper
    shipper = shipper_class(args.url, timeout=args.timeout, raw=dest["raw"], payload_format=dest["format"], headers=dest["headers"])
    dead_letters = DeadLetterQueue(Producer(), f"shipper_{args.dest}")
    c = Consumer(dest["group"])
    # Graceful shutdown: try to send and commit the open batch, then exit
    signal.signal(signal.SIGINT, c.stop)
    signal.signal(signal.SIGTERM, c.stop)
    c.subscribe(['log_anomaly_detector'])

    start_http_server(METRICS_PORTS[args.dest], addr=METRICS_HOST)
    # | | | Operation
    target = "stdout (dry run)" if args.dry_run else args.url
    print(f"HTTP shipper started (destination {args.dest}, target {target}, batch {args.batch_size}, max wait {args.max_wait}s).", file=sys.stderr)
    batches = 0
    try:
        for batch in batch_messages(c, args.batch_size, args.max_wait):
            if not handle_batch(batch, shipper, dead_letters, args.dest, c.wait):
                print(f"Stopped before all of {len(batch)} records could be sent; Kafka keeps them for the next run.", file=sys.stderr)
                break
            batches += 1
            # Commit only once the batch is handled (sent or set aside), so a crash before this replays it
            c.commit(batch)
    except BrokenPipeError:
        # Reason: Dry-run output closed by the next process
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        print("Downstream closed the pipe. HTTP shipper shut down.", file=sys.stderr)
    finally:
        c.close()
        print(f"HTTP shipper stopped after {batches} batches ({shipper.sent} sent, {shipper.dropped} rejected).", file=sys.stderr)
