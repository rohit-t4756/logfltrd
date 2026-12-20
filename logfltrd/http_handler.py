import argparse
import os
import sys
import threading
import time
from queue import Empty, Queue

from logfltrd.proto_schemas import pre_request_pb2
from logfltrd.utilities.reader import Reader
from logfltrd.utilities.http_shipper import HttpShipper, DEFAULT_URL, DEFAULT_TIMEOUT, DEFAULT_RETRIES

# | Config
DEFAULT_BATCH_SIZE = 50         # Records per POST
DEFAULT_MAX_WAIT = 2.0          # Seconds a partial batch may wait before it is sent anyway
QUEUE_SIZE = 10_000             # Records buffered between the stdin reader and the sender
END_OF_STREAM = object()        # Sentinel the reader thread puts on the queue when stdin closes


# | Batching

def pump(records, queue):
    """
    description: Move records from an iterator onto the queue; Mark the end with END_OF_STREAM; Runs in its own thread so a slow POST never stalls stdin
    calls: None
    args:
        records - iterable of pre_request_pb2.RequestLog
        queue - Queue shared with batch_queue()
    out: None
    """
    try:
        for record in records:
            queue.put(record)
    finally:
        queue.put(END_OF_STREAM)


def batch_queue(queue, batch_size=DEFAULT_BATCH_SIZE, max_wait=DEFAULT_MAX_WAIT):
    """
    description: Group queued records into batches; A batch closes when it has hit batch_size or the queue.get() waits timeout seconds
    calls: None
    args:
        queue - Queue filled by pump()
        batch_size - int, most records per batch
        max_wait - float, seconds before a partial batch is released
    out: generator of lists of pre_request_pb2.RequestLog
    """
    batch = []
    deadline = None
    while True:
        # Empty batch: Nothing is waiting, so we can wait until next record arrives; If batch exists then it holds the maximum time we can wait for the next record i.e. entire max_wait
        timeout = None if deadline is None else max(0.0, deadline - time.monotonic())
        try:
            record = queue.get(timeout=timeout)
        except Empty:
            # Reason: Oldest record hit max_wait; release the partial batch
            yield batch
            batch, deadline = [], None
            continue

        if record is END_OF_STREAM:
            if batch:
                yield batch
            return

        if not batch:
            # If queue popped a record: set a deadline to just pump out the current batch
            deadline = time.monotonic() + max_wait
        batch.append(record)
        if len(batch) >= batch_size:
            yield batch
            batch, deadline = [], None


# | Sending

class DryRunShipper(HttpShipper):
    """
    description: Stand-in for HttpShipper that prints each JSON body to stdout instead of POSTing; For use before the API exists
    calls: None
    args: same as HttpShipper
    out: None
    """

    def post(self, body):
        sys.stdout.write(body.decode("utf-8") + "\n")
        sys.stdout.flush()
        return 200


# | CLI

def parse_args(argv=None):
    """
    description: Read the shipper options from the command line
    calls: None
    args: argv (list of str or None for sys.argv)
    out: argparse.Namespace
    """
    parser = argparse.ArgumentParser(description="Batch flagged RequestLog records from stdin and POST them to the ingestion API.")
    parser.add_argument("--url", default=DEFAULT_URL, help=f"ingestion endpoint (default {DEFAULT_URL})")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE, help="records per POST")
    parser.add_argument("--max-wait", type=float, default=DEFAULT_MAX_WAIT, help="seconds before a partial batch is sent")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT, help="seconds per HTTP request")
    parser.add_argument("--retries", type=int, default=DEFAULT_RETRIES, help="extra attempts after a failed POST")
    parser.add_argument("--dry-run", action="store_true", help="print each JSON batch to stdout instead of POSTing")
    args = parser.parse_args(argv)
    # Precaution: A zero or negative batch size would never fill and a negative wait would spin
    if args.batch_size < 1 or args.max_wait < 0:
        parser.error("--batch-size must be at least 1 and --max-wait at least 0")
    return args


if __name__ == '__main__':
    """
    description: Read RequestLog records from stdin; Batch them by count or wait time; POST each batch to the API; Report counts on stop
    calls:
        parse_args() - CLI options
        Reader.read_stream() - break stdin into RequestLog records
        pump() - reader thread feeding the queue
        batch_queue() - group records into batches
        HttpShipper.send() - deliver each batch with retries
    args: None
    out: None
    """

    # | | | Initialise
    args = parse_args()
    shipper_class = DryRunShipper if args.dry_run else HttpShipper
    shipper = shipper_class(args.url, timeout=args.timeout, retries=args.retries)
    reader = Reader(message_type=pre_request_pb2.RequestLog)
    queue = Queue(maxsize=QUEUE_SIZE)
    # Daemon: on Ctrl+C the main thread exits without waiting on a blocked stdin read
    reader_thread = threading.Thread(target=pump, args=(reader.read_stream(sys.stdin.buffer, "stdin"), queue), daemon=True)

    # | | | Operation
    target = "stdout (dry run)" if args.dry_run else args.url
    print(f"HTTP shipper started (target {target}, batch {args.batch_size}, max wait {args.max_wait}s).", file=sys.stderr)
    reader_thread.start()
    batches = 0
    try:
        for batch in batch_queue(queue, args.batch_size, args.max_wait):
            shipper.send(batch)
            batches += 1
    except KeyboardInterrupt:
        # Reason: Shutdown using keyboard; records still queued are lost
        print("\nHTTP shipper shut down.", file=sys.stderr)
    except BrokenPipeError:
        # Reason: Dry-run output closed by the next process
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        print("Downstream closed the pipe. HTTP shipper shut down.", file=sys.stderr)
    finally:
        print(f"HTTP shipper stopped after {batches} batches ({shipper.sent} sent, {shipper.dropped} dropped, {reader.skipped} skipped).", file=sys.stderr)

    # Precaution: An early stop leaves the reader thread blocked on stdin, and interpreter shutdown would abort on its lock; exit without that shutdown
    if reader_thread.is_alive():
        sys.stderr.flush()
        os._exit(0)
