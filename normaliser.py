import re
import os
import sys
import struct
import argparse
import log_pb2
from google.protobuf.message import DecodeError

DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
# Upper bound on a single record. Real log entries are a few hundred bytes, so anything
# larger indicates a corrupt length prefix.
MAX_RECORD_SIZE = 1024 * 1024

# 1. Matches the IPv4 pattern while also checking for valid IP
STRICT_IP_PATTERN = re.compile(
    r"\b(?:(?:25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])\.){3}"
    r"(?:25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])\b"
)

# 2. Matches "payload:" and everything after it
PAYLOAD_PATTERN = re.compile(r'(?<=payload: ).*')

# 3. Matches canonical UUIDs (8-4-4-4-12 hex groups)
UUID_PATTERN = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)

# 4. Matches 0x-prefixed hex, or bare hex runs of 8+ chars that mix letters and digits
#    (the mix requirement keeps ordinary words like "deadline" or "accepted" intact)
HEX_PATTERN = re.compile(
    r"\b0[xX][0-9a-fA-F]+\b"
    r"|\b(?=[0-9a-fA-F]*[a-fA-F])(?=[0-9a-fA-F]*[0-9])[0-9a-fA-F]{8,}\b"
)

# 5. Matches any sequence of digits
DIGIT_PATTERN = re.compile(r'\d+')

def normalise_message(message):
    # Pattern.sub() method is used to strip away volatile data.
    # Order matters: specific patterns must run before DIGIT_PATTERN eats their digits.
    msg = STRICT_IP_PATTERN.sub("[ip]", message)
    msg = PAYLOAD_PATTERN.sub("[PAYLOAD]", msg)
    msg = UUID_PATTERN.sub("[UUID]", msg)
    msg = HEX_PATTERN.sub("[HEX]", msg)
    msg = DIGIT_PATTERN.sub("[NUM]", msg)

    return msg

def process_stream(input_stream, output_stream, live, verbose):
    # Resolve these lookups once, outside the loop, to reduce per-iteration overhead.
    read_input = input_stream.read
    write_output = output_stream.write
    length_prefix = struct.Struct('>I')

    print("Normaliser started.", file=sys.stderr)
    processed = 0
    skipped = 0

    while True:
        size_bytes = read_input(4)
        # An empty read is a clean end of stream.
        if not size_bytes:
            break
        # A partial length prefix means the stream was cut off mid-record.
        if len(size_bytes) < 4:
            print(f"Truncated length prefix ({len(size_bytes)} of 4 bytes) at end of stream; "
                  "discarding it.", file=sys.stderr)
            break

        payload_size = length_prefix.unpack(size_bytes)[0]
        # An implausible size means the framing itself is corrupt. Later records cannot be
        # located reliably, so stop rather than read (and allocate) an arbitrary amount.
        if payload_size > MAX_RECORD_SIZE:
            print(f"Corrupt length prefix ({payload_size} bytes exceeds {MAX_RECORD_SIZE}); "
                  "stopping.", file=sys.stderr)
            break

        payload_bytes = read_input(payload_size)
        if len(payload_bytes) < payload_size:
            print(f"Truncated record ({len(payload_bytes)} of {payload_size} bytes) at end of "
                  "stream; discarding it.", file=sys.stderr)
            break

        log_entry = log_pb2.LogEntry()
        try:
            log_entry.ParseFromString(payload_bytes)
        except DecodeError:
            # The framing is intact, so skip only this record and continue with the next one.
            skipped += 1
            print("Undecodable record; skipping it.", file=sys.stderr)
            continue

        # log_entry = {
        #     "timestamp": datetime.now(timezone.utc).isoformat(),
        #     "service": service,
        #     "level": level,
        #     "trace_id": trace_id,
        #     "original_message": message,
        #     "normalised_message": normalised_message,
        #     "metadata": {
        #         "ip": dynamic_vars["ip"],
        #         "retry_count": random.randint(0, 3) if level in ["WARN", "ERROR"] else 0
        #     }
        # }

        original_msg = log_entry.original_message
        normalised_msg = normalise_message(original_msg)
        log_entry.normalised_message = normalised_msg

        # Diagnostics go to stderr so they do not interfere with the binary stream.
        if verbose:
            print(f"original msg: {original_msg}", file=sys.stderr)
            print(f"normalised msg: {normalised_msg}", file=sys.stderr)

        # Frame each record as a 4-byte big-endian length prefix followed by the serialised log.
        forward_bytes = log_entry.SerializeToString()
        write_output(length_prefix.pack(len(forward_bytes)) + forward_bytes)

        # In live mode, flush each record so the next stage receives it immediately.
        if live:
            output_stream.flush()
        processed += 1

    output_stream.flush()
    print(f"Normaliser stopped after {processed} records ({skipped} skipped).", file=sys.stderr)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', metavar='FILENAME',
                        help='Write records to ./data/FILENAME instead of stdout')
    parser.add_argument('--quiet', action='store_true',
                        help='Suppress the per-record original/normalised messages on stderr')
    args = parser.parse_args()

    if args.output:
        os.makedirs(DATA_DIR, exist_ok=True)
        final_path = os.path.join(DATA_DIR, args.output)
        # Write to a temporary file and rename it into place only once the capture finishes,
        # so a crash or power failure never leaves a half-written file under the final name.
        partial_path = final_path + ".partial"
        output_stream = open(partial_path, 'wb')
    else:
        output_stream = sys.stdout.buffer

    completed = False
    try:
        # Writing to a file is a batch capture, so per-record flushing is unnecessary.
        process_stream(sys.stdin.buffer, output_stream,
                       live=not args.output, verbose=not args.quiet)
        completed = True
    except KeyboardInterrupt:
        # Every record written so far is complete, so a deliberate stop still keeps the capture.
        completed = True
        print("\nNormaliser shut down.", file=sys.stderr)
    except BrokenPipeError:
        # The downstream stage has exited; redirect stdout to devnull to avoid a second error on shutdown.
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        print("Downstream closed the pipe. Normaliser shut down.", file=sys.stderr)
    finally:
        if args.output:
            if completed:
                # Force the data onto disk before the rename makes it visible.
                output_stream.flush()
                os.fsync(output_stream.fileno())
                output_stream.close()
                os.replace(partial_path, final_path)
            else:
                output_stream.close()
                print(f"Capture did not complete; partial output left at {partial_path}.",
                      file=sys.stderr)
