import re
import os
import sys
import struct
import argparse
from logfltrd import log_pb2
from google.protobuf.message import DecodeError

# Output directory
DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
# Max size of one log; anything larger means the size bytes are corrupt
MAX_RECORD_SIZE = 1024 * 1024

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

def process_stream(input_stream, output_stream, live, verbose):
    """
    description: Read stdin input; Break bytes into msgs based on size bytes; Normalise payload; Re-serialise to bytes
    calls:
        ParseFromString() - Decompile bytes back into logs
        normalise_message() - Normalise payload/ log message field
        SerializeToString() - Recompile normalised log back to bytes
    args:
        input_stream - stream object
        output_stream - stream object
        live - flag to modify output
        verbose - flag to modify output
    out: None
    """

    # Optimisation: resolve lookups once, outside the loop
    read_input = input_stream.read
    write_output = output_stream.write
    length_prefix = struct.Struct('>I')

    print("Normaliser started.", file=sys.stderr)
    processed = 0
    skipped = 0

    while True:
        # Read next log size
        size_bytes = read_input(4)
        # End of stream: no size bytes means the generator has stopped sending data
        if not size_bytes:
            break

        # Precaution: Partial size bytes means the stream was cut off mid-record
        if len(size_bytes) < 4:
            print(f"Truncated length prefix ({len(size_bytes)} of 4 bytes) at end of stream; \ndiscarding it.", file=sys.stderr)
            break

        # Safely unpack size
        payload_size = length_prefix.unpack(size_bytes)[0]
        # Precaution: An implausible size means the framing is corrupt; stop instead of reading an arbitrary amount
        if payload_size > MAX_RECORD_SIZE:
            print(f"Corrupt length prefix ({payload_size} bytes exceeds {MAX_RECORD_SIZE}); \nstopping.", file=sys.stderr)
            break

        # Read payload
        payload_bytes = read_input(payload_size)
        # Precaution: Fewer bytes than the size promised means the stream was cut off mid-record
        if len(payload_bytes) < payload_size:
            print(f"Truncated record ({len(payload_bytes)} of {payload_size} bytes) at end of stream;\ndiscarding it.", file=sys.stderr)
            break

        # Extract Log using LogEntry message struct
        log_entry = log_pb2.LogEntry()
        try:
            log_entry.ParseFromString(payload_bytes)
        except DecodeError:
            # Reason: Framing is intact, so skip only this record and continue with the next
            skipped += 1
            print("Undecodable record; skipping it.", file=sys.stderr)
            continue

        # Format for reference:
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

        # Extract > Normalise > Insert message
        original_msg = log_entry.original_message
        normalised_msg = normalise_message(original_msg)
        log_entry.normalised_message = normalised_msg

        # Print debugs to stderr so they don't interfere with the binary pipe
        if verbose:
            print(f"original msg: {original_msg}", file=sys.stderr)
            print(f"normalised msg: {normalised_msg}", file=sys.stderr)

        # Recompile into Bytes; prepend the 4 size bytes
        forward_bytes = log_entry.SerializeToString()
        write_output(length_prefix.pack(len(forward_bytes)) + forward_bytes)

        # Live mode: flush each log so the next stage can ingest it immediately
        if live:
            output_stream.flush()
        processed += 1

    output_stream.flush()
    print(f"Normaliser stopped after {processed} records ({skipped} skipped).", file=sys.stderr)

if __name__ == "__main__":
    """
    description: Initialise argument parser and parse args; Process input stream
    calls:
        process_stream() - read input bytes; process and normalise the log; 
    args: CLI arguments
    out: None
    """

    # | | | Initialise Argument parser and parse arguments
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', metavar='FILENAME',
                        help='Write records to ./data/FILENAME instead of stdout')
    parser.add_argument('--quiet', action='store_true',
                        help='Suppress the per-record original/normalised messages on stderr')
    args = parser.parse_args()

    if args.output:
        os.makedirs(DATA_DIR, exist_ok=True)
        final_path = os.path.join(DATA_DIR, args.output)
        # Write to .partial first; rename on completion so a crash never leaves a half-written file
        partial_path = final_path + ".partial"
        output_stream = open(partial_path, 'wb')
    else:
        output_stream = sys.stdout.buffer

    # | | | Operation

    completed = False
    try:
        # Writing to file is a batch job, so no per-log flushing
        process_stream(sys.stdin.buffer, output_stream, live=not args.output, verbose=not args.quiet)
        completed = True
    except KeyboardInterrupt:
        # Reason: Shutdown using keyboard; logs written so far are complete, so keep the capture
        completed = True
        print("\nNormaliser shut down.", file=sys.stderr)
    except BrokenPipeError:
        # Reason: Next stage exited; point stdout to devnull so shutdown doesn't raise again
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        print("Downstream closed the pipe. Normaliser shut down.", file=sys.stderr)
    finally:
        if args.output:
            if completed:
                # Force data onto disk before renaming
                output_stream.flush()
                os.fsync(output_stream.fileno())
                output_stream.close()
                os.replace(partial_path, final_path)
            else:
                output_stream.close()
                print(f"Capture did not complete; partial output left at {partial_path}.", file=sys.stderr)
