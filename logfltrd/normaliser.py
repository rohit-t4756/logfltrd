import re
import os
import sys
import struct
import argparse
from logfltrd.paths import DATA_DIR
# MAX_RECORD_SIZE is re-exported for callers that import it from here
from logfltrd.utilities.reader import MAX_RECORD_SIZE, Reader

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
        Reader.read_stream() - Break bytes into logs based on size bytes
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
    write_output = output_stream.write
    length_prefix = struct.Struct('>I')
    reader = Reader()

    print("Normaliser started.", file=sys.stderr)
    processed = 0

    # Reader handles the framing: size bytes, truncation, corrupt sizes and undecodable records
    for log_entry in reader.read_stream(input_stream, "stdin"):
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
    print(f"Normaliser stopped after {processed} records ({reader.skipped} skipped).", file=sys.stderr)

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
