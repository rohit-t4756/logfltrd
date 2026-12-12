import re
import sys
import json
import struct
import log_pb2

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

def process_string():
    print("Normaliser started:", file=sys.stderr)

    while True:
        size_bytes = sys.stdin.buffer.read(4)
        if not size_bytes or len(size_bytes) < 4:  break;  # If there's no size bytes then spigot has stopped sending data.

        payload_size = struct.unpack('>I', size_bytes)[0]

        payload_bytes = sys.stdin.buffer.read(payload_size)

        log_entry = log_pb2.LogEntry()
        log_entry.ParseFromString(payload_bytes)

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

        # Print debugs to stderr so they don't interfere with the binary pipe
        print(f"original msg: {original_msg}", file=sys.stderr)
        print(f"normalised msg: {normalised_msg}", file=sys.stderr)

        forward_bytes = log_entry.SerializeToString()   # Reserialize the message
        forward_size_bytes = struct.pack('>I', len(forward_bytes))
        # Write to stdout buffer so the next script in the pipe can ingest it
        sys.stdout.buffer.write(forward_size_bytes)
        sys.stdout.buffer.write(forward_bytes)
        sys.stdout.buffer.flush()

    print("Normaliser stopped.", file=sys.stderr)

if __name__ == "__main__":
    process_string()