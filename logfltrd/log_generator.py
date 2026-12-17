import sys
import time
import random
import uuid
import struct
from logfltrd.proto_schemas import log_pb2
import argparse
import os

# | Config
LOGS_PER_SECOND = 20
MAX_LOGS = 50000
ANOMALY_PROBABILITY = 0.07
THROTTLE_ENABLED = True
DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")

# | ENUMS (pseudo-enums)
SERVICES = ["auth_service", "payment_gateway", "inventory_db", "frontend_api"]
LEVEL_NAME_TO_ENUM = {
    "INFO": log_pb2.LOG_LEVEL_INFO,
    "DEBUG": log_pb2.LOG_LEVEL_DEBUG,
    "WARN": log_pb2.LOG_LEVEL_WARN, 
    "ERROR": log_pb2.LOG_LEVEL_ERROR,
    "FATAL": log_pb2.LOG_LEVEL_FATAL
} 

# | | Log templates
# The {placeholders} represent dynamic data that the normaliser masks downstream.
ROUTINE_TEMPLATES = [
    ("User {user_id} logged in successfully from {ip}", "auth_service", "INFO"),
    ("Token refreshed for user {user_id}", "auth_service", "DEBUG"),
    ("Database health check OK. Latency: {latency}ms", "inventory_db", "INFO"),
    ("Cache miss for key user_profile_{user_id}", "inventory_db", "DEBUG"),
    ("Payment processed for transaction {tx_id}", "payment_gateway", "INFO"),
    ("Serving static assets to {ip}", "frontend_api", "DEBUG"),
    ("Rate limit threshold approaching for {ip}", "frontend_api", "WARN")
]
ANOMALY_TEMPLATES = [
    ("Database connection dropped abruptly from {node} nodes", "inventory_db", "ERROR"),
    ("OOM Killer invoked for process {pid}. Memory limit exceeded.", "payment_gateway", "ERROR"),
    ("SQL Injection attempt detected in payload: {payload}", "frontend_api", "ERROR"),
    ("FATAL: Master node uncontactable for {latency}ms. Initiating failover.", "inventory_db", "FATAL"),
    ("Invalid signature in JWT token for user {user_id}", "auth_service", "WARN")
]


# Pool of 5 active requests, so that trace IDs are shared across multiple log entries.
active_trace_ids = [str(uuid.uuid4()) for _ in range(5)]

def generate_template_values():
    """
    description: Random values for the {placeholders} in the log templates.
    args: None
    out: Dict
    """
    return {
        "user_id": random.randint(1000, 9999),
        "ip": f"192.168.1.{random.randint(1, 255)}",
        "latency": random.randint(10, 500),
        "tx_id": f"tx_{random.randint(10000, 99999)}",
        "node": random.randint(2, 15),
        "pid": random.randint(100, 9999),
        "payload": random.choice(["' OR 1=1--", "DROP TABLE users;", "admin'--"])
    }

def generate_log():
    """
    description: Generates one log; Uses random to make decisions and populate LogEntry protobuf message
    calls: 
        generate_template_values() - Obtains values for variables which are assigned to different message types at runtime
        GetCurrentTime() - Obtains current time for log_entry.timestamp
        SerializeToString() - Converts message to bytes
    args: None
    out: bytes  (Protobuf .SerializeToString())
    """

    # Randomly replace the oldest trace to simulate requests completing and new ones starting.
    if random.random() < 0.1:
        active_trace_ids.pop(0)
        active_trace_ids.append(str(uuid.uuid4()))
    
    # Randomly choose message type and which existing service it belongs to.
    trace_id = random.choice(active_trace_ids)
    is_anomaly = random.random() < ANOMALY_PROBABILITY

    if is_anomaly:
        template, service, level = random.choice(ANOMALY_TEMPLATES)
    else:
        template, service, level = random.choice(ROUTINE_TEMPLATES)
        # Force most routine logs to be INFO or DEBUG to simulate reality
        if random.random() < 0.9:
            level = random.choice(["INFO", "DEBUG"])

    template_values = generate_template_values()
    message = template.format(**template_values)

    # Create log from obtained values
    log_entry = log_pb2.LogEntry()

    log_entry.timestamp.GetCurrentTime()
    log_entry.service = service
    log_entry.level = LEVEL_NAME_TO_ENUM.get(level, log_pb2.LOG_LEVEL_UNSPECIFIED)
    log_entry.trace_id = trace_id
    log_entry.original_message = message
    log_entry.metadata.ip = template_values["ip"]
    log_entry.metadata.retry_count = random.randint(0, 3) if level in ["WARN", "ERROR", "FATAL"] else 0

    return log_entry.SerializeToString()

def apply_cli_overrides(args):
    """
    description: If CLI call provides arguments, update local config values accordingly
    calls: None
    args: args (argparse.ArgumentParser().parse_args())
    out: None
    """

    global ANOMALY_PROBABILITY, MAX_LOGS, THROTTLE_ENABLED
    # Compare against None so that unless explicitly overridden config variables remain the same.
    if args.anomaly_rate is not None:
        ANOMALY_PROBABILITY = args.anomaly_rate
    if args.count is not None:
        MAX_LOGS = args.count
    if args.no_throttle:
        THROTTLE_ENABLED = False

if __name__ == "__main__":
    """
    description: Initialise argument parser and parse args; Update config vars based on parsed args; Generate MAX_LOGS number of logs.
    calls: 
        apply_cli_overrides() - update config vars based on CLI arguments
        generate_log() - generate a log
    args: CLI arguments
    out: None
    """

    # | | | Initialise Argument parser and update config vars.
    parser = argparse.ArgumentParser()
    parser.add_argument('--anomaly-rate', type=float, help='Probability (0-1) that a log is an anomaly')
    parser.add_argument('--count', type=int, help='Limits the number of logs to "count"')
    parser.add_argument('--no-throttle', action='store_true',
                        help='Emit logs as fast as possible instead of LOGS_PER_SECOND')
    parser.add_argument('--output', metavar='FILENAME',
                        help='Write logs to ./data/FILENAME instead of stdout')

    args = parser.parse_args()
    apply_cli_overrides(args)

    # If arguments specify output destination then perform file_io
    if args.output:
        os.makedirs(DATA_DIR, exist_ok=True)
        output_stream = open(os.path.join(DATA_DIR, args.output), 'wb')
    else:
        output_stream = sys.stdout.buffer

    # | | | Log Generation
    # Optimisation: resolve lookups once, outside the loop
    write_output = output_stream.write
    pack_length_prefix = struct.Struct('>I').pack
    throttle_delay_seconds = 1.0 / LOGS_PER_SECOND

    print("Generating logs...", file=sys.stderr, flush=True)
    try:
        for _ in range(MAX_LOGS):
            serialised_log = generate_log()

            # Pack length of the log into a 4-byte integer ('>I' is big-endian unsigned int) and prepend it
            write_output(pack_length_prefix(len(serialised_log)) + serialised_log)

            # Live mode: flush each log, then sleep to throttle to LOGS_PER_SECOND
            if THROTTLE_ENABLED:
                output_stream.flush()
                time.sleep(throttle_delay_seconds)
        output_stream.flush()
    except KeyboardInterrupt:
        # Reason: Shutdown using keyboard
        print("\nGenerator shut down.", file=sys.stderr)
    except BrokenPipeError:
        # Reason: Next stage exited; point stdout to devnull so shutdown doesn't raise again
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        print("Downstream closed the pipe. Generator shut down.", file=sys.stderr)
    finally:
        if args.output:
            output_stream.close()
