import sys
import time
import random
import uuid
import struct
from datetime import datetime, timezone
import log_pb2

# --- CONFIGURATION ---
LOGS_PER_SECOND = 20
ANOMALY_PROBABILITY = 0.07 # 7% chance of a catastrophic anomaly

SERVICES = ["auth_service", "payment_gateway", "inventory_db", "frontend_api"]
LEVEL_MAP = {
    "INFO": log_pb2.LOG_LEVEL_INFO,
    "DEBUG": log_pb2.LOG_LEVEL_DEBUG,
    "WARN": log_pb2.LOG_LEVEL_WARN, 
    "ERROR": log_pb2.LOG_LEVEL_ERROR,
    "FATAL": log_pb2.LOG_LEVEL_FATAL
} 

# --- LOG TEMPLATES ---
# The {variables} simulate dynamic data that the Bouncer will mask later.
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

# Simulating a pool of active requests so trace_ids are shared across multiple logs
active_traces = [str(uuid.uuid4()) for _ in range(5)]

def generate_dynamic_vars():
    """Generates random noise to inject into the log messages."""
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
    # Refreshes the trace pool occasionally to simulate requests finishing and starting
    if random.random() < 0.1:
        active_traces.pop(0)
        active_traces.append(str(uuid.uuid4()))
    
    trace_id = random.choice(active_traces)
    is_anomaly = random.random() < ANOMALY_PROBABILITY

    if is_anomaly:
        template, service, level = random.choice(ANOMALY_TEMPLATES)
    else:
        template, service, level = random.choice(ROUTINE_TEMPLATES)
        # Forces 80% of routine logs to be INFO or DEBUG to simulate reality
        if random.random() < 0.9:
            level = random.choice(["INFO", "DEBUG"])

    dynamic_vars = generate_dynamic_vars()
    message = template.format(**dynamic_vars)

    # log_entry = {
    #     "timestamp": datetime.now(timezone.utc).isoformat(),
    #     "service": service,
    #     "level": level,
    #     "trace_id": trace_id,
    #     "message": message,
    #     "normalised_message": normalised_message,
    #     "metadata": {
    #         "ip": dynamic_vars["ip"],
    #         "retry_count": random.randint(0, 3) if level in ["WARN", "ERROR"] else 0
    #     }
    # }
    log_entry = log_pb2.LogEntry()

    log_entry.timestamp.GetCurrentTime()
    log_entry.service = service
    log_entry.level = LEVEL_MAP.get(level, log_pb2.LOG_LEVEL_UNSPECIFIED)
    log_entry.trace_id = trace_id
    log_entry.original_message = message
    log_entry.metadata.ip = dynamic_vars["ip"]
    log_entry.metadata.retry_count = random.randint(0, 3) if level in ["WARN", "ERROR", "FATAL"] else 0

    return log_entry.SerializeToString()

if __name__ == "__main__":
    print("Generating logs...", file=sys.stderr, flush=True)
    try:
        while True:
            log_bytes = generate_log()
            
            # Packing the length of the log into a 4-byte integer ('>I' is for big-endian unsigned int).
            size_bytes = struct.pack('>I', len(log_bytes))
            # Including the 4 bytes size
            sys.stdout.buffer.write(size_bytes)
            # Write the log
            sys.stdout.buffer.write(log_bytes)

            sys.stdout.buffer.flush()
            
            # Sleep to throttle the output to the desired logs per second
            time.sleep(1.0 / LOGS_PER_SECOND)
    except KeyboardInterrupt:
        print("\nSpigot shut down.", file=sys.stderr)