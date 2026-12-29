import os
from urllib.parse import unquote

# Kafka Configuration and service->topic_name map
KAFKA_CONFIG = {
    "bootstrap.servers" :   os.getenv("BROKERS", "localhost:9092"),
    "client.id" :           "logs_DMQ"
}

TOPIC = {
    "log_generator" :           "logs.raw",
    "log_normalizer" :          "logs.normalized",
    "log_anomaly_detector" :    "logs.anomalous",
    # Records a stage couldn't process or deliver
    "dead_letter" :             "logs.failed"
}

def parse_headers(text):
    """
    description: Read HTTP headers from an environment variable, in the format OpenTelemetry uses
    calls: None
    args: text (str, "name=value,name=value"; special characters in a value are URL-encoded)
    out: dict of str to str
    raises: ValueError if a pair has no "="; The text isn't shown, because it usually holds an API key
    """
    pairs = [pair.split("=", 1) for pair in text.split(",") if pair.strip()]
    if any(len(pair) != 2 for pair in pairs):
        raise ValueError("Headers must look like name=value,name=value")
    return {name.strip(): unquote(value.strip()) for name, value in pairs}


# Where flagged logs are sent; Each destination has its own consumer group, so each gets every record and one being down never holds up the other
# format: key into payloads.FORMATS; "otlp" is the OpenTelemetry standard, "json" is what our backend takes
# raw: True sends the original message and IP, so only use it for a destination we own; False sends the masked message instead
DESTINATIONS = {
    "log_service" : {
        "group" :   os.getenv("SHIPPER_GROUP", "shipper_group"),
        "url" :     os.getenv("LOG_SERVICE_URL", "http://127.0.0.1:9000/v1/logs"),
        "format" :  "otlp",
        # Usually the API key, e.g. "api-key=abc123"
        "headers" : parse_headers(os.getenv("LOG_SERVICE_HEADERS", "")),
        "raw" :     False
    },
    "storage" : {
        "group" :   os.getenv("STORAGE_GROUP", "storage_group"),
        "url" :     os.getenv("STORAGE_URL", "http://127.0.0.1:8001/anomalies"),
        "format" :  "json",
        "headers" : {},
        "raw" :     True
    }
}

# Ports to open for telemetry
METRICS_PORTS = {
    "normaliser" :      int(os.getenv("NORMALISER_METRICS_PORT", "9101")),
    "detector" :        int(os.getenv("DETECTOR_METRICS_PORT", "9102")),
    "log_service" :         int(os.getenv("SHIPPER_METRICS_PORT", "9103")),
    "storage" :         int(os.getenv("STORAGE_METRICS_PORT", "9104"))
}

METRICS_HOST = os.getenv("METRICS_HOST", "127.0.0.1")

# FATAL logs are always forwarded, even ones the model knows are routine; turn it off for systems that log routine events as FATAL
# The detector's --forward-fatal and --no-forward-fatal override this
ALWAYS_FORWARD_FATAL = os.getenv("ALWAYS_FORWARD_FATAL", "true").lower() != "false"
