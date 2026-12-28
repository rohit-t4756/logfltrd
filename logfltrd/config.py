import os

# Kafka Configuration and service->topic_name map
KAFKA_CONFIG = {
    "bootstrap.servers" :   os.getenv("BROKERS", "localhost:9092"),
    "client.id" :           "logs_DMQ"
}

TOPIC = {
    "log_generator" :           "logs.raw",
    "log_normalizer" :          "logs.normalized",
    "log_anomaly_detector" :    "logs.anomalous"
}

# Where flagged logs are sent; Each destination has its own consumer group, so each gets every record and one being down never holds up the other
# raw: True sends the original message and IP, so only use it for a destination we own; False sends the masked message instead
DESTINATIONS = {
    "log_service" : {
        "group" :   os.getenv("SHIPPER_GROUP", "shipper_group"),
        "url" :     os.getenv("LOG_SERVICE_URL", "http://127.0.0.1:9000/ingest"),
        "raw" :     False
    },
    "storage" : {
        "group" :   os.getenv("STORAGE_GROUP", "storage_group"),
        "url" :     os.getenv("STORAGE_URL", "http://127.0.0.1:8001/anomalies"),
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
ALWAYS_FORWARD_FATAL = os.getenv("ALWAYS_FORWARD_FATAL", "true").lower() != "false"
