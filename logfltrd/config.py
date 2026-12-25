import os

KAFKA_CONFIG = {
    "bootstrap.servers" : os.getenv("BROKERS", "localhost:9092"),
    "client.id" : "logs_DMQ"
}
TOPIC = {
    "log_generator" : "logs.raw",
    "log_normalizer" : "logs.normalized",
    "log_anomaly_detector" : "logs.anomalous"
}