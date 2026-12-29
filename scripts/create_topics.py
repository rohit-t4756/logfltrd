from logfltrd.config import KAFKA_CONFIG, TOPIC

from confluent_kafka import KafkaError
from confluent_kafka.admin import AdminClient, NewTopic

# | Config
NUM_PARTITIONS = 3
REPLICATION_FACTOR = 1      # Single broker in docker-compose.yml
DAY_MS = 24 * 3600 * 1000
RETENTION_MS = 7 * DAY_MS
# Failed logs wait for someone to fix the cause, so keep them longer
DEAD_LETTER_RETENTION_MS = 30 * DAY_MS


if __name__ == "__main__":
    """
    description: Create every pipeline topic in config.TOPIC; Topics that already exist are left as they are
    calls: AdminClient.create_topics() - request the topics; returns one future per topic
    args: None
    out: None
    """

    admin = AdminClient(KAFKA_CONFIG)
    futures = admin.create_topics([
        NewTopic(
            topic,
            num_partitions=NUM_PARTITIONS,
            replication_factor=REPLICATION_FACTOR,
            config={"retention.ms": str(DEAD_LETTER_RETENTION_MS if topic == TOPIC["dead_letter"] else RETENTION_MS)},
        )
        for topic in TOPIC.values()
    ])

    for topic, future in futures.items():
        try:
            future.result()
            print(f"Created topic: {topic}")
        except Exception as e:
            # Reason: Re-running the script is safe; an existing topic is not an error
            if e.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                print(f"{topic} already exists.")
            else:
                raise
