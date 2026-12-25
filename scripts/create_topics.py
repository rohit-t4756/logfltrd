from logfltrd.config import KAFKA_CONFIG, TOPIC

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

if __name__ == "__main__":
    admin = AdminClient(KAFKA_CONFIG)
    futures = admin.create_topics(
        NewTopic(
            TOPIC['log_generator'],
            num_partitions=3,
            replication_factor=1,
            config={"retention.ms": str(7 * 24 * 3600 * 1000)},
        )
    )

    for topic, future in futures.items():
        try:
            future.result()
            print(f"Created topic: {topic}")
        except Exception as e:
            if e.args[0].code == KafkaError.TOPIC_ALREADY_EXISTS:
                print(f"{topic} already exists.")
            else:
                raise
            