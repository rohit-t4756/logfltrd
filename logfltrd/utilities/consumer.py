import sys
from typing import Iterator
from confluent_kafka import Consumer as KafkaConsumer, KafkaError, KafkaException, Message
from logfltrd.config import KAFKA_CONFIG, TOPIC


class Consumer:
    """
    description: Kafka consumer that commits offsets only after the caller has finished with the records (at-least-once)
    calls: None
    args: group_id (str) - consumer group; stages in the same group share the partitions
    out: None
    """

    def __init__(self, group_id: str):
        self.consumer = KafkaConsumer({
            **KAFKA_CONFIG,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })
        self.running = True
        self.warned_missing_topic = False

    def stop(self, *_):
        """
        description: Ask the consuming loop to stop after the current record; Accepts (signum, frame) so it can be used directly as a signal handler
        calls: None
        args: ignored
        out: None
        """
        self.running = False

    def subscribe(self, topic_keys: list[str]):
        """
        description: Join the group for the given topics
        calls: KafkaConsumer.subscribe()
        args: topic_keys - keys into config.TOPIC, e.g. ['log_generator']
        out: None
        """
        self.consumer.subscribe([TOPIC[x] for x in topic_keys])

    def poll(self, timeout: float = 0.5) -> Message | None:
        """
        description: Fetch the next record; Wait out a topic that doesn't exist yet; Raise on any other error
        calls: KafkaConsumer.poll()
        args: timeout - float, seconds to wait for a record
        out: confluent_kafka.Message, or None if nothing arrived in time
        """
        msg = self.consumer.poll(timeout)

        # Message Validity
        if msg is None:
            return None
        if msg.error():
            # Precaution: Topic not created yet; keep polling instead of crashing
            if msg.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                if not self.warned_missing_topic:
                    print(f"Waiting for topic: {msg.error().str()}", file=sys.stderr)
                    self.warned_missing_topic = True
                return None
            raise KafkaException(msg.error())
        return msg

    def commit(self):
        """
        description: Commit everything polled so far; For callers that handle records in batches
        calls: KafkaConsumer.commit()
        args: None
        out: None
        """
        self.consumer.commit(asynchronous=False)

    def consume(self, topic_keys: list[str]) -> Iterator[Message]:
        """
        description: Yield records from the given topics; Commit each one when the caller asks for the next
        calls:
            subscribe() - join the group for these topics
            poll() - fetch the next record
            KafkaConsumer.commit() - store the offset once the record is handled
        args: topic_keys - keys into config.TOPIC, e.g. ['log_generator']
        out: generator of confluent_kafka.Message
        """
        self.subscribe(topic_keys)

        while self.running:
            msg = self.poll()
            if msg is None:
                continue

            yield msg

            # Reached only when the caller asks for the next record, i.e. after it handled this one
            self.consumer.commit(message=msg, asynchronous=False)

    def close(self):
        """
        description: Leave the consumer group cleanly so its partitions are reassigned at once
        calls: KafkaConsumer.close()
        args: None
        out: None
        """
        self.consumer.close()
