import sys
import time
from typing import Iterator
from confluent_kafka import Consumer as KafkaConsumer, KafkaError, KafkaException, Message, TopicPartition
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

    def commit(self, messages: list[Message]):
        """
        description: Commit exactly these records; For callers that handle records in batches
        calls: KafkaConsumer.commit()
        args: messages - every record of the handled batch
        out: None
        """
        # Next offset to read per partition, i.e. one past the last handled record
        offsets = {}
        for msg in messages:
            partition = (msg.topic(), msg.partition())
            offsets[partition] = max(offsets.get(partition, 0), msg.offset() + 1)
        self.consumer.commit(offsets=[TopicPartition(*partition, offset) for partition, offset in offsets.items()],
                             asynchronous=False)

    def wait(self, seconds: float) -> bool:
        """
        description: Wait without fetching new records, for a caller that can't deliver the batch in hand yet; Keeps polling, because Kafka removes a consumer that stops polling for 5 minutes
        calls:
            KafkaConsumer.pause() / resume() - stop and restart fetching
            poll() - stay in the group
            KafkaConsumer.seek() - put back a record that arrived anyway
        args: seconds - float, how long to wait; cut short by stop()
        out: bool, False if stop() was called
        """
        deadline = time.monotonic() + seconds
        while self.running and (remaining := deadline - time.monotonic()) > 0:
            # Paused on every pass, since a rebalance can hand over new partitions while waiting
            self.consumer.pause(self.consumer.assignment())
            msg = self.poll(min(0.5, remaining))
            if msg is not None:
                # Precaution: Fetched from a partition assigned during this poll; rewind so it is read again later
                self.consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
        self.consumer.resume(self.consumer.assignment())
        return self.running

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

    def backlog(self, topic_key: str, commit: bool = True) -> Iterator[Message]:
        """
        description: Yield the records that were waiting in a topic when this was called, then stop; Later ones are left for the next call
        calls:
            KafkaConsumer.committed() / get_watermark_offsets() - find where to start and end
            KafkaConsumer.assign() - read every partition, without joining the group
            poll() - fetch the next record
        args:
            topic_key - key into config.TOPIC
            commit - bool, commit each record when the caller asks for the next; False only looks
        out: generator of confluent_kafka.Message
        """
        topic = TOPIC[topic_key]
        partitions = self.consumer.list_topics(topic, timeout=10).topics[topic].partitions
        if not partitions:
            return
        starts, ends = [], {}
        for committed in self.consumer.committed([TopicPartition(topic, partition) for partition in partitions], timeout=10):
            low, high = self.consumer.get_watermark_offsets(committed, timeout=10)
            # A partition with nothing committed yet has a negative offset
            start = max(committed.offset, low)
            if start < high:
                starts.append(TopicPartition(topic, committed.partition, start))
                ends[committed.partition] = high
        if starts:
            self.consumer.assign(starts)

        while self.running and ends:
            msg = self.poll()
            if msg is None or msg.partition() not in ends:
                continue
            if msg.offset() < ends[msg.partition()]:
                yield msg
                if commit:
                    self.consumer.commit(message=msg, asynchronous=False)
            if msg.offset() + 1 >= ends[msg.partition()]:
                del ends[msg.partition()]

    def close(self):
        """
        description: Leave the consumer group cleanly so its partitions are reassigned at once
        calls: KafkaConsumer.close()
        args: None
        out: None
        """
        self.consumer.close()
