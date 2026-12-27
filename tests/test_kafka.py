import io
import unittest
from contextlib import redirect_stderr
from unittest import mock

from confluent_kafka import KafkaError, KafkaException

from logfltrd.config import TOPIC
from logfltrd.utilities import consumer as consumer_module
from logfltrd.utilities import producer as producer_module

# These tests swap the confluent_kafka client for a fake, so they need no broker.


# | Fakes

class FakeKafkaProducer:
    def __init__(self, config, delivery_error=None, produce_error=None):
        self.delivery_error = delivery_error
        self.produce_error = produce_error
        self.pending = []
        self.delivered = []

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if self.produce_error is not None:
            raise KafkaException(self.produce_error)
        self.pending.append((topic, key, value, on_delivery))

    def poll(self, timeout):
        return 0

    def flush(self, timeout=None):
        for topic, key, value, on_delivery in self.pending:
            on_delivery(self.delivery_error, None)
            if self.delivery_error is None:
                self.delivered.append((topic, key, value))
        self.pending.clear()
        return 0

    def close(self):
        pass


class FakeMessage:
    def __init__(self, value=b"", error=None, partition=0, offset=0):
        self._value = value
        self._error = error
        self._partition = partition
        self._offset = offset

    def topic(self):
        return TOPIC['log_anomaly_detector']

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def value(self):
        return self._value

    def error(self):
        return self._error


class FakeKafkaConsumer:
    def __init__(self, config):
        self.messages = []
        self.commits = []
        self.subscribed = None
        self.paused = False
        self.seeks = []

    def assignment(self):
        return ["partition"]

    def pause(self, partitions):
        self.paused = True

    def resume(self, partitions):
        self.paused = False

    def seek(self, partition):
        self.seeks.append((partition.partition, partition.offset))

    def subscribe(self, topics):
        self.subscribed = topics

    def poll(self, timeout):
        return self.messages.pop(0) if self.messages else None

    def commit(self, message=None, offsets=None, asynchronous=True):
        # Per-record commits store the value; batch commits store {partition: next offset}
        self.commits.append(message.value() if message is not None else {o.partition: o.offset for o in offsets})

    def close(self):
        pass


# | Producer

class TestProducer(unittest.TestCase):
    def make(self, **fake_kwargs):
        with mock.patch.object(producer_module, "KafkaProducer",
                               lambda config: FakeKafkaProducer(config, **fake_kwargs)):
            return producer_module.Producer()

    def produce(self, producer, value=b"abc"):
        with redirect_stderr(io.StringIO()):
            return producer.produce(value, 'log_normalizer', key=b"k")

    def test_delivered_record_returns_true(self):
        producer = self.make()
        self.assertTrue(self.produce(producer))
        self.assertEqual(producer.producer.delivered, [(TOPIC['log_normalizer'], b"k", b"abc")])

    def test_failed_delivery_raises(self):
        producer = self.make(delivery_error=KafkaError(KafkaError._MSG_TIMED_OUT))
        with self.assertRaises(KafkaException):
            self.produce(producer)

    def test_error_does_not_leak_into_next_call(self):
        producer = self.make(delivery_error=KafkaError(KafkaError._MSG_TIMED_OUT))
        with self.assertRaises(KafkaException):
            self.produce(producer)
        producer.producer.delivery_error = None
        self.assertTrue(self.produce(producer))

    def test_broker_size_rejection_is_skipped(self):
        producer = self.make(delivery_error=KafkaError(KafkaError.MSG_SIZE_TOO_LARGE))
        self.assertFalse(self.produce(producer))

    def test_client_size_rejection_is_skipped(self):
        producer = self.make(produce_error=KafkaError(KafkaError.MSG_SIZE_TOO_LARGE))
        self.assertFalse(self.produce(producer))

    def test_other_client_error_raises(self):
        producer = self.make(produce_error=KafkaError(KafkaError._INVALID_ARG))
        with self.assertRaises(KafkaException):
            self.produce(producer)


# | Consumer

class TestConsumer(unittest.TestCase):
    def make(self, messages):
        with mock.patch.object(consumer_module, "KafkaConsumer", FakeKafkaConsumer):
            consumer = consumer_module.Consumer("test_group")
        consumer.consumer.messages = list(messages)
        return consumer

    def drain(self, consumer, stop_after):
        # Stop once stop_after records have been handled, like a signal would
        seen = []
        with redirect_stderr(io.StringIO()):
            for msg in consumer.consume(['log_generator']):
                seen.append(msg.value())
                if len(seen) == stop_after:
                    consumer.stop()
        return seen

    def test_subscribes_to_mapped_topics(self):
        consumer = self.make([FakeMessage(b"a")])
        self.drain(consumer, stop_after=1)
        self.assertEqual(consumer.consumer.subscribed, [TOPIC['log_generator']])

    def test_commits_each_record_after_it_is_handled(self):
        consumer = self.make([FakeMessage(b"a"), FakeMessage(b"b")])
        self.assertEqual(self.drain(consumer, stop_after=2), [b"a", b"b"])
        self.assertEqual(consumer.consumer.commits, [b"a", b"b"])

    def test_record_is_not_committed_when_handling_fails(self):
        consumer = self.make([FakeMessage(b"a"), FakeMessage(b"b")])
        with self.assertRaises(RuntimeError):
            for msg in consumer.consume(['log_generator']):
                if msg.value() == b"b":
                    raise RuntimeError("handling failed")
        self.assertEqual(consumer.consumer.commits, [b"a"])

    def test_missing_topic_waits_instead_of_crashing(self):
        missing = FakeMessage(error=KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))
        consumer = self.make([missing, missing, FakeMessage(b"a")])
        self.assertEqual(self.drain(consumer, stop_after=1), [b"a"])

    def test_poll_returns_none_for_missing_topic(self):
        consumer = self.make([FakeMessage(error=KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))])
        with redirect_stderr(io.StringIO()):
            self.assertIsNone(consumer.poll())

    def test_batch_commit_does_not_commit_per_record(self):
        # Batch callers poll() and commit() themselves; nothing is committed until they ask
        consumer = self.make([FakeMessage(b"a", offset=4), FakeMessage(b"b", offset=5), FakeMessage(b"c", partition=1, offset=9)])
        consumer.subscribe(['log_anomaly_detector'])
        batch = [consumer.poll() for _ in range(3)]
        self.assertEqual([msg.value() for msg in batch], [b"a", b"b", b"c"])
        self.assertEqual(consumer.consumer.commits, [])
        consumer.commit(batch)
        self.assertEqual(consumer.consumer.commits, [{0: 6, 1: 10}])

    def test_wait_puts_back_records_and_resumes(self):
        consumer = self.make([FakeMessage(b"a", partition=2, offset=7)])
        self.assertTrue(consumer.wait(0.01))
        self.assertEqual(consumer.consumer.seeks, [(2, 7)])
        self.assertFalse(consumer.consumer.paused)

    def test_wait_ends_early_when_stopped(self):
        consumer = self.make([])
        consumer.stop()
        self.assertFalse(consumer.wait(60))

    def test_other_errors_raise(self):
        consumer = self.make([FakeMessage(error=KafkaError(KafkaError._TRANSPORT))])
        with self.assertRaises(KafkaException):
            self.drain(consumer, stop_after=1)


if __name__ == "__main__":
    unittest.main()
