import io
import unittest
from contextlib import redirect_stderr

from logfltrd.config import TOPIC
from logfltrd.dead_letters import describe, replay
from logfltrd.utilities.dead_letter import ATTEMPTS, DESTINATION, REASON, SOURCE, STAGE, DeadLetterQueue, read_headers


class FakeMessage:
    def __init__(self, value=b"secret", headers=None, topic=TOPIC["log_anomaly_detector"]):
        self._value, self._headers, self._topic = value, headers, topic

    def value(self):
        return self._value

    def key(self):
        return b"key"

    def headers(self):
        return self._headers

    def topic(self):
        return self._topic

    def partition(self):
        return 1

    def offset(self):
        return 7


class FakeProducer:
    def __init__(self, delivers=True):
        self.delivers, self.sent = delivers, []

    def produce(self, value, topic_key, key=None, headers=None):
        # Kafka hands header values back as bytes
        self.sent.append((topic_key, FakeMessage(value, [(name, text.encode()) for name, text in headers], TOPIC[topic_key])))
        return self.delivers


class TestDeadLetterQueue(unittest.TestCase):
    def fail(self, msg, producer=None, **kwargs):
        producer = producer or FakeProducer()
        with redirect_stderr(io.StringIO()):
            stored = DeadLetterQueue(producer, "stage").send(msg, "reason", **kwargs)
        return stored, producer.sent[0]

    def test_record_is_stored_unchanged_with_the_reason(self):
        stored, (topic_key, letter) = self.fail(FakeMessage(), destination="storage")
        self.assertTrue(stored)
        self.assertEqual((topic_key, letter.value()), ("dead_letter", b"secret"))
        headers = read_headers(letter)
        self.assertEqual({key: headers[key] for key in (STAGE, REASON, DESTINATION, SOURCE, ATTEMPTS)},
                         {STAGE: "stage", REASON: "reason", DESTINATION: "storage", SOURCE: "logs.anomalous:1:7", ATTEMPTS: "1"})

    def test_reports_a_record_kafka_refused(self):
        self.assertFalse(self.fail(FakeMessage(), FakeProducer(delivers=False))[0])

    def test_replay_returns_it_to_its_topic_and_a_second_failure_is_counted(self):
        _, (_, letter) = self.fail(FakeMessage(), destination="storage")
        producer = FakeProducer()
        self.assertTrue(replay(letter, producer))
        topic_key, replayed = producer.sent[0]
        self.assertEqual((topic_key, replayed.value()), ("log_anomaly_detector", b"secret"))
        self.assertEqual(read_headers(replayed), {ATTEMPTS: "1", DESTINATION: "storage"})
        _, (_, again) = self.fail(replayed)
        self.assertEqual(read_headers(again)[ATTEMPTS], "2")

    def test_record_without_a_known_source_is_not_replayed(self):
        # The last one would put it straight back in the dead-letter topic
        for headers in (None, [(SOURCE, b"other.topic:0:1")], [(SOURCE, b"logs.failed:0:1")]):
            producer = FakeProducer()
            self.assertFalse(replay(FakeMessage(headers=headers), producer))
            self.assertEqual(producer.sent, [])

    def test_description_does_not_show_the_log(self):
        _, (_, letter) = self.fail(FakeMessage())
        self.assertIn("logs.anomalous:1:7", describe(letter))
        self.assertNotIn("secret", describe(letter))


if __name__ == '__main__':
    unittest.main()
