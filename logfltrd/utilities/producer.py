import sys
from confluent_kafka import Producer as KafkaProducer, KafkaError, KafkaException
from logfltrd.config import KAFKA_CONFIG, TOPIC


class Producer:
    """
    description: Kafka producer that waits for each record's delivery report, so a caller can commit its input offset safely afterwards
    calls: None
    args: None
    out: None
    """

    def __init__(self):
        self.producer = KafkaProducer({**KAFKA_CONFIG, "acks": "all", "enable.idempotence": True})
        # Failed delivery report of the last produce() call, if any
        self.delivery_error = None

    def on_delivery(self, err, msg):
        """
        description: Delivery callback; Store a failure so produce() can raise it after the flush
        calls: None
        args: err (KafkaError or None), msg (confluent_kafka.Message)
        out: None
        """
        if err is not None:
            self.delivery_error = err

    def produce(self, value, topic_key, key=None, headers=None):
        """
        description: Send one record and wait for its delivery report; Skip records the client or broker rejects as too large
        calls:
            KafkaProducer.produce() - queue the record
            KafkaProducer.flush() - wait for the delivery report; runs on_delivery()
        args:
            value - bytes, raw SerializeToString() output (no length prefix)
            topic_key - key into config.TOPIC, e.g. 'log_normalizer'
            key - bytes/str or None; None lets Kafka spread records across partitions
            headers - list of (str, str) or None, Kafka headers stored next to the value
        out: bool, True if delivered, False if skipped as oversized
        raises: KafkaException for any other failure, so the caller never commits the input offset
        """
        self.delivery_error = None
        try:
            self.producer.produce(TOPIC[topic_key], key=key, value=value, headers=headers, on_delivery=self.on_delivery)
        except KafkaException as e:
            # Reason: Client-side size check failed; only this error is safe to skip
            if e.args[0].code() != KafkaError.MSG_SIZE_TOO_LARGE:
                raise
            print(f"Record of {len(value)} bytes exceeds the producer's size limit; skipping it.", file=sys.stderr)
            return False

        # Waiting for the delivery report is what makes committing the input offset afterwards safe
        self.producer.flush()

        if self.delivery_error is not None:
            if self.delivery_error.code() == KafkaError.MSG_SIZE_TOO_LARGE:
                print(f"Record of {len(value)} bytes exceeds the broker's size limit; skipping it.", file=sys.stderr)
                return False
            raise KafkaException(self.delivery_error)
        return True

    def close(self):
        """
        description: Flush anything outstanding and shut the producer down
        calls: KafkaProducer.close()
        args: None
        out: None
        """
        self.producer.close()
