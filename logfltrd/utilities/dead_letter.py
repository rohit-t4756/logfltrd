import sys
import time

from prometheus_client import Counter

# | Config
DEAD_LETTERS = Counter("logfltrd_dead_letters_total", "Logs set aside in the dead-letter topic", ["stage", "reason"])
# Kafka headers that describe a failure; The record itself is stored unchanged, so it can be put back as it was
STAGE, REASON, DESTINATION = "logfltrd-stage", "logfltrd-reason", "logfltrd-destination"
SOURCE, ATTEMPTS, FAILED_AT = "logfltrd-source", "logfltrd-attempts", "logfltrd-failed-at"

UNDECODABLE = "undecodable"
TOO_LARGE = "too_large"


def read_headers(msg):
    """
    description: Read a message's Kafka headers
    calls: None
    args: msg (confluent_kafka.Message)
    out: dict of str to str; empty if it has none
    """
    return {key: value.decode("utf-8", "replace") for key, value in msg.headers() or [] if value is not None}


# | DeadLetterQueue

class DeadLetterQueue:
    """
    description: Sets aside records a stage can't handle, with the reason, so they aren't lost and don't block the ones behind them
    calls: None
    args: producer (Producer), stage (str, name shown in the headers and metrics)
    out: None
    """

    def __init__(self, producer, stage):
        self.producer = producer
        self.stage = stage

    def send(self, msg, reason, destination=None):
        """
        description: Copy a failed record, unchanged, to the dead-letter topic; Return only once Kafka has it, so the caller can commit the original
        calls:
            read_headers() - see how often it has failed before
            Producer.produce() - write it and wait for the delivery report
        args:
            msg - confluent_kafka.Message, the record as this stage received it
            reason - str, short and from a fixed set, because it's also a metric label
            destination - str or None, key into config.DESTINATIONS if only one destination failed
        out: bool, False if even this topic refused it as too large
        raises: KafkaException if it can't be stored, so the caller never commits the original
        """
        headers = {
            STAGE: self.stage,
            REASON: reason,
            SOURCE: f"{msg.topic()}:{msg.partition()}:{msg.offset()}",
            ATTEMPTS: str(int(read_headers(msg).get(ATTEMPTS, 0)) + 1),
            FAILED_AT: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        if destination is not None:
            headers[DESTINATION] = destination
        stored = self.producer.produce(msg.value(), "dead_letter", key=msg.key(), headers=list(headers.items()))
        if stored:
            DEAD_LETTERS.labels(stage=self.stage, reason=reason).inc()
        print(f"{self.stage}: {'set aside' if stored else 'LOST'} {headers[SOURCE]} ({reason}).", file=sys.stderr)
        return stored
