import argparse
import os
import signal
import sys

from logfltrd.config import TOPIC
from logfltrd.utilities.consumer import Consumer
from logfltrd.utilities.dead_letter import ATTEMPTS, DESTINATION, FAILED_AT, REASON, SOURCE, STAGE, read_headers
from logfltrd.utilities.producer import Producer


def describe(msg):
    """
    description: One line about a dead letter; Leaves out the log itself, because it may hold private data
    calls: read_headers() - read why it failed
    args: msg (confluent_kafka.Message from the dead-letter topic)
    out: str
    """
    headers = read_headers(msg)
    return "  ".join([headers.get(FAILED_AT, "?"), headers.get(STAGE, "?"), headers.get(REASON, "?"), f"to={headers.get(DESTINATION, '-')}",
                      f"attempts={headers.get(ATTEMPTS, '?')}", f"from={headers.get(SOURCE, '?')}", f"{len(msg.value())} bytes"])


def replay(msg, producer):
    """
    description: Put a dead letter back on the topic it came from; Keep its destination, so only the one that failed gets it again
    calls:
        read_headers() - find where it came from
        Producer.produce() - write it and wait for the delivery report
    args: msg (confluent_kafka.Message from the dead-letter topic), producer (Producer)
    out: bool, False if it doesn't say where it came from, or Kafka refused it as too large
    """
    headers = read_headers(msg)
    topic_keys = {topic: key for key, topic in TOPIC.items() if key != "dead_letter"}
    topic_key = topic_keys.get(headers.get(SOURCE, "").split(":")[0])
    if topic_key is None:
        return False
    kept = [(key, headers[key]) for key in (ATTEMPTS, DESTINATION) if key in headers]
    return producer.produce(msg.value(), topic_key, key=msg.key(), headers=kept)


if __name__ == "__main__":
    """
    description: List the dead letters that haven't been replayed, or put them back once their cause is fixed; Stops at the end of the topic
    calls:
        Consumer.backlog() - read what was waiting when this started
        describe() - print one dead letter
        replay() - put one back
    args: CLI arguments
    out: None
    """

    # | | | Initialise
    parser = argparse.ArgumentParser(description="Look at the logs that couldn't be processed or delivered, or try them again.")
    parser.add_argument("action", choices=["list", "replay"], help="list changes nothing; replay puts each log back where it failed")
    args = parser.parse_args()
    c = Consumer(os.getenv("DEAD_LETTER_GROUP", "dead_letter_group"))
    p = Producer()
    signal.signal(signal.SIGINT, c.stop)
    signal.signal(signal.SIGTERM, c.stop)

    # | | | Operation
    seen = replayed = 0
    try:
        for msg in c.backlog("dead_letter", commit=args.action == "replay"):
            seen += 1
            print(describe(msg))
            if args.action == "replay":
                if replay(msg, p):
                    replayed += 1
                else:
                    print("  Can't be replayed; skipping it.", file=sys.stderr)
    finally:
        c.close()
        p.close()
    print(f"{seen} waiting." if args.action == "list" else f"{replayed} of {seen} replayed.")
