import io
import json
import sys
import threading
import time
import unittest
from contextlib import redirect_stderr
from http.server import BaseHTTPRequestHandler, HTTPServer

from logfltrd.config import DESTINATIONS, parse_headers
from logfltrd.http_handler import batch_messages, decode_request_log, handle_batch, parse_args
from logfltrd.proto_schemas import log_pb2, pre_request_pb2
from logfltrd.utilities.dead_letter import DESTINATION, UNDECODABLE
from logfltrd.utilities.http_shipper import HttpShipper


def make_record(i):
    record = pre_request_pb2.RequestLog(service="auth", level=log_pb2.LOG_LEVEL_ERROR, trace_id=f"t{i}",
                                        original_message=f"failure {i}", normalised_message="failure [NUM]",
                                        anomaly_score=-0.25)
    record.timestamp.FromSeconds(1_700_000_000 + i)
    record.metadata.ip = "10.0.0.1"
    record.metadata.retry_count = i
    return record


class FakeApi:
    """Local HTTP server that records every JSON body and answers with the queued status codes (200 once they run out)."""

    def __init__(self, statuses=()):
        self.bodies = []
        self.statuses = list(statuses)
        api = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                api.bodies.append(json.loads(body))
                status = api.statuses.pop(0) if api.statuses else 200
                self.send_response(status)
                self.end_headers()

            def log_message(self, *args):
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}/anomalies"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class TestDestinations(unittest.TestCase):
    def test_each_destination_has_its_own_group(self):
        # A shared group would split the records between destinations instead of giving each one all of them
        groups = [dest["group"] for dest in DESTINATIONS.values()]
        self.assertEqual(len(groups), len(set(groups)))

    def test_dest_picks_its_url(self):
        for name, dest in DESTINATIONS.items():
            self.assertEqual(parse_args(["--dest", name]).url, dest["url"])

    def test_url_overrides_the_destination(self):
        self.assertEqual(parse_args(["--dest", "storage", "--url", "http://x/y"]).url, "http://x/y")

    def test_unknown_destination_is_rejected(self):
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            parse_args(["--dest", "nope"])


class FakeMessage:
    def __init__(self, value, headers=None):
        self._value = value
        self._headers = headers

    def value(self):
        return self._value

    def headers(self):
        return self._headers


class FakeConsumer:
    """Stands in for Consumer: hands out queued messages, then stops once drained (unless stop_when_drained is False)."""

    def __init__(self, values=(), stop_when_drained=True):
        self.messages = [FakeMessage(v) for v in values]
        self.stop_when_drained = stop_when_drained
        self.running = True

    def poll(self, timeout):
        if self.messages:
            return self.messages.pop(0)
        if self.stop_when_drained:
            self.running = False
        else:
            time.sleep(timeout)
        return None


class TestBatchMessages(unittest.TestCase):
    def test_full_batches_then_remainder(self):
        values = [make_record(i).SerializeToString() for i in range(7)]
        batches = list(batch_messages(FakeConsumer(values), batch_size=3, max_wait=10))
        self.assertEqual([len(b) for b in batches], [3, 3, 1])
        self.assertEqual([m.value() for b in batches for m in b], values)

    def test_empty_stream_yields_nothing(self):
        self.assertEqual(list(batch_messages(FakeConsumer(), batch_size=3)), [])

    def test_partial_batch_released_after_max_wait(self):
        consumer = FakeConsumer([b"x"], stop_when_drained=False)
        batches = batch_messages(consumer, batch_size=100, max_wait=0.05)
        start = time.monotonic()
        self.assertEqual(len(next(batches)), 1)
        self.assertLess(time.monotonic() - start, 1.0)
        consumer.running = False
        self.assertEqual(list(batches), [])

    def test_stop_hands_over_open_batch(self):
        consumer = FakeConsumer([b"a", b"b"])
        batches = list(batch_messages(consumer, batch_size=100, max_wait=10))
        self.assertEqual([[m.value() for m in b] for b in batches], [[b"a", b"b"]])


class TestDecodeRequestLog(unittest.TestCase):
    def test_decodes_a_serialised_record(self):
        record = make_record(3)
        self.assertEqual(decode_request_log(record.SerializeToString()), record)

    def test_undecodable_record_returns_none(self):
        # 0xFF bytes form an invalid protobuf tag
        with redirect_stderr(io.StringIO()):
            self.assertIsNone(decode_request_log(b"\xff" * 8))


class TestPayload(unittest.TestCase):
    def test_original_message_and_ip_are_left_out_by_default(self):
        body = HttpShipper()._to_payload([make_record(2)])
        self.assertNotIn(b"failure 2", body)
        self.assertNotIn(b"10.0.0.1", body)
        anomaly = json.loads(body)["anomalies"][0]
        self.assertEqual(anomaly["normalised_message"], "failure [NUM]")
        self.assertEqual(anomaly["metadata"], {"retry_count": 2})

    def test_record_without_a_masked_message_does_not_leak_the_original(self):
        # Records queued in Kafka before RequestLog had normalised_message
        record = make_record(2)
        record.ClearField("normalised_message")
        self.assertNotIn(b"failure 2", HttpShipper()._to_payload([record]))

    def test_only_storage_gets_raw_logs(self):
        self.assertEqual([name for name, dest in DESTINATIONS.items() if dest["raw"]], ["storage"])

    def test_raw_fields_survive_as_json(self):
        body = json.loads(HttpShipper(raw=True)._to_payload([make_record(2)]))
        anomaly = body["anomalies"][0]
        self.assertEqual(anomaly["service"], "auth")
        self.assertEqual(anomaly["level"], "LOG_LEVEL_ERROR")
        self.assertEqual(anomaly["trace_id"], "t2")
        self.assertEqual(anomaly["original_message"], "failure 2")
        self.assertAlmostEqual(anomaly["anomaly_score"], -0.25)
        self.assertEqual(anomaly["metadata"], {"ip": "10.0.0.1", "retry_count": 2})
        self.assertTrue(anomaly["timestamp"].endswith("Z"))


class TestHttpShipper(unittest.TestCase):
    def setUp(self):
        self.stderr, sys.stderr = sys.stderr, io.StringIO()

    def tearDown(self):
        sys.stderr = self.stderr

    def run_send(self, statuses, **kwargs):
        api = FakeApi(statuses)
        self.addCleanup(api.close)
        shipper = HttpShipper(api.url, timeout=2, backoff=0.01)
        handled = shipper.send([make_record(0), make_record(1)], **kwargs)
        return handled, shipper, api

    def test_success(self):
        handled, shipper, api = self.run_send([])
        self.assertTrue(handled)
        self.assertEqual((shipper.sent, shipper.dropped), (2, 0))
        self.assertEqual(len(api.bodies[0]["anomalies"]), 2)

    def test_retries_until_delivered(self):
        # Server errors, a rate limit and a wrong URL are not the batch's fault, so none of them may lose it
        statuses = [503, 500, 429, 404, 401, 500]
        handled, shipper, api = self.run_send(statuses)
        self.assertTrue(handled)
        self.assertEqual(len(api.bodies), len(statuses) + 1)
        self.assertEqual((shipper.sent, shipper.dropped), (2, 0))

    def test_rejected_batch_is_split_so_only_the_bad_record_is_dropped(self):
        for status in (400, 413, 422):
            with self.subTest(status=status):
                rejected = []
                # The batch of two is rejected, then the first half; the second half is accepted
                handled, shipper, api = self.run_send([status, status], on_reject=lambda record, reason: rejected.append((record.trace_id, reason)))
                self.assertTrue(handled)
                self.assertEqual([len(body["anomalies"]) for body in api.bodies], [2, 1, 1])
                self.assertEqual((shipper.sent, shipper.dropped), (1, 1))
                self.assertEqual(rejected, [("t0", f"rejected_{status}")])

    def test_stop_while_sending_the_second_half_leaves_the_batch_unhandled(self):
        handled, shipper, api = self.run_send([400, 200, 503], wait=lambda seconds: False)
        self.assertFalse(handled)

    def test_stop_while_retrying_leaves_the_batch_unhandled(self):
        handled, shipper, api = self.run_send([503, 503], wait=lambda seconds: False)
        self.assertFalse(handled)
        self.assertEqual(len(api.bodies), 1)
        self.assertEqual((shipper.sent, shipper.dropped), (0, 0))

    def test_unreachable_destination_backs_off_up_to_the_limit(self):
        waits = []

        def wait(seconds):
            waits.append(seconds)
            return len(waits) < 5

        shipper = HttpShipper("http://127.0.0.1:9/anomalies", timeout=0.5, backoff=1, max_backoff=4)
        self.assertFalse(shipper.send([make_record(0)], wait))
        self.assertEqual(waits, [1, 2, 4, 4, 4])
        self.assertEqual(shipper.dropped, 0)


class FakeShipper:
    """Rejects the records whose trace ID is listed."""

    def __init__(self, bad=(), handled=True):
        self.bad, self.handled, self.received = bad, handled, []

    def send(self, records, wait, on_reject):
        self.received += [record.trace_id for record in records]
        for record in records:
            if record.trace_id in self.bad:
                on_reject(record, "rejected_422")
        return self.handled


class FakeDeadLetters:
    def __init__(self):
        self.sent = []

    def send(self, msg, reason, destination=None):
        self.sent.append((msg.value(), reason, destination))


class TestHandleBatch(unittest.TestCase):
    def handle(self, batch, shipper):
        dead_letters = FakeDeadLetters()
        with redirect_stderr(io.StringIO()):
            handled = handle_batch(batch, shipper, dead_letters, "log_service", wait=None)
        return handled, dead_letters.sent

    def test_failed_records_are_set_aside_and_the_rest_delivered(self):
        good, bad, broken = make_record(0).SerializeToString(), make_record(1).SerializeToString(), b"\xff" * 8
        shipper = FakeShipper(bad=["t1"])
        handled, set_aside = self.handle([FakeMessage(broken), FakeMessage(good), FakeMessage(bad)], shipper)
        self.assertTrue(handled)
        self.assertEqual(shipper.received, ["t0", "t1"])
        self.assertEqual(set_aside, [(broken, UNDECODABLE, "log_service"), (bad, "rejected_422", "log_service")])

    def test_replayed_record_goes_only_to_the_destination_that_failed(self):
        batch = [FakeMessage(make_record(i).SerializeToString(), [(DESTINATION, dest)]) for i, dest in enumerate([b"storage", b"log_service"])]
        shipper = FakeShipper()
        self.assertEqual(self.handle(batch, shipper), (True, []))
        self.assertEqual(shipper.received, ["t1"])

    def test_stopping_leaves_the_batch_unhandled(self):
        self.assertFalse(self.handle([FakeMessage(make_record(0).SerializeToString())], FakeShipper(handled=False))[0])


class TestParseHeaders(unittest.TestCase):
    def test_reads_pairs(self):
        self.assertEqual(parse_headers("api-key=abc==, authorization=Basic%20x"), {"api-key": "abc==", "authorization": "Basic x"})
        self.assertEqual(parse_headers(""), {})

    def test_bad_format_does_not_show_the_key(self):
        with self.assertRaises(ValueError) as caught:
            parse_headers("secret")
        self.assertNotIn("secret", str(caught.exception))


if __name__ == '__main__':
    unittest.main()
