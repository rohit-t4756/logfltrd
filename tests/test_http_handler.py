import io
import json
import sys
import threading
import time
import unittest
from contextlib import redirect_stderr
from http.server import BaseHTTPRequestHandler, HTTPServer

from logfltrd.config import DESTINATIONS
from logfltrd.http_handler import batch_messages, decode_request_log, parse_args
from logfltrd.proto_schemas import log_pb2, pre_request_pb2
from logfltrd.utilities.http_shipper import HttpShipper


def make_record(i):
    record = pre_request_pb2.RequestLog(service="auth", level=log_pb2.LOG_LEVEL_ERROR, trace_id=f"t{i}",
                                        original_message=f"failure {i}", anomaly_score=-0.25)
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
    def __init__(self, value):
        self._value = value

    def value(self):
        return self._value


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
    def test_fields_survive_as_json(self):
        body = json.loads(HttpShipper._to_payload([make_record(2)]))
        anomaly = body["anomalies"][0]
        self.assertEqual(anomaly["service"], "auth")
        self.assertEqual(anomaly["level"], "LOG_LEVEL_ERROR")
        self.assertEqual(anomaly["trace_id"], "t2")
        self.assertAlmostEqual(anomaly["anomaly_score"], -0.25)
        self.assertEqual(anomaly["metadata"], {"ip": "10.0.0.1", "retry_count": 2})
        self.assertTrue(anomaly["timestamp"].endswith("Z"))


class TestHttpShipper(unittest.TestCase):
    def setUp(self):
        self.stderr, sys.stderr = sys.stderr, io.StringIO()

    def tearDown(self):
        sys.stderr = self.stderr

    def run_send(self, statuses, retries=2):
        api = FakeApi(statuses)
        self.addCleanup(api.close)
        shipper = HttpShipper(api.url, timeout=2, retries=retries, backoff=0.01)
        ok = shipper.send([make_record(0), make_record(1)])
        return ok, shipper, api

    def test_success(self):
        ok, shipper, api = self.run_send([])
        self.assertTrue(ok)
        self.assertEqual((shipper.sent, shipper.dropped), (2, 0))
        self.assertEqual(len(api.bodies[0]["anomalies"]), 2)

    def test_retries_server_errors_then_succeeds(self):
        ok, shipper, api = self.run_send([503, 500])
        self.assertTrue(ok)
        self.assertEqual(len(api.bodies), 3)
        self.assertEqual(shipper.sent, 2)

    def test_drops_after_all_retries_fail(self):
        ok, shipper, api = self.run_send([500, 500, 500])
        self.assertFalse(ok)
        self.assertEqual(len(api.bodies), 3)
        self.assertEqual((shipper.sent, shipper.dropped), (0, 2))

    def test_client_error_is_not_retried(self):
        ok, shipper, api = self.run_send([422])
        self.assertFalse(ok)
        self.assertEqual(len(api.bodies), 1)
        self.assertEqual(shipper.dropped, 2)

    def test_unreachable_api_drops_batch(self):
        shipper = HttpShipper("http://127.0.0.1:9/anomalies", timeout=0.5, retries=1, backoff=0.01)
        self.assertFalse(shipper.send([make_record(0)]))
        self.assertEqual(shipper.dropped, 1)


if __name__ == '__main__':
    unittest.main()
