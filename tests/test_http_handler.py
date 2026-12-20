import io
import json
import subprocess
import sys
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from queue import Queue

from logfltrd.http_handler import END_OF_STREAM, batch_queue, pump
from logfltrd.paths import PROJECT_ROOT
from logfltrd.proto_schemas import log_pb2, pre_request_pb2
from logfltrd.utilities.http_shipper import HttpShipper
from logfltrd.utilities.writer import Writer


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


def fill_queue(records):
    queue = Queue()
    pump(iter(records), queue)
    return queue


class TestBatchQueue(unittest.TestCase):
    def test_full_batches_then_remainder(self):
        records = [make_record(i) for i in range(7)]
        batches = list(batch_queue(fill_queue(records), batch_size=3, max_wait=10))
        self.assertEqual([len(b) for b in batches], [3, 3, 1])
        self.assertEqual([r for b in batches for r in b], records)

    def test_empty_stream_yields_nothing(self):
        self.assertEqual(list(batch_queue(fill_queue([]), batch_size=3)), [])

    def test_partial_batch_released_after_max_wait(self):
        queue = Queue()
        queue.put(make_record(0))
        batches = batch_queue(queue, batch_size=100, max_wait=0.05)
        start = time.monotonic()
        self.assertEqual(len(next(batches)), 1)
        self.assertLess(time.monotonic() - start, 1.0)
        queue.put(END_OF_STREAM)
        self.assertEqual(list(batches), [])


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


class TestCli(unittest.TestCase):
    def framed(self, records):
        buffer = io.BytesIO()
        writer = Writer(buffer)
        for record in records:
            writer.write(record.SerializeToString())
        return buffer.getvalue()

    def test_pipe_posts_every_record(self):
        api = FakeApi()
        self.addCleanup(api.close)
        records = [make_record(i) for i in range(5)]
        result = subprocess.run([sys.executable, "-m", "logfltrd.http_handler", "--url", api.url, "--batch-size", "2"],
                                input=self.framed(records), capture_output=True, cwd=PROJECT_ROOT, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        self.assertEqual([len(b["anomalies"]) for b in api.bodies], [2, 2, 1])
        self.assertIn(b"5 sent, 0 dropped", result.stderr)

    def test_dry_run_prints_batches(self):
        result = subprocess.run([sys.executable, "-m", "logfltrd.http_handler", "--dry-run", "--batch-size", "10"],
                                input=self.framed([make_record(0), make_record(1)]), capture_output=True,
                                cwd=PROJECT_ROOT, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        lines = result.stdout.decode().splitlines()
        self.assertEqual(len(lines), 1)
        self.assertEqual(len(json.loads(lines[0])["anomalies"]), 2)


if __name__ == '__main__':
    unittest.main()
