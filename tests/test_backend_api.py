import json
import os
import unittest
from unittest import mock

from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from backend import main
from logfltrd.proto_schemas import log_pb2, pre_request_pb2
from logfltrd.utilities.http_shipper import HttpShipper

# These tests swap DBPersistence for a fake, so they need no database.

TIMESTAMP = "2026-12-27T10:00:00Z"


class FakeDB:
    """Stands in for DBPersistence: keeps every saved batch, or raises the queued error."""

    def __init__(self, dsn):
        self.dsn = dsn
        self.batches = []
        self.error = None
        self.state = "new"

    def open(self):
        self.state = "open"

    def close(self):
        self.state = "closed"

    def save_batch(self, batch):
        if self.error is not None:
            raise self.error
        self.batches.append(batch)


class ApiTestCase(unittest.TestCase):
    def setUp(self):
        for patcher in (mock.patch.object(main, "DBPersistence", FakeDB),
                        mock.patch.dict(os.environ, {"DATABASE_URL": "postgresql://fake"})):
            patcher.start()
            self.addCleanup(patcher.stop)
        # Entering the client runs the app's lifespan; server errors come back as a 500, as they would over HTTP
        client = TestClient(main.backend, raise_server_exceptions=False)
        self.client = client.__enter__()
        self.addCleanup(client.__exit__, None, None, None)
        self.db = main.backend.state.db

    def post(self, *anomalies):
        return self.client.post("/anomalies", json={"anomalies": list(anomalies)})


class TestLifespan(unittest.TestCase):
    def test_opens_the_database_at_startup_and_closes_it_at_shutdown(self):
        with mock.patch.object(main, "DBPersistence", FakeDB), \
                mock.patch.dict(os.environ, {"DATABASE_URL": "postgresql://fake"}):
            with TestClient(main.backend):
                db = main.backend.state.db
                self.assertEqual((db.dsn, db.state), ("postgresql://fake", "open"))
            self.assertEqual(db.state, "closed")


class TestHealth(ApiTestCase):
    def test_health_is_ok(self):
        response = self.client.get("/health")
        self.assertEqual((response.status_code, response.json()), (200, {"status": "ok"}))


class TestPersistAnomalies(ApiTestCase):
    def test_saves_the_batch_and_returns_its_size(self):
        response = self.post({"timestamp": TIMESTAMP, "service": "auth", "level": "LOG_LEVEL_ERROR"},
                             {"timestamp": TIMESTAMP, "service": "db"})
        self.assertEqual((response.status_code, response.json()), (200, {"saved": 2}))
        self.assertEqual(len(self.db.batches), 1)
        self.assertEqual([a["service"] for a in self.db.batches[0]], ["auth", "db"])

    def test_missing_fields_get_defaults(self):
        # The shipper leaves out every zero and empty value
        self.assertEqual(self.post({"timestamp": TIMESTAMP}).status_code, 200)
        saved = self.db.batches[0][0]
        del saved["timestamp"]
        self.assertEqual(saved, {"service": "", "level": "LOG_LEVEL_UNSPECIFIED", "trace_id": "", "original_message": "",
                                 "anomaly_score": 0.0, "metadata": {"ip": "", "retry_count": 0}})

    def test_accepts_what_the_storage_shipper_sends(self):
        record = pre_request_pb2.RequestLog(service="auth", level=log_pb2.LOG_LEVEL_FATAL, trace_id="t1",
                                            original_message="failure 1", normalised_message="failure [NUM]",
                                            anomaly_score=-0.25)
        record.timestamp.GetCurrentTime()
        record.metadata.ip = "10.0.0.1"
        response = self.client.post("/anomalies", content=HttpShipper(raw=True)._to_payload([record]),
                                    headers={"Content-Type": "application/json"})
        self.assertEqual(response.status_code, 200)
        saved = self.db.batches[0][0]
        self.assertEqual((saved["original_message"], saved["level"], saved["metadata"]["ip"]),
                         ("failure 1", "LOG_LEVEL_FATAL", "10.0.0.1"))

    def test_strips_nul_characters_from_the_ip(self):
        self.post({"timestamp": TIMESTAMP, "metadata": {"ip": "10.0\x00.0.1"}})
        self.assertEqual(self.db.batches[0][0]["metadata"]["ip"], "10.0.0.1")

    def test_invalid_input_gets_a_422_and_saves_nothing(self):
        # The shipper drops a batch on 422, but would retry any other error forever
        good = {"timestamp": TIMESTAMP}
        bodies = {
            "unknown level": {"anomalies": [good, {**good, "level": "NOPE"}]},
            "level as a number": {"anomalies": [{**good, "level": 4}]},
            "missing timestamp": {"anomalies": [{"service": "auth"}]},
            "timestamp without a timezone": {"anomalies": [{"timestamp": "2026-12-27T10:00:00"}]},
            "missing anomalies": {},
        }
        for name, body in bodies.items():
            with self.subTest(name):
                self.assertEqual(self.client.post("/anomalies", json=body).status_code, 422)
        self.assertEqual(self.db.batches, [])

    def test_database_error_is_a_500_so_the_shipper_retries(self):
        self.db.error = RuntimeError("database is down")
        self.assertEqual(self.post({"timestamp": TIMESTAMP}).status_code, 500)


class TestMetrics(ApiTestCase):
    def rows_saved(self):
        return REGISTRY.get_sample_value("backend_rows_saved_total")

    def test_counts_saved_rows_only(self):
        before = self.rows_saved()
        self.post({"timestamp": TIMESTAMP}, {"timestamp": TIMESTAMP})
        self.post()
        self.db.error = RuntimeError("database is down")
        self.post({"timestamp": TIMESTAMP})
        self.assertEqual(self.rows_saved() - before, 2)

    def test_metrics_page_is_served(self):
        self.assertIn("backend_rows_saved_total", self.client.get("/metrics/").text)


if __name__ == "__main__":
    unittest.main()
