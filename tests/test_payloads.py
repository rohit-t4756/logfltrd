import io
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

from fastapi.testclient import TestClient
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest, ExportLogsServiceResponse

from logfltrd.config import DESTINATIONS
from logfltrd.http_handler import DryRunShipper
from logfltrd.proto_schemas import log_pb2
from logfltrd.utilities.http_shipper import HttpShipper
from logfltrd.utilities.payloads import FORMATS, OtlpFormat
from scripts import fake_log_service
from tests.test_http_handler import make_record

UUID = "3f2b9c1e-7a4d-4e2b-9c1e-0a1b2c3d4e5f"


def encode(*records, raw=False):
    return ExportLogsServiceRequest.FromString(OtlpFormat().encode(records, raw))


def attributes(target):
    return {item.key: getattr(item.value, item.value.WhichOneof("value")) for item in target.attributes}


class TestOtlpFormat(unittest.TestCase):
    def one(self, record, raw=False):
        return encode(record, raw=raw).resource_logs[0].scope_logs[0].log_records[0]

    def test_fields_land_where_otlp_expects_them(self):
        record = make_record(2)
        record.trace_id = UUID
        log = self.one(record)
        self.assertEqual(log.time_unix_nano, 1_700_000_002 * 10**9)
        self.assertGreater(log.observed_time_unix_nano, log.time_unix_nano)
        self.assertEqual((log.severity_text, log.severity_number), ("ERROR", 17))
        self.assertEqual(log.body.string_value, "failure [NUM]")
        self.assertEqual(log.trace_id.hex(), UUID.replace("-", ""))
        self.assertEqual(attributes(log), {"logfltrd.anomaly_score": -0.25, "logfltrd.retry_count": 2})

    def test_severity_numbers_follow_the_standard(self):
        expected = {"DEBUG": 5, "INFO": 9, "WARN": 13, "ERROR": 17, "FATAL": 21, "UNSPECIFIED": 0}
        for name, number in expected.items():
            record = make_record(0)
            record.level = log_pb2.LogLevel.Value(f"LOG_LEVEL_{name}")
            self.assertEqual(self.one(record).severity_number, number, name)

    def test_other_trace_ids_are_kept_as_text(self):
        # Neither hex, nor hex of the wrong length
        for trace_id in ("t2", "abcd"):
            record = make_record(2)
            record.trace_id = trace_id
            log = self.one(record)
            self.assertEqual(log.trace_id, b"")
            self.assertEqual(attributes(log)["logfltrd.trace_id"], trace_id)

    def test_original_message_and_ip_are_left_out_unless_raw(self):
        body = OtlpFormat().encode([make_record(2)], raw=False)
        self.assertNotIn(b"failure 2", body)
        self.assertNotIn(b"10.0.0.1", body)
        log = self.one(make_record(2), raw=True)
        self.assertEqual(log.body.string_value, "failure 2")
        self.assertEqual(attributes(log)["client.address"], "10.0.0.1")

    def test_record_without_a_masked_message_does_not_leak_the_original(self):
        record = make_record(2)
        record.ClearField("normalised_message")
        self.assertNotIn(b"failure 2", OtlpFormat().encode([record], raw=False))

    def test_records_are_grouped_by_service(self):
        records = [make_record(i) for i in range(3)]
        records[1].service = "billing"
        records[2].service = ""
        groups = {attributes(group.resource)["service.name"]: len(group.scope_logs[0].log_records) for group in encode(records[0], *records).resource_logs}
        self.assertEqual(groups, {"auth": 2, "billing": 1, "unknown_service": 1})

    def test_refused_reads_partial_success(self):
        response = ExportLogsServiceResponse()
        self.assertEqual(OtlpFormat().refused(response.SerializeToString()), 0)
        response.partial_success.rejected_log_records = 3
        self.assertEqual(OtlpFormat().refused(response.SerializeToString()), 3)
        self.assertEqual(OtlpFormat().refused(b"\xff\xffnot protobuf"), 0)


class TestDestinationFormats(unittest.TestCase):
    def test_every_destination_names_a_known_format(self):
        for dest in DESTINATIONS.values():
            self.assertIn(dest["format"], FORMATS)
        self.assertEqual(DESTINATIONS["log_service"]["format"], "otlp")

    def test_headers_are_sent_and_cannot_change_the_content_type(self):
        shipper = HttpShipper(payload_format="otlp", headers={"api-key": "abc"})
        self.assertEqual(shipper.headers, {"api-key": "abc", "Content-Type": "application/x-protobuf"})

    def test_partly_refused_batch_is_not_sent_again(self):
        shipper = HttpShipper(payload_format="otlp")
        with mock.patch.object(shipper, "post", return_value=1) as post, redirect_stderr(io.StringIO()):
            self.assertTrue(shipper.send([make_record(0), make_record(1)]))
        self.assertEqual(post.call_count, 1)
        self.assertEqual((shipper.sent, shipper.dropped), (1, 1))

    def test_dry_run_prints_readable_json(self):
        for name in FORMATS:
            out = io.StringIO()
            with redirect_stdout(out):
                DryRunShipper(payload_format=name).send([make_record(0)])
            self.assertIn("failure [NUM]", out.getvalue())


class TestFakeLogService(unittest.TestCase):
    def test_accepts_what_the_shipper_sends(self):
        client = TestClient(fake_log_service.app)
        before = client.get("/stats").json()["logs"]
        shipper = HttpShipper(payload_format="otlp")
        response = client.post("/v1/logs", content=shipper._to_payload([make_record(0), make_record(1)]), headers=shipper.headers)
        self.assertEqual((response.status_code, shipper.format.refused(response.content)), (200, 0))
        self.assertEqual(client.get("/stats").json()["logs"] - before, 2)

    def test_rejects_a_body_it_cannot_decode(self):
        self.assertEqual(TestClient(fake_log_service.app).post("/v1/logs", content=b"\xff" * 8).status_code, 400)


if __name__ == '__main__':
    unittest.main()
