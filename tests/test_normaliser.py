import io
import struct
import unittest
from contextlib import redirect_stderr

from logfltrd.proto_schemas import log_pb2
from logfltrd.normaliser import MAX_RECORD_SIZE, normalise_message, process_stream


class TestNormaliseMessage(unittest.TestCase):
    def assertNormalises(self, original, expected):
        self.assertEqual(normalise_message(original), expected)

    def test_ip(self):
        self.assertNormalises(
            "User 4821 logged in successfully from 192.168.1.42",
            "User [NUM] logged in successfully from [ip]",
        )

    def test_invalid_ip_falls_through_to_digits(self):
        self.assertNormalises("Connect to 10.0.0.256", "Connect to [NUM].[NUM].[NUM].[NUM]")

    def test_payload_swallows_rest_of_line(self):
        self.assertNormalises(
            "SQL Injection attempt detected in payload: ' OR 1=1--",
            "SQL Injection attempt detected in payload: [PAYLOAD]",
        )

    def test_uuid(self):
        self.assertNormalises(
            "Trace 3f2b9c1e-7a4d-4e2b-9c1e-0a1b2c3d4e5f aborted",
            "Trace [UUID] aborted",
        )

    def test_prefixed_hex(self):
        self.assertNormalises("Segfault at 0x7ffd1F4A", "Segfault at [HEX]")

    def test_bare_hex_run(self):
        self.assertNormalises("Commit a3f9c2e1b7 deployed", "Commit [HEX] deployed")

    def test_plain_words_untouched(self):
        # All-letter hex-alphabet words must not be masked
        self.assertNormalises("Cache was accessed and defaced", "Cache was accessed and defaced")

    def test_digits_inside_identifiers(self):
        self.assertNormalises(
            "Cache miss for key user_profile_1234", "Cache miss for key user_profile_[NUM]"
        )
        self.assertNormalises("Payment processed for transaction tx_55123",
                              "Payment processed for transaction tx_[NUM]")

    def test_same_template_collapses(self):
        a = normalise_message("Database health check OK. Latency: 12ms")
        b = normalise_message("Database health check OK. Latency: 487ms")
        self.assertEqual(a, b)


class TestLogLevelOrdering(unittest.TestCase):
    def test_levels_are_in_severity_order(self):
        levels = [
            log_pb2.LOG_LEVEL_UNSPECIFIED,
            log_pb2.LOG_LEVEL_DEBUG,
            log_pb2.LOG_LEVEL_INFO,
            log_pb2.LOG_LEVEL_WARN,
            log_pb2.LOG_LEVEL_ERROR,
            log_pb2.LOG_LEVEL_FATAL,
        ]
        self.assertEqual(levels, sorted(levels))


def frame(payload):
    return struct.pack('>I', len(payload)) + payload


def make_record(message):
    entry = log_pb2.LogEntry()
    entry.original_message = message
    return frame(entry.SerializeToString())


def read_records(data):
    records, offset = [], 0
    while offset < len(data):
        (size,) = struct.unpack('>I', data[offset:offset + 4])
        entry = log_pb2.LogEntry()
        entry.ParseFromString(data[offset + 4:offset + 4 + size])
        records.append(entry)
        offset += 4 + size
    return records


class TestProcessStreamPartialInput(unittest.TestCase):
    def run_stream(self, data):
        output = io.BytesIO()
        with redirect_stderr(io.StringIO()):
            process_stream(io.BytesIO(data), output, live=False, verbose=False)
        return read_records(output.getvalue())

    def test_complete_stream(self):
        records = self.run_stream(make_record("User 1") + make_record("User 2"))
        self.assertEqual([r.normalised_message for r in records], ["User [NUM]", "User [NUM]"])

    def test_empty_stream(self):
        self.assertEqual(self.run_stream(b""), [])

    def test_truncated_length_prefix_keeps_earlier_records(self):
        records = self.run_stream(make_record("User 1") + b"\x00\x00")
        self.assertEqual(len(records), 1)

    def test_truncated_payload_keeps_earlier_records(self):
        cut = make_record("User 2")[:-3]
        records = self.run_stream(make_record("User 1") + cut)
        self.assertEqual(len(records), 1)

    def test_oversized_length_prefix_stops(self):
        corrupt = struct.pack('>I', MAX_RECORD_SIZE + 1) + b"garbage"
        records = self.run_stream(make_record("User 1") + corrupt + make_record("User 3"))
        self.assertEqual(len(records), 1)

    def test_undecodable_record_is_skipped(self):
        # 0xFF bytes form an invalid protobuf tag, but the frame length is valid
        records = self.run_stream(make_record("User 1") + frame(b"\xff" * 8) + make_record("User 3"))
        self.assertEqual(len(records), 2)


if __name__ == "__main__":
    unittest.main()
