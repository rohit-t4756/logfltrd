import io
import unittest
from contextlib import redirect_stderr

from logfltrd.proto_schemas import log_pb2
from logfltrd.normaliser import normalise_message, process_log_entry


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

    def test_email(self):
        self.assertNormalises("Mail sent to jo.smith+x@mail.example.co.uk", "Mail sent to [EMAIL]")

    def test_ipv6(self):
        for address in ("fe80::1ff:fe23:4567:890a", "2001:db8:85a3:0:0:8a2e:370:7334", "::1", "::ffff:10.0.0.1"):
            with self.subTest(address=address):
                self.assertNormalises(f"Connection from {address} closed", "Connection from [ip] closed")

    def test_times_and_code_names_are_not_ipv6(self):
        self.assertNormalises("Done at 12:30:45 in std::vector", "Done at [NUM]:[NUM]:[NUM] in std::vector")

    def test_hardware_address(self):
        self.assertNormalises("Card 00:1B:44:11:3A:B7 is up", "Card [HEX] is up")

    def test_user_name_in_home_folder(self):
        self.assertNormalises("Can't open /home/josmith/app/config: denied", "Can't open /home/[USER]/app/config: denied")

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


class TestProcessLogEntry(unittest.TestCase):
    def process(self, raw):
        with redirect_stderr(io.StringIO()):
            return process_log_entry(raw)

    def test_fills_normalised_message(self):
        entry = log_pb2.LogEntry()
        entry.original_message = "User 4821 logged in successfully from 192.168.1.42"
        out = log_pb2.LogEntry.FromString(self.process(entry.SerializeToString()))
        self.assertEqual(out.normalised_message, "User [NUM] logged in successfully from [ip]")

    def test_keeps_other_fields(self):
        entry = log_pb2.LogEntry()
        entry.service = "auth_service"
        entry.level = log_pb2.LOG_LEVEL_ERROR
        entry.trace_id = "trace-1"
        entry.original_message = "Token refreshed for user 1234"
        entry.metadata.retry_count = 2
        out = log_pb2.LogEntry.FromString(self.process(entry.SerializeToString()))
        self.assertEqual(out.service, "auth_service")
        self.assertEqual(out.level, log_pb2.LOG_LEVEL_ERROR)
        self.assertEqual(out.trace_id, "trace-1")
        self.assertEqual(out.original_message, "Token refreshed for user 1234")
        self.assertEqual(out.metadata.retry_count, 2)

    def test_undecodable_record_returns_none(self):
        # 0xFF bytes form an invalid protobuf tag
        self.assertIsNone(self.process(b"\xff" * 8))

    def test_empty_record_is_not_skipped(self):
        # An all-default LogEntry serialises to b"", which is falsy but still a valid record
        self.assertEqual(self.process(b""), b"")


if __name__ == "__main__":
    unittest.main()
