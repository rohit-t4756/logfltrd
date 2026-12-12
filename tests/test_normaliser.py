import unittest

import log_pb2
from normaliser import normalise_message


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


if __name__ == "__main__":
    unittest.main()
