import io
import subprocess
import sys
import unittest
from contextlib import redirect_stderr

from logfltrd.proto_schemas import log_pb2, pre_request_pb2
from logfltrd.anomaly_detector import decode_log_entry, is_default_accept, parse_args, process_stream, to_request_log
from logfltrd.config import ALWAYS_FORWARD_FATAL
from logfltrd.features import FamiliarityModel, entries_to_rows
from logfltrd.paths import PROJECT_ROOT
from tests.test_model import SEED, generate_entries

# These tests check the wiring only. Detection quality is tested in test_model.py.


class TestProcessStream(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.model = FamiliarityModel().fit(entries_to_rows(generate_entries(1000, anomaly_rate=0.0, seed=SEED)))
        cls.entries = generate_entries(50, anomaly_rate=0.3, seed=SEED + 10)

    def run_stream(self, **kwargs):
        return list(process_stream(iter(self.entries), self.model, **kwargs))

    def test_one_result_per_entry_in_order(self):
        results = self.run_stream()
        self.assertEqual(len(results), len(self.entries))
        for (entry, _, _), original in zip(results, self.entries):
            self.assertIs(entry, original)

    def test_batching_gives_identical_scores(self):
        single = [score for _, score, _ in self.run_stream(batch_size=1)]
        batched = [score for _, score, _ in self.run_stream(batch_size=8)]
        self.assertEqual(single, batched)

    def test_threshold_is_respected(self):
        # FATAL logs are default-accepted whatever the threshold, so only non-FATAL ones follow it
        self.assertFalse(any(flag for entry, _, flag in self.run_stream(threshold=-10.0) if not is_default_accept(entry)))
        self.assertTrue(all(flag for _, _, flag in self.run_stream(threshold=10.0)))

    def test_verdict_matches_score_and_threshold(self):
        for entry, score, flag in self.run_stream(threshold=0.01):
            self.assertEqual(flag, score < 0.01 or entry.level >= log_pb2.LOG_LEVEL_FATAL)

    def test_fatal_is_forwarded_even_when_model_flags_nothing(self):
        fatal = log_pb2.LogEntry(service="payment_gateway", level=log_pb2.LOG_LEVEL_FATAL,
                                 original_message="Kernel panic at 0x7ffd", normalised_message="Kernel panic at [HEX]")
        routine = [entry for entry in self.entries if entry.level < log_pb2.LOG_LEVEL_FATAL][:5]
        stream = routine[:2] + [fatal] + routine[2:]
        results = list(process_stream(iter(stream), self.model, threshold=-10.0))
        plain_scores = [score for _, score, _ in process_stream(iter(stream), self.model, threshold=10.0)]
        for (entry, score, flag), plain in zip(results, plain_scores):
            self.assertEqual(flag, entry is fatal)
            # The score stays the real model score; default-accept only changes the verdict
            self.assertEqual(score, plain)

    def test_fatal_is_left_to_the_model_when_the_rule_is_off(self):
        fatal = log_pb2.LogEntry(level=log_pb2.LOG_LEVEL_FATAL, normalised_message="Kernel panic at [HEX]")
        for forward_fatal in (True, False):
            [(_, _, flag)] = process_stream([fatal], self.model, threshold=-10.0, forward_fatal=forward_fatal)
            self.assertEqual(flag, forward_fatal)

    def test_empty_stream_yields_nothing(self):
        self.assertEqual(list(process_stream(iter([]), self.model)), [])


class TestIsDefaultAccept(unittest.TestCase):
    def entry(self, level):
        return log_pb2.LogEntry(level=level)

    def test_fatal_is_default_accepted(self):
        self.assertTrue(is_default_accept(self.entry(log_pb2.LOG_LEVEL_FATAL)))

    def test_lower_levels_do_not(self):
        for level in (log_pb2.LOG_LEVEL_ERROR, log_pb2.LOG_LEVEL_WARN, log_pb2.LOG_LEVEL_INFO,
                      log_pb2.LOG_LEVEL_DEBUG, log_pb2.LOG_LEVEL_UNSPECIFIED):
            with self.subTest(level=log_pb2.LogLevel.Name(level)):
                self.assertFalse(is_default_accept(self.entry(level)))

    def test_rule_can_be_turned_off(self):
        self.assertFalse(is_default_accept(self.entry(log_pb2.LOG_LEVEL_FATAL), enabled=False))

    def test_custom_level_widens_the_rule(self):
        self.assertTrue(is_default_accept(self.entry(log_pb2.LOG_LEVEL_ERROR), level=log_pb2.LOG_LEVEL_ERROR))
        self.assertFalse(is_default_accept(self.entry(log_pb2.LOG_LEVEL_WARN), level=log_pb2.LOG_LEVEL_ERROR))


class TestParseArgs(unittest.TestCase):
    def test_fatal_rule_can_be_set_from_the_command_line(self):
        self.assertTrue(parse_args(["--forward-fatal"]).forward_fatal)
        self.assertFalse(parse_args(["--no-forward-fatal"]).forward_fatal)

    def test_fatal_rule_defaults_to_the_config(self):
        self.assertEqual(parse_args([]).forward_fatal, ALWAYS_FORWARD_FATAL)


class TestToRequestLog(unittest.TestCase):
    def setUp(self):
        self.entry = log_pb2.LogEntry(service="payment_gateway", level=log_pb2.LOG_LEVEL_FATAL,
                                      trace_id="abc-123", original_message="Kernel panic at 0x7ffd",
                                      normalised_message="Kernel panic at [HEX]")
        self.entry.timestamp.seconds = 1700000000
        self.entry.timestamp.nanos = 500
        self.entry.metadata.ip = "10.0.0.7"
        self.entry.metadata.retry_count = 3

    def test_copies_every_shared_field(self):
        request_log = to_request_log(self.entry, -0.25)
        self.assertEqual(request_log.timestamp, self.entry.timestamp)
        self.assertEqual(request_log.service, "payment_gateway")
        self.assertEqual(request_log.level, log_pb2.LOG_LEVEL_FATAL)
        self.assertEqual(request_log.trace_id, "abc-123")
        self.assertEqual(request_log.original_message, "Kernel panic at 0x7ffd")
        self.assertEqual(request_log.normalised_message, self.entry.normalised_message)
        self.assertNotEqual(request_log.normalised_message, "")
        self.assertEqual(request_log.metadata.ip, "10.0.0.7")
        self.assertEqual(request_log.metadata.retry_count, 3)

    def test_carries_the_score(self):
        # anomaly_score is a 32-bit float, so compare approximately
        self.assertAlmostEqual(to_request_log(self.entry, -0.1234).anomaly_score, -0.1234, places=6)

    def test_survives_kafka_round_trip(self):
        # Kafka carries the raw SerializeToString() bytes, with no length prefix
        request_log = to_request_log(self.entry, -0.25)
        self.assertEqual(pre_request_pb2.RequestLog.FromString(request_log.SerializeToString()), request_log)


class TestDecodeLogEntry(unittest.TestCase):
    def test_decodes_a_serialised_entry(self):
        entry = log_pb2.LogEntry(service="auth_service", level=log_pb2.LOG_LEVEL_FATAL, normalised_message="User [NUM]")
        self.assertEqual(decode_log_entry(entry.SerializeToString()), entry)

    def test_undecodable_record_returns_none(self):
        # 0xFF bytes form an invalid protobuf tag
        with redirect_stderr(io.StringIO()):
            self.assertIsNone(decode_log_entry(b"\xff" * 8))

    def test_empty_record_is_a_default_entry(self):
        self.assertEqual(decode_log_entry(b""), log_pb2.LogEntry())


class TestImport(unittest.TestCase):
    def test_imports_without_train_model_or_pythonpath(self):
        script = (
            "import sys\n"
            "import logfltrd.anomaly_detector\n"
            "assert 'train_model' not in sys.modules, 'detector imports train_model'\n"
        )
        result = subprocess.run([sys.executable, "-c", script], cwd=PROJECT_ROOT,
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
