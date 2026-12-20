import io
import subprocess
import sys
import unittest

from logfltrd.proto_schemas import log_pb2, pre_request_pb2
from logfltrd.anomaly_detector import MODEL_FILE, is_default_accept, process_stream, to_request_log
from logfltrd.features import DEFAULT_THRESHOLD, build_pipeline, entries_to_rows
from logfltrd.paths import MODEL_DIR, PROJECT_ROOT
from logfltrd.utilities.model_persistence import ModelPersistence
from logfltrd.utilities.reader import Reader
from logfltrd.utilities.writer import Writer
from tests.test_model import SEED, generate_entries

# These tests check the wiring only. Detection quality is a model problem (see CLAUDE.md, Model status).


class TestProcessStream(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.model = build_pipeline().fit(entries_to_rows(generate_entries(1000, anomaly_rate=0.0, seed=SEED)))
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

    def test_custom_level_widens_the_rule(self):
        self.assertTrue(is_default_accept(self.entry(log_pb2.LOG_LEVEL_ERROR), level=log_pb2.LOG_LEVEL_ERROR))
        self.assertFalse(is_default_accept(self.entry(log_pb2.LOG_LEVEL_WARN), level=log_pb2.LOG_LEVEL_ERROR))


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
        self.assertEqual(request_log.metadata.ip, "10.0.0.7")
        self.assertEqual(request_log.metadata.retry_count, 3)

    def test_carries_the_score(self):
        # anomaly_score is a 32-bit float, so compare approximately
        self.assertAlmostEqual(to_request_log(self.entry, -0.1234).anomaly_score, -0.1234, places=6)

    def test_survives_framing_round_trip(self):
        request_log = to_request_log(self.entry, -0.25)
        stream = io.BytesIO()
        Writer(stream).write(request_log.SerializeToString())
        stream.seek(0)
        self.assertEqual(list(Reader(message_type=pre_request_pb2.RequestLog).read_stream(stream)), [request_log])


class TestForwarding(unittest.TestCase):
    """The real stdin -> stdout loop, run as a subprocess against the saved model."""

    @classmethod
    def setUpClass(cls):
        if not (MODEL_DIR / MODEL_FILE).exists():
            raise unittest.SkipTest(f"no saved model at {MODEL_DIR / MODEL_FILE}; run train_model.py")
        persistence = ModelPersistence(MODEL_DIR)
        cls.model = persistence.load(MODEL_FILE)
        cls.threshold = persistence.load_metadata(MODEL_FILE).get("threshold", DEFAULT_THRESHOLD)

    def run_detector(self, entries):
        stdin = io.BytesIO()
        writer = Writer(stdin)
        for entry in entries:
            writer.write(entry.SerializeToString())
        result = subprocess.run([sys.executable, "-m", "logfltrd.anomaly_detector"], cwd=PROJECT_ROOT,
                                input=stdin.getvalue(), capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        reader = Reader(message_type=pre_request_pb2.RequestLog)
        forwarded = list(reader.read_stream(io.BytesIO(result.stdout), "detector stdout"))
        self.assertEqual(reader.skipped, 0)
        return forwarded

    def test_forwards_exactly_the_flagged_entries_in_order(self):
        entries = generate_entries(200, anomaly_rate=0.3, seed=SEED + 20)
        # Expected verdict built by hand: model flag (score below threshold) or FATAL default-accept
        scored = process_stream(entries, self.model, threshold=-float("inf"))
        expected = [to_request_log(entry, score) for entry, score, _ in scored
                    if score < self.threshold or entry.level >= log_pb2.LOG_LEVEL_FATAL]
        self.assertTrue(any(entry.level >= log_pb2.LOG_LEVEL_FATAL for entry in entries), "no FATAL entry to test the rule")
        self.assertEqual(self.run_detector(entries), expected)

    def test_empty_stdin_forwards_nothing(self):
        self.assertEqual(self.run_detector([]), [])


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
