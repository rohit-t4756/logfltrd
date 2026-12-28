import io
import json
import os
import random
import struct
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

import numpy as np
from sklearn.exceptions import NotFittedError
from sklearn.metrics import roc_auc_score

from logfltrd import log_generator
from logfltrd.proto_schemas import log_pb2
from logfltrd.features import DEFAULT_THRESHOLD, FamiliarityModel, entries_to_rows, message_words, score_rows
from logfltrd.normaliser import MAX_RECORD_SIZE, normalise_message
from logfltrd.paths import DATA_DIR, PROJECT_ROOT
from logfltrd.utilities.model_persistence import ModelPersistence
from logfltrd.utilities.reader import Reader
from train_model import Trainer, is_known_anomaly, read_known_bad

SEED = 7
INFO, WARN, ERROR, FATAL = log_pb2.LOG_LEVEL_INFO, log_pb2.LOG_LEVEL_WARN, log_pb2.LOG_LEVEL_ERROR, log_pb2.LOG_LEVEL_FATAL
UNSEEN_CRASHES = [
    "Kernel panic: segfault in module ext4",
    "Disk quota exhausted on volume [NUM]",
    "Certificate chain validation failed for upstream gateway",
]


# | Helpers

def make_entry(message, level_name="INFO", retry_count=0):
    """
    description: Build one LogEntry with its normalised message filled in
    calls: normalise_message() - mask volatile values like the normaliser stage does
    args: message (str), level_name (str), retry_count (int)
    out: log_pb2.LogEntry
    """
    entry = log_pb2.LogEntry()
    entry.original_message = message
    entry.normalised_message = normalise_message(message)
    entry.level = log_generator.LEVEL_NAME_TO_ENUM[level_name]
    entry.metadata.retry_count = retry_count
    return entry


def generate_entries(count, anomaly_rate, seed):
    """
    description: Generate normalised entries with the real generator, using a fixed seed
    calls: generate_log() - produce one serialised log
    args: count (int), anomaly_rate (float), seed (int)
    out: list of log_pb2.LogEntry
    """
    random.seed(seed)
    previous_rate = log_generator.ANOMALY_PROBABILITY
    log_generator.ANOMALY_PROBABILITY = anomaly_rate
    try:
        entries = []
        for _ in range(count):
            entry = log_pb2.LogEntry()
            entry.ParseFromString(log_generator.generate_log())
            entry.normalised_message = normalise_message(entry.original_message)
            entries.append(entry)
        return entries
    finally:
        log_generator.ANOMALY_PROBABILITY = previous_rate


def anomaly_examples():
    """
    description: One filled-in message per anomaly template, keyed by the template
    calls: generate_template_values() - random values for the {placeholders}
    args: None
    out: dict of template -> log_pb2.LogEntry
    """
    random.seed(SEED)
    examples = {}
    for template, _, level in log_generator.ANOMALY_TEMPLATES:
        message = template.format(**log_generator.generate_template_values())
        examples[template] = make_entry(message, level, retry_count=1)
    return examples


def frame(payload):
    return struct.pack('>I', len(payload)) + payload


def write_dump(directory, filename, data):
    Path(directory, filename).write_bytes(data)


class FakeReader:
    """Stands in for Reader; records which files were asked for."""
    def __init__(self, files):
        self.files = files
        self.requested = []

    def read(self, filename):
        self.requested.append(filename)
        return iter(self.files[filename])


class FakePersistence:
    """Stands in for ModelPersistence; records save calls."""
    def __init__(self):
        self.saved = []

    def save(self, model, filename, metadata):
        self.saved.append((model, filename, metadata))


def trained_trainer(baseline_entries):
    reader = FakeReader({"baseline.bin": baseline_entries})
    trainer = Trainer(reader, FakePersistence())
    with redirect_stdout(io.StringIO()):
        trainer.fit("baseline.bin")
    return trainer


# | A. Reader

class TestReader(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.reader = Reader(self.tmp.name)
        self.records = [make_entry(f"User {i} logged in").SerializeToString() for i in range(3)]

    def tearDown(self):
        self.tmp.cleanup()

    def read(self, data):
        write_dump(self.tmp.name, "dump.bin", data)
        with redirect_stderr(io.StringIO()):
            return list(self.reader.read("dump.bin"))

    def test_clean_file_yields_every_record(self):
        entries = self.read(b"".join(frame(r) for r in self.records))
        self.assertEqual([e.original_message for e in entries],
                         ["User 0 logged in", "User 1 logged in", "User 2 logged in"])

    def test_empty_file_yields_nothing(self):
        self.assertEqual(self.read(b""), [])

    def test_truncated_size_prefix_keeps_earlier_records(self):
        self.assertEqual(len(self.read(frame(self.records[0]) + b"\x00\x00")), 1)

    def test_truncated_payload_keeps_earlier_records(self):
        self.assertEqual(len(self.read(frame(self.records[0]) + frame(self.records[1])[:-3])), 1)

    def test_oversized_size_stops_reading(self):
        corrupt = struct.pack('>I', MAX_RECORD_SIZE + 1) + b"garbage"
        self.assertEqual(len(self.read(frame(self.records[0]) + corrupt + frame(self.records[1]))), 1)

    def test_undecodable_record_is_skipped(self):
        data = frame(self.records[0]) + frame(b"\xff" * 8) + frame(self.records[1])
        self.assertEqual(len(self.read(data)), 2)

    def test_missing_file_raises(self):
        with self.assertRaises(FileNotFoundError):
            list(self.reader.read("does_not_exist.bin"))


class TestReaderStream(unittest.TestCase):
    def setUp(self):
        self.reader = Reader()
        self.records = [make_entry(f"User {i} logged in").SerializeToString() for i in range(3)]

    def read(self, data):
        with redirect_stderr(io.StringIO()):
            return list(self.reader.read_stream(io.BytesIO(data), "test"))

    def test_clean_stream_yields_every_record(self):
        entries = self.read(b"".join(frame(r) for r in self.records))
        self.assertEqual([e.original_message for e in entries],
                         ["User 0 logged in", "User 1 logged in", "User 2 logged in"])

    def test_empty_stream_yields_nothing(self):
        self.assertEqual(self.read(b""), [])

    def test_truncated_size_prefix_keeps_earlier_records(self):
        self.assertEqual(len(self.read(frame(self.records[0]) + b"\x00\x00")), 1)

    def test_truncated_payload_keeps_earlier_records(self):
        self.assertEqual(len(self.read(frame(self.records[0]) + frame(self.records[1])[:-3])), 1)

    def test_oversized_size_stops_reading(self):
        corrupt = struct.pack('>I', MAX_RECORD_SIZE + 1) + b"garbage"
        self.assertEqual(len(self.read(frame(self.records[0]) + corrupt + frame(self.records[1]))), 1)

    def test_undecodable_record_is_skipped_and_counted(self):
        data = frame(self.records[0]) + frame(b"\xff" * 8) + frame(self.records[1])
        self.assertEqual(len(self.read(data)), 2)
        self.assertEqual(self.reader.skipped, 1)

    def test_skipped_resets_per_stream(self):
        self.read(frame(b"\xff" * 8))
        self.read(frame(self.records[0]))
        self.assertEqual(self.reader.skipped, 0)

    def test_diagnostics_go_to_stderr_with_source(self):
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            list(self.reader.read_stream(io.BytesIO(b"\x00\x00"), "stdin"))
        self.assertIn("stdin: truncated length prefix", stderr.getvalue())


# | B. message_words and FamiliarityModel

class TestMessageWords(unittest.TestCase):
    def test_masks_numbers_and_case_are_ignored(self):
        self.assertEqual(message_words("Latency: [NUM]ms for User [ip]"), {"latency", "ms", "for", "user"})

    def test_paths_are_ignored(self):
        self.assertEqual(message_words("Error loading /home/[USER]/bin/app: denied"), {"error", "loading", "denied"})

    def test_camel_case_is_split(self):
        self.assertEqual(message_words("NullPointerException"), {"null", "pointer", "exception"})

    def test_non_english_words_count(self):
        self.assertEqual(message_words("Verbindung getrennt für Gerät"), {"verbindung", "getrennt", "für", "gerät"})

    def test_message_without_words_is_not_empty(self):
        self.assertEqual(message_words(""), message_words("[NUM]"))
        self.assertTrue(message_words(""))


class TestFamiliarityModel(unittest.TestCase):
    def setUp(self):
        self.model = FamiliarityModel().fit(np.array([
            ["disk check finished on node", WARN],
            ["user logged in", INFO],
            ["link lost to storage node", ERROR],
        ], dtype=object), [False, False, True])

    def score(self, message, level=ERROR):
        return float(self.model.decision_function(np.array([[message, level]], dtype=object))[0])

    def test_routine_message_scores_one(self):
        self.assertEqual(self.score("disk check finished on node [NUM]", WARN), 1.0)

    def test_nothing_in_common_scores_zero(self):
        self.assertEqual(self.score("kernel panic"), 0.0)

    def test_similarity_is_shared_words_over_average_size(self):
        # 4 shared words, 5 in the routine message and 4 in this one
        self.assertAlmostEqual(self.score("disk check finished node", WARN), 4 / (5 * 4) ** 0.5)

    def test_routine_message_at_a_higher_level_is_unfamiliar(self):
        self.assertEqual(self.score("disk check finished on node", FATAL), 0.0)

    def test_unfamiliar_message_below_min_level_is_routine(self):
        self.assertEqual(self.score("something new", INFO), 1.0)

    def test_missing_level_can_be_flagged(self):
        self.assertEqual(self.score("something new", log_pb2.LOG_LEVEL_UNSPECIFIED), 0.0)
        self.assertEqual(self.score("user logged in", log_pb2.LOG_LEVEL_UNSPECIFIED), 1.0)

    def test_known_anomaly_is_flagged_at_any_level(self):
        self.assertEqual(self.score("link lost to storage node", INFO), 0.0)

    def test_known_anomaly_seen_in_training_is_not_routine(self):
        self.assertEqual(len(self.model.routine_), 2)

    def test_score_before_fit_raises(self):
        with self.assertRaises(NotFittedError):
            score_rows(FamiliarityModel(), np.array([["anything", INFO]], dtype=object))

    def test_full_cache_does_not_change_scores(self):
        with mock.patch("logfltrd.features.MAX_CACHED_SCORES", 2):
            first = [self.score(f"disk {word}", WARN) for word in ("a", "check", "finished", "node", "check")]
        self.assertLessEqual(len(self.model._cache), 2)
        self.assertEqual(first[1], first[4])


# | C. entries_to_rows

class TestEntriesToRows(unittest.TestCase):
    def test_columns_and_values(self):
        row = entries_to_rows([make_entry("User 4821 logged in", "WARN")])[0]
        self.assertEqual(list(row), ["User [NUM] logged in", log_pb2.LOG_LEVEL_WARN])


# | D. Model behaviour

class TestModelBehaviour(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.trainer = trained_trainer(generate_entries(5000, anomaly_rate=0.0, seed=SEED))
        cls.held_out = generate_entries(2000, anomaly_rate=0.0, seed=SEED + 1)

    def score(self, entries):
        return self.trainer.transform(entries_to_rows(entries))

    def test_false_positive_rate_at_most_2_percent(self):
        _, flagged = self.score(self.held_out)
        self.assertLessEqual(flagged.mean(), 0.02)

    def test_each_anomaly_template_is_flagged(self):
        for template, entry in anomaly_examples().items():
            with self.subTest(template=template):
                _, flagged = self.score([entry])
                self.assertTrue(flagged[0])

    def test_unseen_crash_messages_are_flagged(self):
        for message in UNSEEN_CRASHES:
            with self.subTest(message=message):
                _, flagged = self.score([make_entry(message, "ERROR", retry_count=1)])
                self.assertTrue(flagged[0])

    def test_unseen_exception_variant_scores_more_anomalous(self):
        exceptions = [make_entry(f"Handled NullPointerException in request {i}") for i in range(300)]
        trainer = trained_trainer(generate_entries(3000, 0.0, SEED) + exceptions)
        routine, _ = trainer.transform(entries_to_rows(self.held_out[:200]))
        variant, _ = trainer.transform(entries_to_rows(
            [make_entry("Unhandled IllegalStateException in request 7", "ERROR")]))
        self.assertLess(variant[0], routine.mean())

    def test_anomalies_rank_below_routine(self):
        anomalies = generate_entries(3000, anomaly_rate=1.0, seed=SEED + 2)
        scores, _ = self.score(self.held_out + anomalies)
        labels = [0] * len(self.held_out) + [1] * len(anomalies)
        # Reason: lower scores mean more anomalous, so negate them for AUC
        self.assertGreaterEqual(roc_auc_score(labels, -scores), 0.95)

    def test_fatal_level_more_anomalous_than_info(self):
        info, _ = self.score([make_entry("Token refreshed for user 1234", "INFO")])
        fatal, _ = self.score([make_entry("Token refreshed for user 1234", "FATAL")])
        self.assertLess(fatal[0], info[0])

    def test_one_finite_score_per_row(self):
        scores, flagged = self.score(self.held_out[:50])
        self.assertEqual(scores.shape, (50,))
        self.assertEqual(flagged.shape, (50,))
        self.assertTrue(np.isfinite(scores).all())

    def test_edge_messages_do_not_crash(self):
        scores, _ = self.score([make_entry(""), make_entry("x " * 5000)])
        self.assertTrue(np.isfinite(scores).all())

    def test_deterministic(self):
        again = trained_trainer(generate_entries(5000, anomaly_rate=0.0, seed=SEED))
        rows = entries_to_rows(self.held_out[:200])
        np.testing.assert_array_equal(self.trainer.transform(rows)[0], again.transform(rows)[0])


# | E. ModelPersistence

class TestModelPersistence(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.trainer = trained_trainer(generate_entries(2000, anomaly_rate=0.0, seed=SEED))
        cls.rows = entries_to_rows(generate_entries(100, anomaly_rate=0.5, seed=SEED + 3))

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.model_dir = Path(self.tmp.name, "models")
        self.persistence = ModelPersistence(self.model_dir)
        self.metadata = {"training_file": "baseline.bin", "records": 2000}

    def tearDown(self):
        self.tmp.cleanup()

    def save(self):
        self.persistence.save(self.trainer.model, "model.joblib", self.metadata)

    def test_round_trip_gives_identical_scores(self):
        self.save()
        loaded = self.persistence.load("model.joblib")
        np.testing.assert_array_equal(loaded.decision_function(self.rows),
                                      self.trainer.model.decision_function(self.rows))

    def test_save_creates_missing_folder(self):
        self.assertFalse(self.model_dir.exists())
        self.save()
        self.assertTrue((self.model_dir / "model.joblib").exists())

    def test_sidecar_has_version_and_training_details(self):
        self.save()
        sidecar = json.loads((self.model_dir / "model.json").read_text())
        import sklearn
        self.assertEqual(sidecar["sklearn_version"], sklearn.__version__)
        self.assertEqual(sidecar["training_file"], "baseline.bin")
        self.assertEqual(sidecar["records"], 2000)

    def test_version_mismatch_warns(self):
        self.save()
        sidecar_path = self.model_dir / "model.json"
        sidecar = json.loads(sidecar_path.read_text())
        sidecar["sklearn_version"] = "0.0.1"
        sidecar_path.write_text(json.dumps(sidecar))
        with self.assertWarns(UserWarning):
            self.persistence.load("model.joblib")

    def test_load_metadata_returns_sidecar(self):
        self.save()
        metadata = self.persistence.load_metadata("model.joblib")
        self.assertEqual(metadata["training_file"], "baseline.bin")
        self.assertEqual(metadata["records"], 2000)

    def test_load_metadata_without_sidecar_is_empty(self):
        self.assertEqual(self.persistence.load_metadata("model.joblib"), {})

    def test_loads_in_fresh_process_without_train_model(self):
        self.save()
        script = (
            "import sys, joblib\n"
            f"model = joblib.load({str(self.model_dir / 'model.joblib')!r})\n"
            "assert 'train_model' not in sys.modules, 'model needs train_model to load'\n"
            "print(type(model).__name__)\n"
        )
        result = subprocess.run([sys.executable, "-c", script], cwd=PROJECT_ROOT,
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "FamiliarityModel")


# | F. Trainer wiring

class TestTrainer(unittest.TestCase):
    def setUp(self):
        self.baseline = generate_entries(1000, anomaly_rate=0.0, seed=SEED)
        self.validation = generate_entries(1000, anomaly_rate=0.1, seed=SEED + 4)
        self.reader = FakeReader({"baseline.bin": self.baseline, "val.bin": self.validation})
        self.persistence = FakePersistence()
        self.trainer = Trainer(self.reader, self.persistence)

    def fit(self):
        with redirect_stdout(io.StringIO()):
            self.trainer.fit("baseline.bin")

    def test_fit_reads_baseline_file(self):
        self.fit()
        self.assertEqual(self.reader.requested, ["baseline.bin"])

    def test_transform_before_fit_raises(self):
        with self.assertRaises(NotFittedError):
            self.trainer.transform(entries_to_rows(self.baseline[:5]))

    def test_model_save_calls_persistence_once(self):
        self.fit()
        with redirect_stdout(io.StringIO()):
            self.trainer.model_save()
        self.assertEqual(len(self.persistence.saved), 1)
        model, _, metadata = self.persistence.saved[0]
        self.assertIs(model, self.trainer.model)
        self.assertEqual(metadata["training_file"], "baseline.bin")
        self.assertEqual(metadata["records"], 1000)
        self.assertEqual(metadata["threshold"], DEFAULT_THRESHOLD)

    def test_known_bad_messages_are_not_learned_as_routine(self):
        incident = make_entry("Replica 7 lost quorum", "ERROR")
        self.reader.files["baseline.bin"] = self.baseline + [incident]
        with tempfile.TemporaryDirectory() as folder, redirect_stdout(io.StringIO()):
            path = Path(folder, "known_bad.txt")
            self.assertEqual(read_known_bad(path), set())
            path.write_text("Replica 9 lost quorum\n\n")
            self.trainer.fit("baseline.bin", read_known_bad(path))
        _, flagged = self.trainer.transform(entries_to_rows([incident]))
        self.assertTrue(flagged[0])

    def test_model_evaluate_returns_metrics(self):
        self.fit()
        output = io.StringIO()
        with redirect_stdout(output):
            metrics = self.trainer.model_evaluate("val.bin")
        for key in ("precision", "recall", "f1", "confusion_matrix", "records", "anomalies"):
            self.assertIn(key, metrics)
        self.assertEqual(metrics["records"], 1000)
        self.assertIn("precision", output.getvalue())

    def test_label_helper(self):
        self.assertTrue(is_known_anomaly("OOM Killer invoked for process 42. Memory limit exceeded."))
        self.assertFalse(is_known_anomaly("Token refreshed for user 1234"))


# | G. Real dumps (integration)

def dump_exists(name):
    return Path(DATA_DIR, name).exists()


@unittest.skipUnless(dump_exists("train_baseline.bin"), "data/train_baseline.bin missing")
class TestRealDumps(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.trainer = Trainer(Reader(DATA_DIR), FakePersistence())
        with redirect_stdout(io.StringIO()):
            cls.trainer.fit("train_baseline.bin")

    def evaluate(self, name):
        with redirect_stdout(io.StringIO()):
            return self.trainer.model_evaluate(name)

    def test_baseline_false_positive_rate(self):
        metrics = self.evaluate("train_baseline.bin")
        self.assertLessEqual(metrics["flagged"] / metrics["records"], 0.02)

    @unittest.skipUnless(dump_exists("val_mixed.bin"), "data/val_mixed.bin missing")
    def test_val_mixed(self):
        metrics = self.evaluate("val_mixed.bin")
        self.assertGreaterEqual(metrics["precision"], 0.90)
        self.assertGreaterEqual(metrics["recall"], 0.90)

    @unittest.skipUnless(dump_exists("val_realistic.bin"), "data/val_realistic.bin missing")
    def test_val_realistic(self):
        metrics = self.evaluate("val_realistic.bin")
        self.assertGreaterEqual(metrics["precision"], 0.80)
        self.assertGreaterEqual(metrics["recall"], 0.90)


if __name__ == "__main__":
    unittest.main()
