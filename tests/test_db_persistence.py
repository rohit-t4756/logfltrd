import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from unittest import mock

import psycopg
from alembic import command
from alembic.config import Config
from psycopg.conninfo import conninfo_to_dict
from psycopg.rows import dict_row

from backend.utilities.db_persistence import DBPersistence
from logfltrd.paths import PROJECT_ROOT

# Tests that need Postgres run only when TEST_DATABASE_URL is set. They drop and rebuild the anomalies table,
# so it has its own variable and never falls back to DATABASE_URL.
TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")

TIMESTAMP = "2026-12-27T10:00:00Z"


def make_entry(**fields):
    return {"timestamp": TIMESTAMP, "service": "auth", "level": "LOG_LEVEL_ERROR", "trace_id": "t1",
            "original_message": "failure 1", "anomaly_score": -0.25, "metadata": {"ip": "10.0.0.1", "retry_count": 2},
            **fields}


class TestConvertToRecord(unittest.TestCase):
    def setUp(self):
        # Building the object doesn't connect, so no database is needed here
        self.db = DBPersistence("postgresql://unused")

    def test_level_name_becomes_its_number(self):
        self.assertEqual(self.db.convert_to_record(make_entry())["level"], 4)

    def test_missing_fields_get_defaults(self):
        record = self.db.convert_to_record({"timestamp": TIMESTAMP})
        self.assertEqual(record.pop("metadata").obj, {})
        self.assertEqual(record, {"timestamp": TIMESTAMP, "service": "", "level": 0, "trace_id": "",
                                  "original_message": "", "anomaly_score": 0.0})

    def test_nul_characters_are_stripped(self):
        record = self.db.convert_to_record(make_entry(service="a\x00", trace_id="\x00b", original_message="c\x00d"))
        self.assertEqual((record["service"], record["trace_id"], record["original_message"]), ("a", "b", "cd"))

    def test_invalid_entries_raise(self):
        with self.assertRaises(KeyError):
            self.db.convert_to_record({"service": "auth"})
        with self.assertRaises(ValueError):
            self.db.convert_to_record(make_entry(level="NOPE"))


@unittest.skipUnless(TEST_DATABASE_URL, "TEST_DATABASE_URL is not set")
class TestSaveBatch(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Precaution: The table is dropped below, so refuse any database not named as a test one
        name = conninfo_to_dict(TEST_DATABASE_URL).get("dbname", "")
        if not name.endswith("_test"):
            raise RuntimeError(f"TEST_DATABASE_URL points to {name!r}; its database name must end in _test")

        # Down and up again, so the real migrations are tested in both directions
        config = Config(PROJECT_ROOT / "alembic.ini")
        with mock.patch.dict(os.environ, {"DATABASE_URL": TEST_DATABASE_URL}):
            command.upgrade(config, "head")
            command.downgrade(config, "base")
            command.upgrade(config, "head")

        cls.db = DBPersistence(TEST_DATABASE_URL)
        cls.db.open()
        cls.addClassCleanup(cls.db.close)

    def setUp(self):
        with psycopg.connect(TEST_DATABASE_URL) as conn:
            conn.execute("truncate anomalies")

    def rows(self):
        with psycopg.connect(TEST_DATABASE_URL, row_factory=dict_row) as conn:
            return conn.execute("select * from anomalies order by id").fetchall()

    def test_saves_every_field(self):
        self.db.save_batch([make_entry()])
        row, = self.rows()
        self.assertEqual(row["timestamp"], datetime(2026, 12, 27, 10, tzinfo=timezone.utc))
        self.assertEqual((row["service"], row["level"], row["trace_id"]), ("auth", 4, "t1"))
        self.assertEqual((row["original_message"], row["anomaly_score"]), ("failure 1", -0.25))
        self.assertEqual(row["metadata"], {"ip": "10.0.0.1", "retry_count": 2})
        self.assertIsNotNone(row["received_at"])

    def test_one_bad_row_saves_nothing(self):
        with self.assertRaises(psycopg.Error):
            self.db.save_batch([make_entry(), make_entry(timestamp="not a date")])
        self.assertEqual(self.rows(), [])

    def test_still_works_after_a_failed_batch(self):
        with self.assertRaises(psycopg.Error):
            self.db.save_batch([make_entry(timestamp="not a date")])
        self.db.save_batch([make_entry()])
        self.assertEqual(len(self.rows()), 1)

    def test_empty_batch_is_skipped(self):
        self.db.save_batch([])
        self.assertEqual(self.rows(), [])

    def test_sql_in_a_message_is_stored_as_text(self):
        message = "x'); drop table anomalies; --"
        self.db.save_batch([make_entry(original_message=message)])
        self.assertEqual(self.rows()[0]["original_message"], message)

    def test_more_threads_than_connections(self):
        with ThreadPoolExecutor(20) as executor:
            list(executor.map(lambda _: self.db.save_batch([make_entry()] * 10), range(40)))
        self.assertEqual(len(self.rows()), 400)


if __name__ == "__main__":
    unittest.main()
