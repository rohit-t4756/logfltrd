import io
import struct
import unittest
from contextlib import redirect_stderr

from logfltrd.proto_schemas import log_pb2
from logfltrd.utilities.reader import MAX_RECORD_SIZE, Reader


def frame(payload):
    return struct.pack('>I', len(payload)) + payload


def make_record(message):
    entry = log_pb2.LogEntry()
    entry.original_message = message
    return frame(entry.SerializeToString())


class TestReadStreamPartialInput(unittest.TestCase):
    def run_stream(self, data):
        self.reader = Reader()
        with redirect_stderr(io.StringIO()):
            return list(self.reader.read_stream(io.BytesIO(data)))

    def test_complete_stream(self):
        records = self.run_stream(make_record("User 1") + make_record("User 2"))
        self.assertEqual([r.original_message for r in records], ["User 1", "User 2"])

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
        self.assertEqual(self.reader.skipped, 1)


if __name__ == "__main__":
    unittest.main()
