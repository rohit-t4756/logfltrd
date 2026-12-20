import io
import struct
import unittest

from logfltrd.proto_schemas import log_pb2
from logfltrd.utilities.reader import MAX_RECORD_SIZE, Reader
from logfltrd.utilities.writer import Writer


class FlushCountingStream(io.BytesIO):
    def __init__(self):
        super().__init__()
        self.flushes = 0

    def flush(self):
        self.flushes += 1
        super().flush()


def make_entry(message, level=log_pb2.LOG_LEVEL_INFO):
    entry = log_pb2.LogEntry()
    entry.service = "auth_service"
    entry.level = level
    entry.original_message = message
    return entry


class TestWriter(unittest.TestCase):
    def test_frames_with_big_endian_length_prefix(self):
        stream = io.BytesIO()
        Writer(stream).write(b"abc")
        self.assertEqual(stream.getvalue(), struct.pack('>I', 3) + b"abc")

    def test_round_trips_through_reader(self):
        entries = [make_entry(f"message {i}", level) for i, level in
                   enumerate([log_pb2.LOG_LEVEL_INFO, log_pb2.LOG_LEVEL_ERROR, log_pb2.LOG_LEVEL_FATAL])]
        stream = io.BytesIO()
        writer = Writer(stream)
        for entry in entries:
            writer.write(entry.SerializeToString())

        stream.seek(0)
        reader = Reader()
        self.assertEqual(list(reader.read_stream(stream)), entries)
        self.assertEqual(reader.skipped, 0)

    def test_empty_record_round_trips(self):
        # A LogEntry with every field at its default serialises to zero bytes
        stream = io.BytesIO()
        Writer(stream).write(log_pb2.LogEntry().SerializeToString())
        self.assertEqual(stream.getvalue(), b"\x00\x00\x00\x00")

        stream.seek(0)
        self.assertEqual(list(Reader().read_stream(stream)), [log_pb2.LogEntry()])

    def test_counts_records_written(self):
        writer = Writer(io.BytesIO())
        for _ in range(5):
            writer.write(b"x")
        self.assertEqual(writer.written, 5)

    def test_live_flushes_every_record(self):
        stream = FlushCountingStream()
        writer = Writer(stream, live=True)
        for _ in range(3):
            writer.write(b"x")
        self.assertEqual(stream.flushes, 3)

    def test_batch_mode_flushes_only_on_request(self):
        stream = FlushCountingStream()
        writer = Writer(stream)
        for _ in range(3):
            writer.write(b"x")
        self.assertEqual(stream.flushes, 0)
        writer.flush()
        self.assertEqual(stream.flushes, 1)

    def test_record_at_max_size_is_written(self):
        stream = io.BytesIO()
        Writer(stream).write(b"\x00" * MAX_RECORD_SIZE)
        self.assertEqual(len(stream.getvalue()), 4 + MAX_RECORD_SIZE)

    def test_oversized_record_raises_and_writes_nothing(self):
        stream = io.BytesIO()
        writer = Writer(stream)
        with self.assertRaises(ValueError):
            writer.write(b"\x00" * (MAX_RECORD_SIZE + 1))
        self.assertEqual(stream.getvalue(), b"")
        self.assertEqual(writer.written, 0)


if __name__ == "__main__":
    unittest.main()
