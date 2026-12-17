import sys
import struct
from pathlib import Path

from google.protobuf.message import DecodeError

from logfltrd.proto_schemas import log_pb2

# | Config
# Max size of one log; anything larger means the size bytes are corrupt
MAX_RECORD_SIZE = 1024 * 1024


# | Reader

class Reader:
    """
    description: Reads length-prefixed protobuf records (LogEntry by default) from .bin dumps or from a live binary stream
    calls: None
    args:
        data_dir - folder holding the dumps; only needed for read()
        message_type - protobuf message class to decode each record into, e.g. pre_request_pb2.RequestLog
    out: None
    """

    def __init__(self, data_dir=None, message_type=log_pb2.LogEntry):
        self.data_dir = Path(data_dir) if data_dir is not None else None
        self.message_type = message_type
        self.length_prefix = struct.Struct('>I')
        # Undecodable records skipped by the last read_stream() call
        self.skipped = 0

    def read(self, filename):
        """
        description: Yield every complete record in a dump; Stop at damage and keep the records before it
        calls: read_stream() - shared framing loop
        args: filename (str, inside data_dir)
        out: generator of message_type records
        """
        with open(self.data_dir / filename, 'rb') as dump:
            yield from self.read_stream(dump, filename)

    def read_stream(self, stream, source="stream"):
        """
        description: Break a binary stream into records based on size bytes; Stop at damage and keep the records before it
        calls: ParseFromString() - decompile bytes back into a LogEntry
        args:
            stream - binary stream object (pipe, file or BytesIO)
            source - label used in diagnostics, e.g. "stdin" or a dump's filename
        out: generator of message_type records
        """

        # Optimisation: resolve lookups once, outside the loop
        read_input = stream.read
        unpack_length_prefix = self.length_prefix.unpack
        message_type = self.message_type
        self.skipped = 0

        while True:
            # Read next log size
            size_bytes = read_input(4)
            # End of stream: no size bytes means the sender has stopped sending data
            if not size_bytes:
                return

            # Precaution: Partial size bytes means the stream was cut off mid-record
            if len(size_bytes) < 4:
                print(f"{source}: truncated length prefix ({len(size_bytes)} of 4 bytes) at end of stream; discarding it.", file=sys.stderr)
                return

            payload_size = unpack_length_prefix(size_bytes)[0]
            # Precaution: An implausible size means the framing is corrupt; stop instead of reading an arbitrary amount
            if payload_size > MAX_RECORD_SIZE:
                print(f"{source}: corrupt length prefix ({payload_size} bytes exceeds {MAX_RECORD_SIZE}); stopping.", file=sys.stderr)
                return

            # Read payload
            payload_bytes = read_input(payload_size)
            # Precaution: Fewer bytes than the size promised means the stream was cut off mid-record
            if len(payload_bytes) < payload_size:
                print(f"{source}: truncated record ({len(payload_bytes)} of {payload_size} bytes) at end of stream; discarding it.", file=sys.stderr)
                return

            # Extract Log using the message struct (LogEntry by default)
            log_entry = message_type()
            try:
                log_entry.ParseFromString(payload_bytes)
            except DecodeError:
                # Reason: Framing is intact, so skip only this record and continue with the next
                self.skipped += 1
                print(f"{source}: undecodable record; skipping it.", file=sys.stderr)
                continue
            yield log_entry
