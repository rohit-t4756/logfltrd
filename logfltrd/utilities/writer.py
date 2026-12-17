import struct

from logfltrd.utilities.reader import MAX_RECORD_SIZE


# | Writer

class Writer:
    """
    description: Writes length-prefixed records to a .bin dump or a live binary stream; the counterpart of Reader
    calls: None
    args:
        stream - binary stream object (stdout buffer, file or BytesIO)
        live - flag to flush after every record so the next stage can ingest it immediately
    out: None
    """

    def __init__(self, stream, live=False):
        self.stream = stream
        self.live = live
        # Records written so far
        self.written = 0
        # Optimisation: resolve lookups once, outside the write path
        self._write = stream.write
        self._flush = stream.flush
        self._pack_length_prefix = struct.Struct('>I').pack

    def write(self, payload):
        """
        description: Prepend the 4 size bytes to a serialised record and write it; Flush in live mode
        calls: None
        args: payload (bytes, a serialised LogEntry)
        out: None
        """

        payload_size = len(payload)
        # Precaution: Reader rejects anything over MAX_RECORD_SIZE as corrupt, so fail here at the stage that made it
        if payload_size > MAX_RECORD_SIZE:
            raise ValueError(f"record of {payload_size} bytes exceeds MAX_RECORD_SIZE ({MAX_RECORD_SIZE})")

        # Pack length of the record into a 4-byte integer ('>I' is big-endian unsigned int) and prepend it
        self._write(self._pack_length_prefix(payload_size) + payload)
        if self.live:
            self._flush()
        self.written += 1

    def flush(self):
        """
        description: Flush the underlying stream
        calls: None
        args: None
        out: None
        """
        self._flush()
