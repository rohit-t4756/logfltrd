import json
import time
from itertools import groupby

from google.protobuf.json_format import MessageToDict, MessageToJson
from google.protobuf.message import DecodeError
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest, ExportLogsServiceResponse
from opentelemetry.proto.logs.v1 import logs_pb2

from logfltrd.proto_schemas import log_pb2

# | Config
# Our levels and OpenTelemetry's name and number for each; UNSPECIFIED is left out, because 0 means the same in both
SEVERITIES = {
    log_pb2.LOG_LEVEL_DEBUG: ("DEBUG", logs_pb2.SEVERITY_NUMBER_DEBUG),
    log_pb2.LOG_LEVEL_INFO: ("INFO", logs_pb2.SEVERITY_NUMBER_INFO),
    log_pb2.LOG_LEVEL_WARN: ("WARN", logs_pb2.SEVERITY_NUMBER_WARN),
    log_pb2.LOG_LEVEL_ERROR: ("ERROR", logs_pb2.SEVERITY_NUMBER_ERROR),
    log_pb2.LOG_LEVEL_FATAL: ("FATAL", logs_pb2.SEVERITY_NUMBER_FATAL),
}


# | Formats

class JsonFormat:
    """
    description: Our own JSON body, {"anomalies": [...]}; Used by our backend
    calls: None
    args: None
    out: None
    """

    content_type = "application/json"

    def encode(self, batch, raw):
        """
        description: Turn a batch of RequestLog records into the JSON body of one POST; Leave out the original message and IP unless raw is set
        calls: MessageToDict() - protobuf to dict; enums become names, timestamps become RFC 3339 strings
        args: batch (list of pre_request_pb2.RequestLog), raw (bool)
        out: bytes, UTF-8 JSON {"anomalies": [...]}
        """
        anomalies = [MessageToDict(record, preserving_proto_field_name=True) for record in batch]
        for anomaly in anomalies:
            if raw:
                # The original message already says everything the masked one does
                anomaly.pop("normalised_message", None)
            else:
                anomaly.pop("original_message", None)
                anomaly.get("metadata", {}).pop("ip", None)
        return json.dumps({"anomalies": anomalies}).encode("utf-8")

    def to_text(self, body):
        """
        description: Readable version of a body, for --dry-run
        calls: None
        args: body (bytes, output of encode())
        out: str
        """
        return body.decode("utf-8")

    def refused(self, response):
        """
        description: Number of records refused inside a batch that was accepted; Our backend saves all of a batch or none of it
        calls: None
        args: response (bytes, ignored)
        out: int, always 0
        """
        return 0


class OtlpFormat:
    """
    description: OpenTelemetry's standard log format (OTLP over HTTP, binary protobuf); Accepted by many log services
    calls: None
    args: None
    out: None
    """

    content_type = "application/x-protobuf"

    def encode(self, batch, raw):
        """
        description: Turn a batch of RequestLog records into one OTLP request, grouped by service; Leave out the original message and IP unless raw is set
        calls: _fill_record() - copy one record
        args: batch (list of pre_request_pb2.RequestLog), raw (bool)
        out: bytes, serialised ExportLogsServiceRequest
        """
        request = ExportLogsServiceRequest()
        by_service = sorted(batch, key=lambda record: record.service)
        for service, records in groupby(by_service, key=lambda record: record.service):
            resource_logs = request.resource_logs.add()
            self._add_attribute(resource_logs.resource, "service.name", string_value=service or "unknown_service")
            scope_logs = resource_logs.scope_logs.add()
            scope_logs.scope.name = "logfltrd"
            for record in records:
                self._fill_record(scope_logs.log_records.add(), record, raw)
        return request.SerializeToString()

    def _fill_record(self, target, record, raw):
        """
        description: Copy one RequestLog into an OTLP LogRecord
        calls: _add_attribute() - add a field OTLP has no place of its own for
        args: target (logs_pb2.LogRecord), record (pre_request_pb2.RequestLog), raw (bool)
        out: None
        """
        target.time_unix_nano = record.timestamp.ToNanoseconds()
        target.observed_time_unix_nano = time.time_ns()
        if record.level in SEVERITIES:
            target.severity_text, target.severity_number = SEVERITIES[record.level]
        target.body.string_value = record.original_message if raw else record.normalised_message
        self._add_attribute(target, "logfltrd.anomaly_score", double_value=record.anomaly_score)
        if record.metadata.retry_count:
            self._add_attribute(target, "logfltrd.retry_count", int_value=record.metadata.retry_count)
        if raw and record.metadata.ip:
            self._add_attribute(target, "client.address", string_value=record.metadata.ip)
        try:
            trace_id = bytes.fromhex(record.trace_id.replace("-", ""))
        except ValueError:
            trace_id = b""
        # Precaution: OTLP trace IDs are exactly 16 bytes; keep any other ID as text, so it isn't lost or refused
        if len(trace_id) == 16:
            target.trace_id = trace_id
        elif record.trace_id:
            self._add_attribute(target, "logfltrd.trace_id", string_value=record.trace_id)

    @staticmethod
    def _add_attribute(target, key, **value):
        """
        description: Add one key and value to anything with OTLP attributes
        calls: None
        args: target (Resource or LogRecord), key (str), value (one AnyValue field, such as string_value="x")
        out: None
        """
        target.attributes.add(key=key, value=value)

    def to_text(self, body):
        """
        description: Readable version of a body, for --dry-run
        calls: MessageToJson() - protobuf to JSON
        args: body (bytes, output of encode())
        out: str
        """
        return MessageToJson(ExportLogsServiceRequest.FromString(body), indent=None)

    def refused(self, response):
        """
        description: Number of records refused inside a batch that was accepted; OTLP calls this partial success and doesn't say which records
        calls: None
        args: response (bytes, body of a 2xx answer)
        out: int
        """
        try:
            return ExportLogsServiceResponse.FromString(response).partial_success.rejected_log_records
        except DecodeError:
            # Reason: Some services answer with plain text or JSON; the 2xx already says the batch was accepted
            return 0


FORMATS = {"json": JsonFormat(), "otlp": OtlpFormat()}
