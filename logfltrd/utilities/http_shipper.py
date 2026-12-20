import json
import sys
import time
import urllib.error
import urllib.request

from google.protobuf.json_format import MessageToDict

# | Config
DEFAULT_URL = "http://127.0.0.1:8000/anomalies"
DEFAULT_TIMEOUT = 5.0           # Seconds per HTTP request
DEFAULT_RETRIES = 3             # Extra attempts after the first failed POST
BACKOFF_BASE = 0.5              # Seconds; doubles after every failed attempt


class HttpShipper:
    """
    description: POSTs JSON batches to the ingestion API; Retries with exponential backoff; Drops a batch only after every attempt fails
    calls: None
    args:
        url - str, ingestion endpoint
        timeout - float, seconds per request
        retries - int, extra attempts after the first failure
        backoff - float, seconds before the first retry; doubles each time
    out: None
    """

    def __init__(self, url=DEFAULT_URL, timeout=DEFAULT_TIMEOUT, retries=DEFAULT_RETRIES, backoff=BACKOFF_BASE):
        self.url = url
        self.timeout = timeout
        self.retries = retries
        self.backoff = backoff
        # Records delivered and records lost after the last retry
        self.sent = 0
        self.dropped = 0

    @staticmethod
    def _to_payload(batch):
        """
        description: Turn a batch of RequestLog records into the JSON body of one POST
        calls: MessageToDict() - protobuf to dict; enums become names, timestamps become RFC 3339 strings
        args: batch (list of pre_request_pb2.RequestLog)
        out: bytes, UTF-8 JSON {"anomalies": [...]}
        """
        anomalies = [MessageToDict(record, preserving_proto_field_name=True) for record in batch]
        return json.dumps({"anomalies": anomalies}).encode("utf-8")


    def post(self, body):
        """
        description: Send one POST; Raise on network failure or a non-2xx status
        calls: urllib.request.urlopen() - the HTTP call
        args: body (bytes, JSON)
        out: int, HTTP status
        """
        request = urllib.request.Request(
            self.url, 
            data=body, 
            method="POST",
            headers={"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(request, timeout=self.timeout) as response:
            return response.status

    def send(self, batch):
        """
        description: Deliver one batch; Retry failures with backoff; Count the batch as sent or dropped
        calls:
            _to_payload() - build the JSON body
            post() - one HTTP attempt
        args: batch (list of pre_request_pb2.RequestLog)
        out: bool, True when the API accepted the batch
        """
        body = self._to_payload(batch)
        delay = self.backoff
        for attempt in range(self.retries + 1):
            try:
                self.post(body)
                self.sent += len(batch)
                return True
            except BrokenPipeError:
                # Reason: Dry-run stdout closed; not a network failure, so let the caller stop
                raise
            except urllib.error.HTTPError as error:
                # Reason: The API rejected the batch; a 4xx won't change on retry, so drop it now
                print(f"HTTP shipper: {self.url} answered {error.code} (attempt {attempt + 1}).", file=sys.stderr)
                if 400 <= error.code < 500:
                    break
            except (urllib.error.URLError, OSError) as error:
                # Reason: API down or unreachable; worth retrying
                print(f"HTTP shipper: {self.url} unreachable ({error}) (attempt {attempt + 1}).", file=sys.stderr)
            if attempt < self.retries:
                time.sleep(delay)
                delay *= 2
        self.dropped += len(batch)
        print(f"HTTP shipper: dropped a batch of {len(batch)} records.", file=sys.stderr)
        return False