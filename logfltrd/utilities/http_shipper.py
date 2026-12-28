import http.client
import json
import sys
import time
import urllib.error
import urllib.request

from google.protobuf.json_format import MessageToDict

from prometheus_client import Counter

# | Config
DEFAULT_URL = "http://127.0.0.1:8000/anomalies"
DEFAULT_TIMEOUT = 5.0           # Seconds per HTTP request
BACKOFF_BASE = 0.5              # Seconds; doubles after every failed attempt
BACKOFF_MAX = 30.0              # Seconds; longest wait between two attempts
REJECTED_STATUSES = {400, 413, 422}     # The batch itself is invalid, so it is dropped; anything else is retried
LOGS_SENT = Counter("logfltrd_shipper_logs_sent_total", "Logs sent by shipper to dest", ["destination"])
LOGS_REJECTED = Counter("logfltrd_shipper_logs_rejected", "Logs forwarded by shipper, but rejected", ["destination"])
RETRIES = Counter("logfltrd_shipper_retries_total", "Number of retries made by shipper to dest", ["destination"])


def sleep(seconds):
    """
    description: Default wait between attempts; Always lets send() retry
    calls: time.sleep()
    args: seconds (float)
    out: bool, always True
    """
    time.sleep(seconds)
    return True


class HttpShipper:
    """
    description: POSTs JSON batches to the ingestion API; Retries with exponential backoff until each batch is delivered; Drops a batch only if it is rejected as invalid
    calls: None
    args:
        url - str, ingestion endpoint
        timeout - float, seconds per request
        backoff - float, seconds before the first retry; doubles each time
        max_backoff - float, longest wait between two attempts
        raw - bool, True sends the original message and IP; False (default) sends the masked message instead
    out: None
    """

    def __init__(self, url=DEFAULT_URL, timeout=DEFAULT_TIMEOUT, backoff=BACKOFF_BASE, max_backoff=BACKOFF_MAX, raw=False):
        self.url = url
        self.timeout = timeout
        self.backoff = backoff
        self.max_backoff = max_backoff
        self.raw = raw
        # Records delivered and records rejected as invalid
        self.sent = 0
        self.dropped = 0

    def _to_payload(self, batch):
        """
        description: Turn a batch of RequestLog records into the JSON body of one POST; Leave out the original message and IP unless raw is set
        calls: MessageToDict() - protobuf to dict; enums become names, timestamps become RFC 3339 strings
        args: batch (list of pre_request_pb2.RequestLog)
        out: bytes, UTF-8 JSON {"anomalies": [...]}
        """
        anomalies = [MessageToDict(record, preserving_proto_field_name=True) for record in batch]
        for anomaly in anomalies:
            if self.raw:
                # The original message already says everything the masked one does
                anomaly.pop("normalised_message", None)
            else:
                anomaly.pop("original_message", None)
                anomaly.get("metadata", {}).pop("ip", None)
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

    def send(self, batch, wait=sleep):
        """
        description: Deliver one batch; Keep retrying with backoff while the destination is down, busy or misconfigured; Drop the batch only if it is rejected as invalid
        calls:
            _to_payload() - build the JSON body
            post() - one HTTP attempt
            wait() - pause between attempts
        args:
            batch - list of pre_request_pb2.RequestLog
            wait - callable taking seconds; returns False to give up because the process is stopping
        out: bool, True once the batch is handled (sent or dropped), False if stopped first, so the caller must not commit it
        """
        body = self._to_payload(batch)
        delay = self.backoff
        while True:
            try:
                self.post(body)
                self.sent += len(batch)
                LOGS_SENT.labels(destination=self.url).inc(len(batch))
                return True
            except BrokenPipeError:
                # Reason: Dry-run stdout closed; not a network failure, so let the caller stop
                raise
            except urllib.error.HTTPError as error:
                if error.code in REJECTED_STATUSES:
                    # Reason: The batch itself is invalid; sending it again can't succeed
                    self.dropped += len(batch)
                    LOGS_REJECTED.labels(destination=self.url).inc(len(batch))
                    print(f"HTTP shipper: {self.url} rejected the batch with {error.code}; dropped {len(batch)} records.", file=sys.stderr)
                    return True
                # Reason: Server error, rate limit or wrong URL/credentials; the batch is fine, so keep it
                problem = f"answered {error.code}"
            except (OSError, http.client.HTTPException) as error:
                # Reason: Destination down, unreachable or cut off mid-reply; worth retrying
                problem = f"unreachable ({error})"

            print(f"HTTP shipper: {self.url} {problem}; retrying in {delay:g}s.", file=sys.stderr)
            RETRIES.labels(destination=self.url).inc()
            if not wait(delay):
                return False
            delay = min(delay * 2, self.max_backoff)
