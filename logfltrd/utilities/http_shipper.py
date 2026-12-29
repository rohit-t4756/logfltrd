import http.client
import sys
import time
import urllib.error
import urllib.request

from prometheus_client import Counter

from logfltrd.utilities.payloads import FORMATS

# | Config
DEFAULT_URL = "http://127.0.0.1:8001/anomalies"
DEFAULT_TIMEOUT = 5.0           # Seconds per HTTP request
BACKOFF_BASE = 0.5              # Seconds; doubles after every failed attempt
BACKOFF_MAX = 30.0              # Seconds; longest wait between two attempts
REJECTED_STATUSES = {400, 413, 422}     # The batch itself is invalid, so sending it again can't work; anything else is retried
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
    description: POSTs batches to one destination; Retries with exponential backoff until each batch is delivered; Splits a rejected batch to find the invalid records, and drops only those
    calls: None
    args:
        url - str, ingestion endpoint
        timeout - float, seconds per request
        backoff - float, seconds before the first retry; doubles each time
        max_backoff - float, longest wait between two attempts
        raw - bool, True sends the original message and IP; False (default) sends the masked message instead
        payload_format - str, key into payloads.FORMATS
        headers - dict or None, extra HTTP headers, such as an API key
    out: None
    """

    def __init__(self, url=DEFAULT_URL, timeout=DEFAULT_TIMEOUT, backoff=BACKOFF_BASE, max_backoff=BACKOFF_MAX, raw=False, payload_format="json", headers=None):
        self.url = url
        self.timeout = timeout
        self.backoff = backoff
        self.max_backoff = max_backoff
        self.raw = raw
        self.format = FORMATS[payload_format]
        self.headers = {**(headers or {}), "Content-Type": self.format.content_type}
        # Records delivered and records rejected as invalid
        self.sent = 0
        self.dropped = 0

    def _to_payload(self, batch):
        """
        description: Turn a batch of RequestLog records into the body of one POST, in the destination's format
        calls: encode() - of the chosen format
        args: batch (list of pre_request_pb2.RequestLog)
        out: bytes
        """
        return self.format.encode(batch, self.raw)

    def post(self, body):
        """
        description: Send one POST; Raise on network failure or a non-2xx status
        calls: urllib.request.urlopen() - the HTTP call
        args: body (bytes, output of _to_payload())
        out: int, records the destination refused although it accepted the batch
        """
        request = urllib.request.Request(
            self.url, 
            data=body, 
            method="POST",
            headers=self.headers
        )
        with urllib.request.urlopen(request, timeout=self.timeout) as response:
            return self.format.refused(response.read())

    def send(self, batch, wait=sleep, on_reject=None):
        """
        description: Deliver one batch; Keep retrying with backoff while the destination is down, busy or misconfigured; If it is rejected as invalid, halve it until only the invalid records are left, and drop those
        calls:
            _to_payload() - build the body
            post() - one HTTP attempt
            wait() - pause between attempts
        args:
            batch - list of pre_request_pb2.RequestLog
            wait - callable taking seconds; returns False to give up because the process is stopping
            on_reject - callable taking (record, reason) or None; called for every record dropped
        out: bool, True once the batch is handled (sent or dropped), False if stopped first, so the caller must not commit it
        """
        body = self._to_payload(batch)
        delay = self.backoff
        while True:
            try:
                refused = self.post(body)
                self.sent += len(batch) - refused
                LOGS_SENT.labels(destination=self.url).inc(len(batch) - refused)
                if refused:
                    # The destination doesn't say which ones, and OTLP forbids sending the batch again
                    self.dropped += refused
                    LOGS_REJECTED.labels(destination=self.url).inc(refused)
                    print(f"HTTP shipper: {self.url} kept the batch but refused {refused} of its {len(batch)} records.", file=sys.stderr)
                return True
            except BrokenPipeError:
                # Reason: Dry-run stdout closed; not a network failure, so let the caller stop
                raise
            except urllib.error.HTTPError as error:
                if error.code in REJECTED_STATUSES:
                    # Reason: Something in the batch is invalid; sending it again as it is can't succeed
                    if len(batch) > 1:
                        middle = len(batch) // 2
                        return self.send(batch[:middle], wait, on_reject) and self.send(batch[middle:], wait, on_reject)
                    self.dropped += 1
                    LOGS_REJECTED.labels(destination=self.url).inc()
                    print(f"HTTP shipper: {self.url} rejected a record with {error.code}.", file=sys.stderr)
                    if on_reject:
                        on_reject(batch[0], f"rejected_{error.code}")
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
