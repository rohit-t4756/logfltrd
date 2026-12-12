# logfltrd

A streaming log-filtering pipeline. Stages are small Python processes chained with Unix pipes, passing
protobuf-encoded `LogEntry` records between them.

```
log_generator.py ──▶ normaliser.py ──▶ (next stage)
```

## Stages

| File | Role |
|------|------|
| `log_generator.py` | Emits synthetic logs from routine and anomaly templates. Tune `LOGS_PER_SECOND` and `ANOMALY_PROBABILITY` at the top of the file. |
| `normaliser.py` | Masks volatile values in `original_message` and writes the result to `normalised_message`, so logs from the same template collapse to the same string. |

### Normalisation rules

Applied in order (earlier, more specific rules run before the generic digit mask):

| Pattern | Replacement | Example |
|---------|-------------|---------|
| Valid IPv4 address | `[ip]` | `192.168.1.42` |
| Everything after `payload: ` | `[PAYLOAD]` | `payload: ' OR 1=1--` |
| UUID | `[UUID]` | `3f2b9c1e-7a4d-4e2b-9c1e-0a1b2c3d4e5f` |
| `0x` hex, or a bare hex run of 8+ chars mixing letters and digits | `[HEX]` | `0x7ffd1F4A`, `a3f9c2e1b7` |
| Any digit run | `[NUM]` | `4821` |

## Wire format

Each record on stdin/stdout is framed as:

```
[4-byte big-endian unsigned length][LogEntry protobuf bytes]
```

Diagnostics go to stderr so they never corrupt the binary stream. The schema lives in `log.proto`;
`LogLevel` values are ordered by severity (`DEBUG < INFO < WARN < ERROR < FATAL`), so numeric
comparisons like `level >= LOG_LEVEL_WARN` work for filtering.

## Setup

Requires Python 3 and the protobuf runtime (`protobuf>=7.36.2`, see `requirements.txt`).

Arch Linux (system-wide):

```sh
sudo pacman -S python-protobuf
```

Or in a virtualenv:

```sh
python -m venv .venv
.venv/bin/pip install -r requirements.txt
```

## Running

```sh
python log_generator.py | python normaliser.py > /dev/null
```

The normaliser prints each original/normalised message pair to stderr. Stop with Ctrl-C.

## Tests

```sh
python -m unittest discover -s tests -v
```

## Regenerating protobuf code

After editing `log.proto`:

```sh
protoc --python_out=. log.proto
```

The generated `log_pb2.py` pins the protobuf runtime version it was built with, so keep
`requirements.txt` in step with your `protoc` version.
