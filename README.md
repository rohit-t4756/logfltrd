# logfltrd

[![CI](https://github.com/rohit-t4756/logfltrd/actions/workflows/ci.yml/badge.svg)](https://github.com/rohit-t4756/logfltrd/actions/workflows/ci.yml)

logfltrd sits between your own log storage and your log management service, and forwards only the logs that look unusual.

Log management services usually charge by volume, and most logs are routine. logfltrd scores each log with a machine
learning model, holds back the routine ones and sends on the rest in batches. It assumes you already store every log somewhere
yourself, so a log it holds back isn't lost, only not forwarded.

> **Status: work in progress.** On two sets of real, labelled logs it drops about 95% of lines and still catches every
> labelled anomaly. It hasn't run on a live service yet. See [Results](#results).

## How it works

```mermaid
flowchart LR
    G[Log generator] -->|logs.raw| N[Normaliser]
    N -->|logs.normalized| D[Anomaly detector]
    D -->|logs.anomalous| H1[HTTP handler<br/>log_service]
    D -->|logs.anomalous| H2[HTTP handler<br/>storage]
    N & D & H1 & H2 -.->|logs.failed| F[Dead letters]
    H1 -->|OTLP| L[Log management service]
    H2 --> B[FastAPI backend] --> P[(Postgres)]
```

Each stage is a separate Python process in its own container. Labelled arrows are Kafka topics, except OTLP, which is
HTTP like the unlabelled ones around it. The dotted line carries logs that failed.

| Stage | What it does |
|---|---|
| **Log generator** | Produces synthetic logs from 7 routine and 5 anomaly templates |
| **Normaliser** | Replaces changing values such as IPs, emails, UUIDs and numbers with placeholders, so similar logs look the same to the model |
| **Anomaly detector** | Compares each log with the messages seen in healthy logs; forwards severe ones that look unfamiliar, and every `FATAL` log |
| **HTTP handler** | Sends flagged logs in batches; one process per destination |
| **Backend** | Checks each batch and saves it in Postgres |

- **Failures don't lose logs.** A stage marks a log as done only after passing it on, so a crash repeats logs and doesn't
  lose them. A batch is retried until its destination accepts it, for as long as Kafka keeps the logs (7 days).
- **Bad logs don't hold up good ones.** A log that can't be read, is too large or is rejected as invalid is set aside in
  the `logs.failed` topic for 30 days, and the rest of its batch is still delivered. See [Failed logs](#failed-logs).
- **Destinations are independent.** Each has its own Kafka consumer group, so logs still reach the log service when the
  database is down.

**Built with:** Python, Kafka, Protocol Buffers, OpenTelemetry (OTLP), scikit-learn, FastAPI, Postgres, Alembic, Prometheus and Docker Compose.

## Getting started

You need Docker with Compose, and Python 3.14 to train the model.

**1. Get the code**

```sh
git clone https://github.com/rohit-t4756/logfltrd.git
cd logfltrd
```

**2. Create a `.env` file** in the project folder. Use the same password on both lines, with only letters and numbers:

```sh
POSTGRES_PASSWORD=choose-a-password
DATABASE_URL=postgresql://logfltrd:choose-a-password@localhost:5433/logfltrd
```

**3. Train the model.** It isn't in the repository, so build the training data and train it once:

```sh
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m scripts.make_dumps
python train_model.py
```

## Running it

```sh
docker compose up -d --build
docker compose ps -a
```

This starts every stage, Kafka, Postgres and Prometheus, along with a stand-in for the log management service. It also
creates the Kafka topics and the database table. `create-topics` and `migrate` should say `Exited (0)`, and everything
else `Up`.

Send some logs through, then count the ones that reached Postgres:

```sh
docker compose run --rm generator python -m logfltrd.log_generator --count 200
docker compose exec postgres psql -U logfltrd -d logfltrd -c "select count(*) from anomalies"
```

`docker compose logs <service>` shows what a service is doing, and `docker compose down` stops everything and keeps the
data.

**Generator options:** `--count N` (default 50000), `--anomaly-rate R` from 0 to 1 (default 0.07), and `--no-throttle` to
go faster than 20 logs per second.

| Address | What's there |
|---|---|
| http://localhost:8001/docs | Backend API |
| http://localhost:9090 | Prometheus |
| http://localhost:8080 | Kafka UI |

## Connecting a log management service

Flagged logs are sent in OTLP, the [OpenTelemetry](https://opentelemetry.io/docs/specs/otlp/) standard for sending logs, as
binary protobuf over HTTP. Services that accept it need only an address and usually a key. Add both to `.env`; without
them, logs go to the stand-in:

```sh
LOG_SERVICE_URL=https://your-service.example/v1/logs
LOG_SERVICE_HEADERS=api-key=your-key
```

Check your service's documentation for its address, which usually ends in `/v1/logs`, and the name of its key header. So far
this has only been tested with the stand-in.

| logfltrd | OTLP |
|---|---|
| Time | `timeUnixNano` |
| Level | `severityText` and `severityNumber` |
| Masked message | `body` |
| Service | resource attribute `service.name` |
| Trace ID | `traceId`, or the attribute `logfltrd.trace_id` if it isn't 16 bytes of hex |
| Score, retry count | attributes `logfltrd.anomaly_score` and `logfltrd.retry_count` |

## Failed logs

See what failed and why, without showing the logs themselves:

```sh
docker compose exec normaliser python -m logfltrd.dead_letters list
```

Once the cause is fixed, put them back where they failed. A log that one destination rejected goes only to that one again:

```sh
docker compose exec normaliser python -m logfltrd.dead_letters replay
```

Replaying doesn't happen by itself, because a log rejected as invalid would only be rejected again.

## Metrics

Every process except the generator and the fake log service has a `/metrics` page, which Prometheus reads every
5 seconds. To see the share of logs dropped, run this query in Prometheus:

```
1 - sum(increase(logfltrd_detector_logs_forwarded_total[5m])) / sum(increase(logfltrd_detector_logs_seen_total[5m]))
```

## The model

The model remembers which messages appear in your healthy logs. It scores a new log by how many words it shares with the
closest of them, from 0 (nothing in common) to 1 (the same words). Logs are forwarded when they are `WARN` or above, or
have no level, and score below 0.7.

It's this simple because the alternatives did worse. The IsolationForest it replaced flagged nothing on real logs with its
default cut-off, and its ranking of BGL logs changed a lot with the random seed. A text classifier trained on one
system's anomalies found none of the anomalies in our synthetic logs.

**Train it on your own logs.** The default training data is synthetic. For real use, put a dump of healthy logs from
your system in `data/` and run `python train_model.py --train your_dump.bin`. There's no tool to capture one from Kafka
yet; the format is the one `scripts/make_dumps.py` writes. If the dump contains known incidents, list their
messages in `data/known_bad.txt`, one per line. Otherwise the model learns that they are routine. Train again after big
changes to your services, because new routine warnings look unfamiliar at first.

## Results

Each dataset is split by time: the model learns from the earlier part and is tested on the later part.

| Test set | Lines tested | Method | Lines dropped | Anomalous lines caught | Incidents caught | Forwarded lines labelled as anomalies |
|---|---|---|---|---|---|---|
| BGL supercomputer | 949,593 | Forward every `FATAL` | 90.6% | 100% | 321 of 321 | 51.9% |
| | | **Model** | **94.6%** | **100%** | **321 of 321** | **89.6%** |
| Thunderbird supercomputer | 3,836,527 | **Model** | **96.1%** | **100%** | **31 of 31** | **43.4%** |

An incident is a run of anomalous lines with the same label and no gap over 10 minutes. Thunderbird has no levels, so there's
no simple rule to compare with.

What these numbers don't show:

- **The BGL result needs the `FATAL` rule turned off** (`--no-forward-fatal`). BGL logs many routine events as `FATAL`. With the default setting the
  model does no better there than the simple rule.
- **Known incidents were marked in the training data, and Thunderbird depends on it.** Every anomalous line in its test repeats
  a marked incident, so it shows that the model recognises known problems, not that it finds new ones. With the
  incidents removed from training and not marked, the model still caught 302 of 321 on BGL, but only 12 of 31 on
  Thunderbird (52 of 65,069 lines).
- **Unmarked incidents left in the training data are learned as routine.** The model then caught 30 of 321 incidents on BGL
  and none on Thunderbird.
- **Labels are incomplete.** Many of Thunderbird's "false alarms" are messages like `Too many open files`.
- **Both systems are supercomputers from the 2000s.** Results on web services may differ. The synthetic logs are too easy to
  prove much: the model gets all of them right.

To reproduce them, download BGL and Thunderbird from [Loghub](https://github.com/logpai/loghub) and run:

```sh
python -m scripts.evaluate_loghub bgl BGL.log
python -m scripts.evaluate_loghub thunderbird Thunderbird.log --max-lines 9591316 --train-share 0.6
```

Add `--incidents removed` or `--incidents left-in` for the results without marked incidents.

The datasets are free for research or academic work. They come from: Jieming Zhu, Shilin He, Pinjia He, Jinyang Liu, Michael R.
Lyu. [Loghub: A Large Collection of System Log Datasets for AI-driven Log Analytics](https://arxiv.org/abs/2008.06448).
ISSRE, 2023.

## Configuration

Every setting is an environment variable, and all but the first two have a default. The containers get theirs from
`docker-compose.yml`, which replaces the addresses below with service names.

| Variable | Default | Purpose |
|---|---|---|
| `DATABASE_URL` | required | Postgres address, for running the backend or migrations outside Docker |
| `POSTGRES_PASSWORD` | required | Password for the Postgres container |
| `BROKERS` | `localhost:9092` | Kafka address |
| `LOG_SERVICE_URL` | `http://127.0.0.1:9000/v1/logs` | Where flagged logs are sent |
| `LOG_SERVICE_HEADERS` | none | HTTP headers for the log service, such as `api-key=abc`; separate several with commas |
| `STORAGE_URL` | `http://127.0.0.1:8001/anomalies` | The backend's address |
| `METRICS_HOST` | `127.0.0.1` | Address the metrics pages listen on |
| `ALWAYS_FORWARD_FATAL` | `true` | Forward every `FATAL` log, even ones the model knows are routine. The detector's `--forward-fatal` and `--no-forward-fatal` override it |

Consumer groups and metrics ports can be changed too. See [`logfltrd/config.py`](logfltrd/config.py) and the start of
each stage.

## Project layout

```
backend/        FastAPI app, request validation and database access
logfltrd/       pipeline stages, model features, and Kafka and HTTP utilities
migrations/     database schema changes (Alembic)
proto/          Protocol Buffers schemas
scripts/        topic creation, training data, evaluation and the fake log service
tests/          test suites
train_model.py  trains and evaluates the model
Dockerfile      the one image every stage runs from
```

## Development

To work on one stage, stop its container and run it from your terminal instead, for example:

```sh
docker compose stop normaliser
python -m logfltrd.normaliser
```

Install the test packages and run the tests:

```sh
pip install -r requirements-dev.txt
python -m unittest discover -s tests -t . -v
```

No test needs Kafka. The ones that use Postgres are skipped unless you give them their own database:

```sh
docker compose exec postgres createdb -U logfltrd logfltrd_test      # once
TEST_DATABASE_URL=postgresql://logfltrd:choose-a-password@localhost:5433/logfltrd_test \
  python -m unittest -v tests.test_db_persistence
```

After changing a file in `proto/`, regenerate the Python code:

```sh
protoc -I proto --python_out=. proto/logfltrd/proto_schemas/*.proto
```

To change the database, create a new migration with `alembic revision -m "what changed"`. Don't edit one that has already
been applied.

## Known limitations

- **Masking only covers known patterns.** The log service gets the masked message and no IP address, but people's names and
  secrets such as API keys aren't masked. Postgres keeps the original message.
- **Repeated anomalies are all forwarded.** One fault that logs the same line 100,000 times sends 100,000 lines.
- **Logs can arrive twice** after a crash or a replay, and duplicates aren't removed.
- **There's no ready way in yet.** Your services have to write `LogEntry` messages
  ([`log.proto`](proto/logfltrd/proto_schemas/log.proto)) to the `logs.raw` Kafka topic themselves.
- **Partly refused batches can't be set aside.** An OTLP service may accept a batch but refuse some of its logs without saying
  which. logfltrd counts them in the metrics, but can't replay them.
- **Past incidents must be listed when training**, or the model learns them as routine.
- **It judges one log at a time**, so it misses sudden spikes, logs that stop appearing, and unfamiliar logs below `WARN`.

## Future scope

- **Taking logs in:** an ingestor for files, pipes and HTTP, or for OpenTelemetry's format.
- **Removing duplicates:** a unique ID (idempotency key) on every log, set once at the start and checked where logs are stored.
- **Throughput:** confirm and commit logs to Kafka in batches instead of one at a time.
- **Automatic scaling:** run more copies of a stage as its backlog grows, for example on Kubernetes.
- **Dashboards and alerts** on top of Prometheus.
