# logfltrd

[![CI](https://github.com/rohit-t4756/logfltrd/actions/workflows/ci.yml/badge.svg)](https://github.com/rohit-t4756/logfltrd/actions/workflows/ci.yml)

logfltrd sits between your services and your log management service, and forwards only the logs that look unusual.

Log management services usually charge by volume, and most logs are routine. logfltrd scores each log with a machine
learning model, drops the routine ones and sends on the rest in batches.

> **Status: work in progress.** The pipeline works from end to end, but the model isn't good enough to use yet. It drops
> only about 15–18% of logs and misses more than half of the anomalies. See [Results so far](#results-so-far).

## How it works

```mermaid
flowchart LR
    G[Log generator] -->|logs.raw| N[Normaliser]
    N -->|logs.normalized| D[Anomaly detector]
    D -->|logs.anomalous| H1[HTTP handler<br/>log_service]
    D -->|logs.anomalous| H2[HTTP handler<br/>storage]
    H1 --> L[Log management service]
    H2 --> B[FastAPI backend] --> P[(Postgres)]
```

Each stage is a separate Python process in its own container. Labelled arrows are Kafka topics, and the rest are HTTP or database calls.

| Stage | What it does |
|---|---|
| **Log generator** | Produces synthetic logs from 7 routine and 5 anomaly templates |
| **Normaliser** | Replaces changing values such as IPs, UUIDs and numbers with placeholders, so similar logs look the same to the model |
| **Anomaly detector** | Scores each log with an IsolationForest; forwards the unusual ones and every `FATAL` log |
| **HTTP handler** | Sends flagged logs in batches; one process per destination |
| **Backend** | Checks each batch and saves it in Postgres |

- **Failures don't lose logs.** A stage marks a log as done only after passing it on, so a crash repeats logs and doesn't
  lose them. A batch is retried until its destination accepts it, for as long as Kafka keeps the logs (7 days). It is
  dropped only if the destination rejects it as invalid.
- **Destinations are independent.** Each has its own Kafka consumer group, so logs still reach the log service when the
  database is down.

**Built with:** Python, Kafka, Protocol Buffers, scikit-learn, FastAPI, Postgres, Alembic, Prometheus and Docker Compose.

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

## Metrics

Every process except the generator and the fake log service has a `/metrics` page, which Prometheus reads every
5 seconds. To see the share of logs dropped, run this query in Prometheus:

```
1 - sum(increase(logfltrd_detector_logs_forwarded_total[5m])) / sum(increase(logfltrd_detector_logs_seen_total[5m]))
```

## Results so far

Measured on synthetic logs with the current model:

| Test set | Logs | Real anomalies | Logs dropped | Anomalies caught | Forwarded logs that were anomalies |
|---|---|---|---|---|---|
| Mixed | 20,000 | 7.3% | 17.2% | 41.7% | 3.7% |
| Realistic | 20,000 | 1.9% | 15.3% | 43.9% | 1.0% |

**Why it does badly:** the training data is too uniform. After normalising, 50,000 training logs contain only 18 distinct
rows, so the model has almost nothing to learn from. It even ranks real anomalies as more normal than routine logs, so
changing the cut-off can't fix it.

**What's next for the model:** train it on real logs from [Loghub](https://github.com/logpai/loghub) and compare it with a
simple rule. The target is to drop 90% of logs and still catch 95% of anomalies.

## Configuration

Every setting is an environment variable, and all but the first two have a default. The containers get theirs from
`docker-compose.yml`, which replaces the addresses below with service names.

| Variable | Default | Purpose |
|---|---|---|
| `DATABASE_URL` | required | Postgres address, for running the backend or migrations outside Docker |
| `POSTGRES_PASSWORD` | required | Password for the Postgres container |
| `BROKERS` | `localhost:9092` | Kafka address |
| `LOG_SERVICE_URL` | `http://127.0.0.1:9000/ingest` | Where flagged logs are sent |
| `STORAGE_URL` | `http://127.0.0.1:8001/anomalies` | The backend's address |
| `METRICS_HOST` | `127.0.0.1` | Address the metrics pages listen on |

Consumer groups and metrics ports can be changed too. See [`logfltrd/config.py`](logfltrd/config.py) and the start of
each stage.

## Project layout

```
backend/        FastAPI app, request validation and database access
logfltrd/       pipeline stages, model features, and Kafka and HTTP utilities
migrations/     database schema changes (Alembic)
proto/          Protocol Buffers schemas
scripts/        topic creation, training data and the fake log service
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

13 checks in `tests/test_model.py` fail for now. They describe how good the model should be, and will pass once it is. CI
runs every other suite.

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

- **Masking only covers known patterns.** The log service gets the masked message and no IP address, but names, email
  addresses and IPv6 addresses aren't masked yet. Postgres keeps the original message.
- **Logs can arrive twice** after a crash, and duplicates aren't removed.
- **The sending format is logfltrd's own**, with no authentication. A real log service will need an adapter.
