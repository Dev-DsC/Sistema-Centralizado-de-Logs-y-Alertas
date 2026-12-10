# LogStream

[![CI](https://github.com/Dev-DsC/Sistema-Centralizado-de-Logs-y-Alertas/actions/workflows/ci.yml/badge.svg)](https://github.com/Dev-DsC/Sistema-Centralizado-de-Logs-y-Alertas/actions/workflows/ci.yml)
![Python 3.13](https://img.shields.io/badge/python-3.13-blue)
![FastAPI](https://img.shields.io/badge/FastAPI-009688)
![PostgreSQL 17](https://img.shields.io/badge/PostgreSQL-17-336791)
![RabbitMQ 4](https://img.shields.io/badge/RabbitMQ-4-ff6600)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

A small, event-driven log ingestion and alerting platform. Services send structured log events over HTTP; LogStream queues them durably, stores them in PostgreSQL, and fires a webhook when a rule such as "10 errors in 60 seconds" is met.

It is a portfolio project, sized to be read in an afternoon. It is not a replacement for Loki or Elasticsearch, and the [limitations](#limitations-and-roadmap) are listed below.

## The problem

Application logs end up scattered across containers and hosts, and nobody reads them until something is already broken. This project covers the core of a centralized setup:

- one authenticated entry point that every service can write to;
- a queue between the entry point and the database, so a slow database or a traffic spike does not drop events or block callers;
- queryable storage with stable pagination;
- alert rules evaluated as events arrive, with cooldowns so one incident does not send a hundred notifications.

## Architecture

```mermaid
flowchart LR
    S1[Service A] -->|POST /v1/logs<br/>Bearer API key| API
    S2[Service B] -->|POST /v1/logs/batch| API
    subgraph LogStream
        API[API<br/>FastAPI] -->|persistent message<br/>publisher confirm| EX{{logstream.events<br/>topic exchange}}
        EX --> Q[(logstream.ingest<br/>durable queue)]
        Q -->|manual ack<br/>prefetch| W[Worker]
        Q -. rejected / poison .-> DLQ[(logstream.ingest.dlq)]
        W -->|INSERT ... ON CONFLICT<br/>DO NOTHING| PG[(PostgreSQL 17)]
        W -->|evaluate rules| PG
        API -->|auth, admin, queries| PG
    end
    W -->|POST JSON<br/>timeout + retries| WH[Webhook<br/>alert-sink in the demo]
    ADM[Admin] -->|ADMIN_TOKEN| API
```

One Python package (`src/logstream`) and one Docker image, started with different commands: `api`, `worker`, and `alert-sink` (a demo webhook receiver).

```
src/logstream/
  api/         FastAPI app: ingestion, admin routes, health/ready/metrics, middleware
  worker/      consumer, webhook delivery, worker metrics
  core/        settings, event schemas, API key hashing, rule evaluation, pagination, JSON logging
  db/          SQLAlchemy models, repositories, session factory
  messaging.py RabbitMQ topology and the publisher
  alert_sink/  demo webhook receiver
  cli.py       seed command
alembic/       migrations
scripts/       load generator
```

## Event flow

1. A client sends `POST /v1/logs` or `/v1/logs/batch` with `Authorization: Bearer <api key>`.
2. The API hashes the key (SHA-256) and looks up an active service. The service name used from here on comes from the key, never from the payload (unknown fields are rejected).
3. The API validates the event and publishes it to the topic exchange as a persistent message on a long-lived channel with publisher confirms. It answers `202 Accepted` only after the broker confirms. If the broker is unreachable or does not confirm, the answer is `503` with `Retry-After`.
4. The worker consumes with a prefetch limit and manual acks. It validates the message and inserts the event with `ON CONFLICT (event_id) DO NOTHING`.
5. After a successful insert it acks, then evaluates the alert rules that apply to that service and level. If a rule's count in its window reaches the threshold and the rule is not in cooldown, it stores an alert row and POSTs the webhook.

## Delivery guarantees

| Stage | Behaviour |
|---|---|
| Client to API | `202` means the broker confirmed a persistent message in a durable queue. Anything else means the event was not accepted. Clients should retry on `503` and network errors. |
| API to worker | At-least-once. The worker acks only after the row is committed, so a crash mid-processing leads to redelivery. |
| Worker to database | Idempotent. `event_id` is unique, so redelivery and client retries with the same `event_id` store one row. |
| Transient failures | Connectivity errors and timeouts are retried with exponential backoff. If they persist, the message is requeued (after a short pause) instead of being dropped. |
| Poison messages | Malformed JSON, schema violations, and errors that retrying cannot fix (for example a constraint violation) are rejected without requeue and land in the dead-letter queue via the queue's DLX. |
| Alerts | Evaluated after the ack. A failure there is logged and counted but does not redeliver the event. Webhook delivery is retried with a timeout, and the outcome (`delivered` or `failed`, attempts, last error) is stored on the alert row. |
| Shutdown | On SIGTERM the worker stops consuming, finishes in-flight messages and webhooks, then closes connections. |

Caveats worth knowing:

- Clients that do not send `event_id` get a generated one per request, so retrying such a request can store the event twice. Send your own `event_id` if you retry.
- A batch is published event by event. If the broker fails midway, the whole batch gets a `503` while some events may already be queued. Retrying with the same `event_id`s is safe.
- The broker in the compose file is a single node with a classic durable queue. Durability here means "survives a broker restart", not replication.

## API reference

Interactive docs are served at `/docs`. All bodies are JSON.

### Ingestion (service API key)

| Method and path | Description |
|---|---|
| `POST /v1/logs` | One event. `202` with `{"accepted": 1, "event_ids": [...]}` |
| `POST /v1/logs/batch` | `{"events": [...]}`, 1 to 500 events. `202` |

Event fields:

| Field | Rules |
|---|---|
| `event_id` | UUID, optional (generated if missing) |
| `timestamp` | Required, ISO 8601 with a timezone offset |
| `level` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL` |
| `message` | 1 to 8192 characters, no NUL characters |
| `attributes` | Optional JSON object, at most 8 KB serialized and 5 levels deep |
| `trace_id` | Optional string, up to 64 characters |

Request bodies are capped (`413` above `MAX_BODY_BYTES`, 2 MiB by default). Errors: `401` bad or revoked key, `422` validation, `503` broker unavailable.

### Admin (`Authorization: Bearer <ADMIN_TOKEN>`)

| Method and path | Description |
|---|---|
| `POST /v1/admin/services` | Create a service. The response includes `api_key` once. Only its SHA-256 hash is stored. |
| `GET /v1/admin/services` | List services |
| `POST /v1/admin/services/{id}/revoke` | Revoke a key. The name becomes reusable. |
| `POST/GET /v1/admin/rules`, `GET/PUT/DELETE /v1/admin/rules/{id}` | Alert rule CRUD |
| `GET /v1/logs` | Query events. Filters: `service`, `min_level`, `since`, `until`, `q` (case-insensitive substring), `limit` (1 to 500), `cursor` |
| `GET /v1/alerts` | List fired alerts. Filters: `rule_id`, `since`, `limit`, `cursor` |

Pagination is cursor-based on `(timestamp, id)`, newest first. Each page returns `next_cursor` (null on the last page). Because the cursor is a position and not an offset, rows inserted while you page do not cause duplicates or skips among the rows you have not reached yet.

### Operations

| Path | Description |
|---|---|
| `GET /health` | Liveness |
| `GET /ready` | Readiness: checks PostgreSQL and the broker connection, `503` if either is down |
| `GET /metrics` | Prometheus: `logstream_api_events_accepted_total`, `logstream_api_events_rejected_total{reason}`, `logstream_api_publish_seconds` |
| worker `:9100/metrics` | `logstream_worker_events_processed_total{result}`, `logstream_worker_failures_total{reason}`, `logstream_worker_alerts_fired_total{rule}`, `logstream_worker_webhooks_total{result}`, `logstream_worker_process_seconds` |

Logs from every process are JSON on stdout. API logs carry a `request_id` (taken from `X-Request-ID` or generated, and echoed in the response).

## Alert rules

A rule has: `name`, optional `service_id` (omit for any service), `min_level`, `threshold`, `window_seconds`, `cooldown_seconds`, `webhook_url` (http or https only), and `enabled`.

- After each stored event, the worker finds enabled rules that match the event's service and level.
- For each, it counts events with `level >= min_level` whose server receive time falls in the last `window_seconds` (for a rule without `service_id`, across all services).
- If the count is at least `threshold` and the rule has not fired within `cooldown_seconds`, one alert is stored and the webhook is called. The cooldown check runs under a row lock on the rule, so several workers cannot fire the same rule twice (covered by a test).
- The cooldown is per rule, not per service.
- Window counts use the server receive time rather than the client `timestamp`, so a client with a wrong clock cannot hide from or trigger rules.

Webhook body:

```json
{
  "alert_id": "79a3ad55-f524-45f6-beed-01259a05dfee",
  "rule_id": "f9723e05-c2ec-479a-93c5-f5eef7090430",
  "rule_name": "demo-error-burst",
  "service": "demo-service",
  "min_level": "ERROR",
  "event_count": 21,
  "threshold": 20,
  "window_seconds": 60,
  "fired_at": "2026-12-10T04:39:57.824318+00:00"
}
```

Webhook URLs are defined only through the admin API. They are not restricted to public addresses, so keep the admin token private (see the SSRF note under limitations).

## Getting started

Requirements: Docker with Compose. For local development and tests also Python 3.13+ and [uv](https://docs.astral.sh/uv/).

```bash
cp .env.example .env            # set ADMIN_TOKEN to something long and random
docker compose up -d --build    # rabbitmq, postgres, migrate (one-shot), api, worker, alert-sink

# Create a demo service, API key and rule (>= 20 ERROR+ events in 60 s, cooldown 120 s).
docker compose run --rm api python -m logstream.cli seed
# prints: API key (shown once): lsk_...

# Send ~50 events/s for 10 s, about 30% ERROR/CRITICAL, which crosses the threshold.
uv run python scripts/loadgen.py --api-key lsk_... --rate 50 --duration 10
```

Where to look:

| What | Where |
|---|---|
| The alert webhook arriving | `docker compose logs alert-sink` (or `http://localhost:8011/received`) |
| Stored alerts | `curl -H "Authorization: Bearer $ADMIN_TOKEN" localhost:8010/v1/alerts` |
| Stored events | `curl -H "Authorization: Bearer $ADMIN_TOKEN" "localhost:8010/v1/logs?min_level=ERROR&q=timeout&limit=5"` |
| Queues, DLQ | RabbitMQ UI at http://localhost:15673 (user `logstream`, password from `RABBITMQ_PASSWORD`) |
| Metrics | http://localhost:8010/metrics and http://localhost:9110/metrics (worker) |
| API docs | http://localhost:8010/docs |

Host ports: API 8010, alert-sink 8011, worker metrics 9110, RabbitMQ 5673 (AMQP) and 15673 (UI), PostgreSQL 5443. Stop and remove everything, including volumes, with `docker compose down -v`.

Sending an event by hand:

```bash
curl -X POST localhost:8010/v1/logs \
  -H "Authorization: Bearer $LOGSTREAM_API_KEY" -H "Content-Type: application/json" \
  -d '{"timestamp": "2026-01-01T12:00:00Z", "level": "ERROR", "message": "payment failed",
       "attributes": {"order_id": 17}, "trace_id": "abc123"}'
```

To see a poison message end up in the DLQ, publish junk to the exchange from the RabbitMQ UI (exchange `logstream.events`, routing key `logs.error`, payload `not json`) and check `logstream.ingest.dlq`.

## Configuration

Environment variables (a `.env` file is read too).

| Variable | Default | Meaning |
|---|---|---|
| `ADMIN_TOKEN` | required, at least 16 characters | Token for the admin API |
| `DATABASE_URL` | `postgresql+asyncpg://logstream:logstream@localhost:5443/logstream` | PostgreSQL (asyncpg driver) |
| `AMQP_URL` | `amqp://logstream:logstream@localhost:5673/` | RabbitMQ |
| `MAX_BODY_BYTES` | 2097152 | Request body limit |
| `MAX_BATCH_SIZE` | 500 | Events per batch request |
| `PUBLISH_TIMEOUT_SECONDS` | 5 | Wait for a broker confirm |
| `WORKER_PREFETCH` | 20 | Unacked messages per worker |
| `WORKER_MAX_ATTEMPTS` | 4 | Tries for transient failures before requeueing |
| `WORKER_RETRY_BASE_DELAY` | 0.5 | Backoff base, seconds |
| `WORKER_METRICS_PORT` | 9100 | Worker Prometheus port |
| `WEBHOOK_TIMEOUT_SECONDS` | 5 | Per webhook attempt |
| `WEBHOOK_MAX_ATTEMPTS` | 3 | Webhook tries |
| `EXCHANGE_NAME`, `QUEUE_NAME`, `DLX_NAME`, `DLQ_NAME` | `logstream.*` | Broker topology names |
| `LOG_LEVEL` | `INFO` | Log level |

In compose, `ADMIN_TOKEN`, `POSTGRES_PASSWORD` and `RABBITMQ_PASSWORD` come from `.env`. The fallback values exist for a quick local demo only.

## Testing

```bash
docker compose up -d postgres rabbitmq     # integration tests use real services
uv sync
uv run ruff check . && uv run ruff format --check .
uv run mypy
uv run pytest --cov
```

82 tests pass: 55 unit and 27 integration. Line and branch coverage is 89%. The uncovered code is mostly the process entry points (`api/__main__`, `worker/__main__`), the log setup call, and some error branches. The end-to-end run in compose was done by hand and is not part of the suite.

Unit tests cover schema validation, key generation and hashing, cursor encoding, JSON logging, retry classification, and rule evaluation with a fake clock and in-memory repository.

Integration tests run against real PostgreSQL 17 and RabbitMQ, with the database created fresh from the Alembic migrations (a test also checks that the models match the migration):

- missing, wrong and revoked keys are rejected; a service key cannot call the admin API;
- API to worker to row, with the service taken from the key;
- the same `event_id` sent three times is stored once;
- malformed and unprocessable messages end up in the DLQ and the main queue drains;
- a broker outage returns 503 and `/ready` reports it;
- an alert fires once per cooldown and the webhook arrives at a real receiver; a failing webhook is recorded as `failed` after its retries;
- concurrent workers firing the same rule produce one alert;
- cursor pagination visits every row once, including rows with identical timestamps;
- request body limit, batch limit, filters, and rule and service CRUD.

CI (`.github/workflows/ci.yml`) runs ruff, mypy, the tests with PostgreSQL and RabbitMQ service containers, and a Docker build.

## Design decisions and trade-offs

**Why RabbitMQ.** The pipeline needs a durable buffer, acknowledgements, and dead-lettering, and RabbitMQ provides all three out of the box with a small footprint. Kafka would add replay and higher throughput, at the cost of partitions, consumer groups and more operational weight than this scale justifies. A Postgres-backed queue would remove a component, but it would put ingestion load on the same database that serves queries.

**Why PostgreSQL and not Elasticsearch.** At the volumes this targets (up to millions of events, queried by service, level, time and substring), Postgres is enough: composite indexes handle the filters, a trigram index handles substring search, and the same database stores services, rules and alerts transactionally. Elasticsearch becomes worth its cost with very high volume, relevance-ranked search or long retention across many terabytes. Here that would double the infrastructure and bring consistency questions between stores.

**Why SHA-256 for API keys.** Keys are 32 random bytes, so there is nothing to brute-force or look up in a dictionary. A slow password hash (bcrypt, argon2) protects low-entropy secrets and would add cost to every ingest request for no benefit. The hash only has to ensure that a database leak does not reveal usable keys. Lookup is by hash and the admin token is compared in constant time.

**Publisher confirms and 503.** Acknowledging a request before the broker has the message would mean silently losing events during a broker problem. The API returns an error instead and lets the client decide.

**Idempotent insert instead of exactly-once.** Exactly-once delivery is not available across a broker and a database. At-least-once plus a unique `event_id` gives the same visible result.

**Alert evaluation by counting in SQL.** Each stored event triggers one count per matching rule, using an index on the receive time. It is simple and correct, and it is the first thing to change at high rates (see the roadmap).

**Pagination on `(timestamp, id)`.** `OFFSET` gets slower with depth and shifts when rows are inserted. A keyset cursor does neither. The `id` breaks ties between equal timestamps.

## Limitations and roadmap

Not implemented:

- Rate limiting per key, and API key lookups are not cached (one indexed query per request).
- Retention, table partitioning, or archiving. Events grow without bound.
- TLS and authentication between the services; the compose file is meant for local use.
- Webhook signing. Webhook URLs are not filtered against private address ranges, so a stolen admin token could be used for server-side request forgery.
- A web UI. Everything is reachable through the API, RabbitMQ UI and Prometheus endpoints.
- Substring search uses `ILIKE` with a trigram index, not full-text ranking.
- Alerts cannot be acknowledged or resolved, and there is no notification other than the webhook.

Ideas for next steps:

- Maintain per-rule counters in Redis or in memory with sliding windows instead of counting in SQL for each event.
- Partition `log_events` by time and add a retention job.
- Rate limits and per-key quotas.
- Quorum queues and a clustered broker.
- A Grafana dashboard for the exported metrics.

## Author

Dalton Cornejo ([Dev-DsC](https://github.com/Dev-DsC), [LinkedIn](https://www.linkedin.com/in/dalton-cornejo/)).

## License

MIT, see [LICENSE](LICENSE).
