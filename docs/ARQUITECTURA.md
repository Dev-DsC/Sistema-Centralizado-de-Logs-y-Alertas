# Arquitectura

```
src/logstream/
  api/         app.py (lifespan, health/ready/metrics), ingest.py, admin.py, deps.py (auth), middleware.py
  worker/      processor.py (consumer, reintentos, DLQ), webhook.py, __main__.py (SIGTERM)
  core/        config, schemas, security (keys), rules (evaluador puro), pagination, logging
  db/          models, repositories, session
  messaging.py topología RabbitMQ + AmqpPublisher (confirms)
  alert_sink/  receptor de webhooks para la demo
  cli.py       seed
alembic/       migraciones
tests/         unit/ e integration/ (Postgres y RabbitMQ reales)
```

Flujo: cliente -> API (auth + validación) -> exchange `logstream.events` -> cola `logstream.ingest` -> worker -> Postgres -> evaluación de reglas -> webhook.
Cola muerta: `logstream.ingest` tiene DLX `logstream.dlx` -> `logstream.ingest.dlq`.
