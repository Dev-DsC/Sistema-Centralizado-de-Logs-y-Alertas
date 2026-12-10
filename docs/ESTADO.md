# Estado del proyecto

Última actualización: 2026-12-10. Rama de trabajo: `feat/v2` (creada desde `main`, sin push).

## Hecho

- Reescritura completa: de un prototipo de 74 líneas a una plataforma de ingesta y alertas de logs.
- Paquete único `src/logstream` (api, worker, core, db, messaging, alert_sink, cli) y un solo Dockerfile (`python:3.13-slim`) con tres comandos.
- API de ingesta `POST /v1/logs` y `/v1/logs/batch` (máx. 500), `202`, API key por servicio (32 bytes aleatorios, guardada como SHA-256; el servicio sale de la clave, el payload con campos extra se rechaza). Límite de tamaño de body (413).
- Conexión aio-pika única y de larga vida, exchange topic durable, cola durable, mensajes persistentes, publisher confirms, `mandatory`. Si el broker falla: 503 con `Retry-After`.
- API admin protegida por `ADMIN_TOKEN` (comparación en tiempo constante): servicios (crear, listar, revocar), reglas (CRUD), `GET /v1/logs` con filtros y paginación por cursor `(timestamp, id)`, `GET /v1/alerts`.
- Worker: ack manual, prefetch, insert con `ON CONFLICT (event_id) DO NOTHING`, reintentos con backoff para errores transitorios, mensajes venenosos a la DLQ (DLX en la cola), evaluación de reglas (bloqueo de fila para que dos workers no disparen la misma regla), webhook con timeout y reintentos, resultado guardado en la fila de la alerta. Apagado limpio con SIGTERM.
- PostgreSQL 17 + Alembic (migración `0001`, incluye `pg_trgm` para búsqueda de texto). Servicio `migrate` de un solo uso en compose.
- Observabilidad: `/health`, `/ready` (DB + broker), `/metrics` en la API y puerto de métricas en el worker, logs JSON con `request_id`.
- Compose: rabbitmq (5673/15673), postgres (5443), migrate, api (8010), worker (9110 métricas), alert-sink (8011). Comando `seed` y `scripts/loadgen.py`.
- Tests: 82 (55 unit, 27 integración con Postgres y RabbitMQ reales), cobertura 89%. ruff y mypy (strict) limpios.
- CI en GitHub Actions: lint, tipos, tests con servicios, build de Docker.
- README en inglés, LICENSE MIT, `.env.example`, `.gitignore`, `.gitattributes`.

## Verificado a mano (docker compose)

- `up -d --build`, seed, loadgen (250 eventos): 250 filas en Postgres, 1 alerta `delivered`, el alert-sink registró el webhook.
- Mensaje malformado publicado al exchange: terminó en `logstream.ingest.dlq`, la cola principal quedó en 0.
- `/ready` y `/metrics` responden; con RabbitMQ detenido la ingesta devuelve 503 y `/ready` 503; al volver, 202.
- `docker compose stop worker` termina en menos de 2 s con "worker stopped" en el log.

## Decisiones

- RabbitMQ en vez de Kafka o cola en Postgres: buffer durable con acks y DLQ sin la carga operativa de Kafka.
- Postgres en vez de Elasticsearch a esta escala (índices compuestos + trigram).
- SHA-256 para las API keys: son aleatorias de 32 bytes, un hash lento no aporta nada.
- Las ventanas de las reglas cuentan por hora de recepción del servidor (`received_at`), no por el `timestamp` del cliente.
- El cooldown es por regla, no por servicio.
- La evaluación de alertas ocurre después del ack: un fallo ahí no reentrega el evento.
- Nombre de servicio único solo entre servicios no revocados (índice parcial).

## Problemas conocidos / pendiente

- Sin rate limiting ni caché de API keys (una consulta indexada por request).
- Sin retención ni particionado de `log_events`.
- Las URLs de webhook no se filtran por rangos privados (riesgo SSRF si se filtra el token de admin); sin firma de webhooks.
- Cobertura baja en los puntos de entrada (`__main__`) y algunas ramas de error.
- Sin reintento de webhook entre reinicios: si el worker muere durante el envío, la alerta queda `pending`.
- Reintentar un request sin `event_id` propio puede duplicar el evento.
- El CI de GitHub Actions no se ha ejecutado todavía (no se hizo push); los tests sí corren en local con Python 3.14, y la imagen usa 3.13.
