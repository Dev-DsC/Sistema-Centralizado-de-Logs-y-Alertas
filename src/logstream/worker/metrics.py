from prometheus_client import Counter, Histogram

EVENTS_PROCESSED = Counter(
    "logstream_worker_events_processed_total", "Messages handled", ["result"]
)
FAILURES = Counter("logstream_worker_failures_total", "Failed messages", ["reason"])
ALERTS_FIRED = Counter("logstream_worker_alerts_fired_total", "Alerts fired", ["rule"])
WEBHOOKS = Counter("logstream_worker_webhooks_total", "Webhook deliveries", ["result"])
PROCESS_SECONDS = Histogram("logstream_worker_process_seconds", "Time to handle one message")
