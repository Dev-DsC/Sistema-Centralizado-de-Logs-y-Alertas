from prometheus_client import Counter, Histogram

EVENTS_ACCEPTED = Counter(
    "logstream_api_events_accepted_total", "Events confirmed by the broker", ["service"]
)
EVENTS_REJECTED = Counter(
    "logstream_api_events_rejected_total", "Events rejected before publishing", ["reason"]
)
PUBLISH_SECONDS = Histogram(
    "logstream_api_publish_seconds",
    "Time to publish and get a broker confirm",
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
)
