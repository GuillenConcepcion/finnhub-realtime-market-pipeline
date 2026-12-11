"""Prometheus instrumentation for the Finnhub ingestion service."""

from prometheus_client import Counter, Gauge, Histogram

TRADES_INGESTED_TOTAL = Counter(
    "finnhub_trades_ingested_total",
    "Total number of validated market trade events produced to Kafka.",
    labelnames=("symbol", "source"),
)

DLQ_EVENTS_TOTAL = Counter(
    "finnhub_dlq_events_total",
    "Total number of malformed payloads routed to the Dead Letter Queue.",
    labelnames=("source", "reason"),
)

KAFKA_DELIVERY_ERRORS_TOTAL = Counter(
    "finnhub_kafka_delivery_errors_total",
    "Total number of Kafka asynchronous delivery errors.",
    labelnames=("topic",),
)

WS_RECONNECTS_TOTAL = Counter(
    "finnhub_ws_reconnects_total",
    "Total number of Finnhub WebSocket reconnection attempts.",
)

INGESTION_LAG_SECONDS = Histogram(
    "finnhub_ingestion_lag_seconds",
    "Difference between ingestion time and upstream trade event timestamp.",
    labelnames=("source",),
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)

LAST_TRADE_PRICE = Gauge(
    "finnhub_last_trade_price",
    "Most recent trade price observed per symbol at the ingestion boundary.",
    labelnames=("symbol",),
)
