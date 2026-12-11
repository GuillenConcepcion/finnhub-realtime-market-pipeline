"""Idempotent Kafka publisher with Dead-Letter Queue (DLQ) support."""

from collections.abc import Callable
from typing import Any

import structlog
from confluent_kafka import KafkaError, KafkaException, Message, Producer

from src.common.schemas import DeadLetterEvent, MarketTradeEvent
from src.ingestion.metrics import (
    DLQ_EVENTS_TOTAL,
    KAFKA_DELIVERY_ERRORS_TOTAL,
    TRADES_INGESTED_TOTAL,
)

logger = structlog.get_logger(__name__)


class KafkaMarketPublisher:
    """Publishes validated market trade events and DLQ envelopes to Apache Kafka."""

    def __init__(
        self,
        bootstrap_servers: str,
        client_id: str,
        raw_topic: str,
        dlq_topic: str,
        producer_factory: Callable[[dict[str, Any]], Any] | None = None,
    ) -> None:
        self.raw_topic = raw_topic
        self.dlq_topic = dlq_topic
        config: dict[str, Any] = {
            "bootstrap.servers": bootstrap_servers,
            "client.id": client_id,
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "snappy",
            "linger.ms": 20,
            "batch.num.messages": 1000,
            "retries": 5,
            "retry.backoff.ms": 200,
        }
        factory = producer_factory or Producer
        self._producer = factory(config)

    def _on_delivery(self, err: KafkaError | None, msg: Message | None) -> None:
        if err is not None:
            topic = msg.topic() if msg is not None else self.raw_topic
            KAFKA_DELIVERY_ERRORS_TOTAL.labels(topic=topic).inc()
            logger.error("kafka_delivery_failed", topic=topic, error=str(err))

    def publish_trade(self, event: MarketTradeEvent) -> None:
        """Serialize and asynchronously publish a normalized trade keyed by symbol."""
        payload = event.model_dump_json().encode("utf-8")
        self._produce_with_backpressure(
            topic=self.raw_topic,
            key=event.symbol.encode("utf-8"),
            value=payload,
        )
        TRADES_INGESTED_TOTAL.labels(symbol=event.symbol, source=event.source).inc()

    def publish_dlq(self, dlq_event: DeadLetterEvent) -> None:
        """Route malformed or unparseable upstream payloads to the DLQ topic."""
        payload = dlq_event.model_dump_json().encode("utf-8")
        self._produce_with_backpressure(
            topic=self.dlq_topic,
            key=dlq_event.source.encode("utf-8"),
            value=payload,
        )
        DLQ_EVENTS_TOTAL.labels(source=dlq_event.source, reason=dlq_event.error_reason[:40]).inc()

    def _produce_with_backpressure(self, topic: str, key: bytes, value: bytes) -> None:
        try:
            self._producer.produce(
                topic=topic,
                key=key,
                value=value,
                on_delivery=self._on_delivery,
            )
            self._producer.poll(0)
        except BufferError:
            logger.warning("kafka_local_queue_full_flushing", topic=topic)
            self._producer.flush(timeout=5.0)
            self._producer.produce(
                topic=topic,
                key=key,
                value=value,
                on_delivery=self._on_delivery,
            )
            self._producer.poll(0)
        except KafkaException:
            KAFKA_DELIVERY_ERRORS_TOTAL.labels(topic=topic).inc()
            logger.exception("kafka_produce_exception", topic=topic)
            raise

    def flush(self, timeout_sec: float = 10.0) -> int:
        """Flush buffered messages before shutdown."""
        remaining: int = self._producer.flush(timeout=timeout_sec)
        if remaining > 0:
            logger.warning("kafka_flush_incomplete", remaining_messages=remaining)
        return remaining
