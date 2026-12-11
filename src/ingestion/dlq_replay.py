"""Dead-Letter Queue (DLQ) inspection and replay CLI for `market.trades.dlq`."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from typing import Any, Literal

import structlog
from confluent_kafka import Consumer
from pydantic import ValidationError

from src.common.config import PipelineSettings, get_settings
from src.common.logging import configure_logging
from src.common.schemas import DeadLetterEvent, MarketTradeEvent
from src.ingestion.finnhub_producer import parse_finnhub_payload
from src.ingestion.kafka_publisher import KafkaMarketPublisher

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class ReplayStats:
    """Counters summarizing a DLQ inspection or replay run."""

    inspected: int = 0
    replayed: int = 0
    skipped: int = 0


def extract_valid_events_from_dlq(raw_message: str) -> list[MarketTradeEvent]:
    """Parse a DLQ envelope or raw payload into valid MarketTradeEvent instances."""
    try:
        envelope = DeadLetterEvent.model_validate_json(raw_message)
        candidate = envelope.raw_payload
        source = envelope.source or "finnhub_ws"
    except ValidationError:
        candidate = raw_message
        source = "finnhub_ws"

    try:
        return [MarketTradeEvent.model_validate_json(candidate)]
    except ValidationError:
        pass

    events, _ = parse_finnhub_payload(candidate, source=source)
    if events:
        return events

    # Also handle single FinnhubRawTrade JSON snippets saved by trade-level DLQ errors
    try:
        from src.common.schemas import FinnhubRawTrade

        raw_trade = FinnhubRawTrade.model_validate_json(candidate)
        normalized_source: Literal["finnhub_ws", "simulator"] = (
            "simulator" if source == "simulator" else "finnhub_ws"
        )
        return [MarketTradeEvent.from_finnhub_trade(raw_trade, source=normalized_source)]
    except ValidationError:
        return []


def replay_dlq_messages(
    raw_messages: list[str],
    publisher: KafkaMarketPublisher | None = None,
    dry_run: bool = False,
) -> ReplayStats:
    """Validate DLQ records and optionally republish recoverable events to `market.trades.raw`."""
    inspected = 0
    replayed = 0
    skipped = 0

    for raw in raw_messages:
        inspected += 1
        events = extract_valid_events_from_dlq(raw)
        if not events:
            skipped += 1
            continue

        if not dry_run and publisher is not None:
            for event in events:
                publisher.publish_trade(event)
        replayed += len(events)

    if not dry_run and publisher is not None and replayed > 0:
        publisher.flush()

    return ReplayStats(inspected=inspected, replayed=replayed, skipped=skipped)


def consume_dlq_batch(
    settings: PipelineSettings,
    max_messages: int = 100,
    timeout_sec: float = 2.0,
) -> list[str]:
    """Read a bounded batch of records from the configured Kafka DLQ topic."""
    consumer_conf: dict[str, Any] = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": f"{settings.kafka_client_id}-dlq-replay",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }
    consumer = Consumer(consumer_conf)
    messages: list[str] = []
    try:
        consumer.subscribe([settings.kafka_topic_dlq])
        while len(messages) < max_messages:
            msg = consumer.poll(timeout=timeout_sec)
            if msg is None:
                break
            if msg.error():
                logger.warning("dlq_poll_error", error=str(msg.error()))
                break
            value = msg.value()
            if value is not None:
                messages.append(value.decode("utf-8", errors="replace"))
    finally:
        consumer.close()
    return messages


def main() -> int:
    """CLI entrypoint for inspecting or replaying Kafka DLQ events."""
    parser = argparse.ArgumentParser(description="Inspect or replay events from market.trades.dlq")
    parser.add_argument("--max-messages", type=int, default=100)
    parser.add_argument("--dry-run", action="store_true", help="Inspect without republishing")
    args = parser.parse_args()

    settings = get_settings()
    configure_logging(level=settings.log_level, log_format=settings.log_format)

    raw_batch = consume_dlq_batch(settings, max_messages=args.max_messages)
    publisher = (
        None
        if args.dry_run
        else KafkaMarketPublisher(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            client_id=f"{settings.kafka_client_id}-dlq-replayer",
            raw_topic=settings.kafka_topic_raw,
            dlq_topic=settings.kafka_topic_dlq,
        )
    )
    stats = replay_dlq_messages(raw_batch, publisher=publisher, dry_run=args.dry_run)
    logger.info(
        "dlq_replay_completed",
        dry_run=args.dry_run,
        inspected=stats.inspected,
        replayed=stats.replayed,
        skipped=stats.skipped,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
