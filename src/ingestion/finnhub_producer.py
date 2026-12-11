"""Finnhub WebSocket ingestion worker with automatic reconnection and simulator fallback."""

import asyncio
import contextlib
import json
import random
import signal
from datetime import UTC, datetime

import structlog
import websockets
from prometheus_client import start_http_server
from pydantic import ValidationError
from websockets.exceptions import ConnectionClosed

from src.common.config import PipelineSettings, get_settings
from src.common.logging import configure_logging
from src.common.schemas import DeadLetterEvent, FinnhubRawTrade, FinnhubWSMessage, MarketTradeEvent
from src.ingestion.kafka_publisher import KafkaMarketPublisher
from src.ingestion.metrics import INGESTION_LAG_SECONDS, LAST_TRADE_PRICE, WS_RECONNECTS_TOTAL
from src.ingestion.simulator import MarketTickSimulator

logger = structlog.get_logger(__name__)


def parse_finnhub_payload(
    raw_message: str,
    source: str = "finnhub_ws",
) -> tuple[list[MarketTradeEvent], list[DeadLetterEvent]]:
    """Validate a raw JSON WebSocket payload into normalized trade events or DLQ entries."""
    events: list[MarketTradeEvent] = []
    dlq_events: list[DeadLetterEvent] = []

    try:
        envelope = FinnhubWSMessage.model_validate_json(raw_message)
    except ValidationError as exc:
        dlq_events.append(
            DeadLetterEvent(
                raw_payload=raw_message[:2000],
                error_reason=f"Invalid message envelope: {exc.error_count()} errors",
                source=source,
            )
        )
        return events, dlq_events

    if envelope.type != "trade":
        return events, dlq_events

    now_utc = datetime.now(tz=UTC)
    for raw_trade in envelope.data:
        try:
            event = MarketTradeEvent.from_finnhub_trade(
                raw_trade,
                source="finnhub_ws",
                ingested_at=now_utc,
            )
            events.append(event)
        except ValidationError as exc:
            dlq_events.append(
                DeadLetterEvent(
                    raw_payload=raw_trade.model_dump_json(),
                    error_reason=f"Trade validation failed: {exc.error_count()} errors",
                    source=source,
                )
            )

    return events, dlq_events


class FinnhubIngestionService:
    """Coordinates Finnhub WebSocket streaming or synthetic simulation into Kafka."""

    def __init__(self, settings: PipelineSettings, publisher: KafkaMarketPublisher) -> None:
        self.settings = settings
        self.publisher = publisher
        self._stop_event = asyncio.Event()

    def request_shutdown(self) -> None:
        """Signal the ingestion loop to terminate cleanly."""
        self._stop_event.set()

    def _emit_trade(self, raw_trade: FinnhubRawTrade, source: str) -> None:
        now_utc = datetime.now(tz=UTC)
        event = MarketTradeEvent.from_finnhub_trade(
            raw_trade,
            source="simulator" if source == "simulator" else "finnhub_ws",
            ingested_at=now_utc,
        )
        self.publisher.publish_trade(event)
        lag = max(0.0, (now_utc.timestamp() * 1000.0 - event.event_timestamp_ms) / 1000.0)
        INGESTION_LAG_SECONDS.labels(source=event.source).observe(lag)
        LAST_TRADE_PRICE.labels(symbol=event.symbol).set(event.price)

    async def run_simulator(self) -> None:
        """Stream simulated GBM ticks until shutdown."""
        simulator = MarketTickSimulator(symbols=self.settings.symbols)
        logger.info(
            "starting_simulator_ingestion",
            symbols=self.settings.symbols,
            interval_sec=self.settings.simulator_tick_interval_sec,
        )
        while not self._stop_event.is_set():
            now_ms = int(datetime.now(tz=UTC).timestamp() * 1000)
            for symbol in self.settings.symbols:
                tick = simulator.next_tick(symbol, timestamp_ms=now_ms)
                self._emit_trade(tick, source="simulator")
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self.settings.simulator_tick_interval_sec,
                )
            except TimeoutError:
                continue

    async def run_finnhub_ws(self) -> None:
        """Connect to Finnhub WebSocket with exponential backoff + jitter."""
        ws_uri = f"{self.settings.finnhub_ws_url}?token={self.settings.finnhub_api_key}"
        backoff_sec = 1.0
        max_backoff_sec = 60.0

        while not self._stop_event.is_set():
            try:
                logger.info("connecting_finnhub_ws", symbols=self.settings.symbols)
                async with websockets.connect(
                    ws_uri,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                ) as websocket:
                    backoff_sec = 1.0
                    for symbol in self.settings.symbols:
                        await websocket.send(json.dumps({"type": "subscribe", "symbol": symbol}))
                    logger.info("subscribed_finnhub_symbols", count=len(self.settings.symbols))

                    while not self._stop_event.is_set():
                        try:
                            raw_msg = await asyncio.wait_for(websocket.recv(), timeout=5.0)
                        except TimeoutError:
                            continue

                        if isinstance(raw_msg, bytes):
                            raw_msg = raw_msg.decode("utf-8", errors="replace")

                        events, dlq_events = parse_finnhub_payload(raw_msg)
                        for event in events:
                            self.publisher.publish_trade(event)
                            now_ms = datetime.now(tz=UTC).timestamp() * 1000.0
                            lag = max(0.0, (now_ms - event.event_timestamp_ms) / 1000.0)
                            INGESTION_LAG_SECONDS.labels(source=event.source).observe(lag)
                            LAST_TRADE_PRICE.labels(symbol=event.symbol).set(event.price)
                        for dlq in dlq_events:
                            self.publisher.publish_dlq(dlq)

            except (ConnectionClosed, OSError, TimeoutError) as exc:
                if self._stop_event.is_set():
                    break
                WS_RECONNECTS_TOTAL.inc()
                jitter = random.uniform(0.0, 0.3 * backoff_sec)
                sleep_for = min(max_backoff_sec, backoff_sec + jitter)
                logger.warning(
                    "finnhub_ws_disconnected_retrying",
                    error=str(exc),
                    retry_in_sec=round(sleep_for, 2),
                )
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stop_event.wait(), timeout=sleep_for)
                backoff_sec = min(max_backoff_sec, backoff_sec * 2.0)

    async def run(self) -> None:
        """Run the resolved ingestion mode and flush Kafka on exit."""
        mode = self.settings.resolved_ingestion_mode
        logger.info("ingestion_service_starting", mode=mode)
        try:
            if mode == "finnhub":
                await self.run_finnhub_ws()
            else:
                await self.run_simulator()
        finally:
            self.publisher.flush(timeout_sec=10.0)
            logger.info("ingestion_service_stopped")


async def _async_main() -> None:
    settings = get_settings()
    configure_logging(level=settings.log_level, log_format=settings.log_format)

    start_http_server(settings.producer_metrics_port)
    logger.info("prometheus_metrics_server_started", port=settings.producer_metrics_port)

    publisher = KafkaMarketPublisher(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        client_id=settings.kafka_client_id,
        raw_topic=settings.kafka_topic_raw,
        dlq_topic=settings.kafka_topic_dlq,
    )
    service = FinnhubIngestionService(settings=settings, publisher=publisher)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, service.request_shutdown)
        except NotImplementedError:
            # Windows event loop fallback
            signal.signal(sig, lambda *_: service.request_shutdown())

    await service.run()


def main() -> None:
    """CLI entrypoint for Finnhub producer."""
    asyncio.run(_async_main())


if __name__ == "__main__":
    main()
