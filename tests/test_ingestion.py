"""Unit tests for Finnhub payload parsing, simulator, and Kafka publisher."""

import json
from typing import Any

from src.common.schemas import DeadLetterEvent, FinnhubRawTrade, MarketTradeEvent
from src.ingestion.finnhub_producer import parse_finnhub_payload
from src.ingestion.kafka_publisher import KafkaMarketPublisher
from src.ingestion.simulator import MarketTickSimulator


class _FakeProducer:
    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self.produced: list[tuple[str, bytes, bytes]] = []
        self.flushed = 0
        self.raise_buffer_once = False

    def produce(self, topic: str, key: bytes, value: bytes, on_delivery: Any = None) -> None:
        if self.raise_buffer_once:
            self.raise_buffer_once = False
            raise BufferError("Local queue full")
        self.produced.append((topic, key, value))
        if on_delivery is not None:
            on_delivery(None, None)

    def poll(self, timeout: float = 0.0) -> int:
        return 0

    def flush(self, timeout: float = 10.0) -> int:
        self.flushed += 1
        return 0


def test_parse_finnhub_trade_and_ping_messages() -> None:
    trade_payload = json.dumps(
        {
            "type": "trade",
            "data": [
                {"s": "NVDA", "p": 139.25, "v": 20.0, "t": 1733800001000, "c": ["1"]},
                {"s": "MSFT", "p": 425.10, "v": 5.0, "t": 1733800002000, "c": None},
            ],
        }
    )
    events, dlq = parse_finnhub_payload(trade_payload)
    assert len(events) == 2
    assert dlq == []
    assert events[0].symbol == "NVDA"
    assert events[1].conditions == []

    ping_events, ping_dlq = parse_finnhub_payload(json.dumps({"type": "ping"}))
    assert ping_events == []
    assert ping_dlq == []


def test_parse_malformed_payload_routes_to_dlq() -> None:
    events, dlq = parse_finnhub_payload("{not-valid-json")
    assert events == []
    assert len(dlq) == 1
    assert "Invalid message envelope" in dlq[0].error_reason


def test_simulator_deterministic_with_seed() -> None:
    sim1 = MarketTickSimulator(symbols=["AAPL", "BINANCE:BTCUSDT"], seed=42)
    sim2 = MarketTickSimulator(symbols=["AAPL", "BINANCE:BTCUSDT"], seed=42)

    ticks1 = [sim1.next_tick("AAPL", timestamp_ms=1733800000000) for _ in range(5)]
    ticks2 = [sim2.next_tick("AAPL", timestamp_ms=1733800000000) for _ in range(5)]

    assert [t.p for t in ticks1] == [t.p for t in ticks2]
    assert all(t.p > 0 and t.v > 0 for t in ticks1)


def test_kafka_publisher_and_backpressure_flush() -> None:
    fake = _FakeProducer({})
    publisher = KafkaMarketPublisher(
        bootstrap_servers="localhost:9092",
        client_id="test-client",
        raw_topic="market.trades.raw",
        dlq_topic="market.trades.dlq",
        producer_factory=lambda cfg: fake,
    )
    fake.raise_buffer_once = True

    event = MarketTradeEvent.from_finnhub_trade(
        FinnhubRawTrade(s="AAPL", p=230.0, v=10.0, t=1733800000000),
        source="simulator",
    )
    publisher.publish_trade(event)
    publisher.publish_dlq(
        DeadLetterEvent(raw_payload="bad", error_reason="parse error", source="finnhub_ws")
    )
    remaining = publisher.flush()

    assert remaining == 0
    assert fake.flushed >= 2
    assert len(fake.produced) == 2
    assert fake.produced[0][0] == "market.trades.raw"
    assert fake.produced[1][0] == "market.trades.dlq"


def test_dlq_replay_recovers_valid_and_skips_corrupt() -> None:
    from src.ingestion.dlq_replay import replay_dlq_messages

    fake = _FakeProducer({})
    publisher = KafkaMarketPublisher(
        bootstrap_servers="localhost:9092",
        client_id="replay-test",
        raw_topic="market.trades.raw",
        dlq_topic="market.trades.dlq",
        producer_factory=lambda cfg: fake,
    )

    recoverable = DeadLetterEvent(
        raw_payload=json.dumps({"s": "AAPL", "p": 225.5, "v": 10.0, "t": 1733800000000}),
        error_reason="transient schema mismatch",
        source="finnhub_ws",
    ).model_dump_json()
    corrupt = DeadLetterEvent(
        raw_payload="{bad-json",
        error_reason="corrupt",
        source="finnhub_ws",
    ).model_dump_json()

    stats = replay_dlq_messages([recoverable, corrupt], publisher=publisher, dry_run=False)
    assert stats.inspected == 2
    assert stats.replayed == 1
    assert stats.skipped == 1
    assert len(fake.produced) == 1
    assert fake.produced[0][0] == "market.trades.raw"


async def test_ingestion_service_simulator_and_ws_reconnect(monkeypatch: Any) -> None:
    import asyncio
    from unittest.mock import MagicMock

    from src.common.config import PipelineSettings
    from src.ingestion import finnhub_producer as prod_mod

    fake = _FakeProducer({})
    publisher = KafkaMarketPublisher(
        bootstrap_servers="localhost:9092",
        client_id="svc-test",
        raw_topic="market.trades.raw",
        dlq_topic="market.trades.dlq",
        producer_factory=lambda cfg: fake,
    )
    sim_settings = PipelineSettings(
        ingestion_mode="simulator",
        SYMBOLS="AAPL",
        simulator_tick_interval_sec=0.01,
    )
    sim_service = prod_mod.FinnhubIngestionService(settings=sim_settings, publisher=publisher)

    async def _stop_soon() -> None:
        await asyncio.sleep(0.05)
        sim_service.request_shutdown()

    await asyncio.gather(sim_service.run(), _stop_soon())
    assert any(topic == "market.trades.raw" for topic, *_ in fake.produced)

    # Test Finnhub WS ingestion path with subscribe, valid trade, DLQ, and clean stop
    ws_messages = [
        json.dumps(
            {
                "type": "trade",
                "data": [{"s": "AAPL", "p": 229.1, "v": 4.0, "t": 1733800001000, "c": ["1"]}],
            }
        ),
        "not-json",
    ]

    class _FakeWS:
        def __init__(self) -> None:
            self.sent: list[str] = []

        async def __aenter__(self) -> "_FakeWS":
            return self

        async def __aexit__(self, *args: object) -> None:
            return None

        async def send(self, msg: str) -> None:
            self.sent.append(msg)

        async def recv(self) -> str:
            if ws_messages:
                return ws_messages.pop(0)
            ws_service.request_shutdown()
            return json.dumps({"type": "ping"})

    fake_ws = _FakeWS()
    ws_settings = PipelineSettings(
        ingestion_mode="finnhub",
        finnhub_api_key="demo-key",
        SYMBOLS="AAPL",
    )
    ws_service = prod_mod.FinnhubIngestionService(settings=ws_settings, publisher=publisher)
    monkeypatch.setattr(prod_mod.websockets, "connect", MagicMock(return_value=fake_ws))

    await ws_service.run()
    assert json.loads(fake_ws.sent[0]) == {"type": "subscribe", "symbol": "AAPL"}
    assert any(topic == "market.trades.dlq" for topic, *_ in fake.produced)
