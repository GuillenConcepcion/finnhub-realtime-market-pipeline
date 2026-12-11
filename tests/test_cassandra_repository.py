"""Unit tests for CassandraRepository partition-scoped batching and queries."""

from datetime import UTC, datetime
from typing import Any

from cassandra.query import BoundStatement, PreparedStatement

from src.processing.cassandra_repository import CassandraRepository


class _FakePreparedStatement(PreparedStatement):
    def __init__(self, query: str) -> None:
        super().__init__(
            column_metadata=[],
            query_id=b"fake_id",
            routing_key_indexes=[],
            query=query,
            keyspace="market_data",
            protocol_version=4,
            result_metadata=[],
            result_metadata_id=None,
        )

    def bind(self, values: Any) -> BoundStatement:
        bound = BoundStatement(self)
        bound.values = values
        return bound


class _FakeSession:
    def __init__(self) -> None:
        self.row_factory: Any = None
        self.executed: list[Any] = []
        self.canned_rows: list[dict[str, Any]] = []

    def prepare(self, query: str) -> _FakePreparedStatement:
        return _FakePreparedStatement(query)

    def execute(self, statement: Any, parameters: Any = None) -> list[dict[str, Any]]:
        self.executed.append((statement, parameters))
        return self.canned_rows


def test_upsert_trades_groups_batches_by_partition_key() -> None:
    session = _FakeSession()
    repo = CassandraRepository(hosts=["localhost"], session=session)  # type: ignore[arg-type]

    now = datetime(2025, 12, 10, 12, 0, 0, tzinfo=UTC)
    rows = [
        {
            "symbol": "AAPL",
            "trade_date": "2025-12-10",
            "event_time": now,
            "trade_id": "t1",
            "price": 229.1,
            "volume": 10.0,
            "conditions": ["1"],
            "source": "simulator",
            "ingested_at": now,
        },
        {
            "symbol": "AAPL",
            "trade_date": "2025-12-10",
            "event_time": now,
            "trade_id": "t2",
            "price": 229.2,
            "volume": 5.0,
            "conditions": [],
            "source": "simulator",
            "ingested_at": now,
        },
        {
            "symbol": "MSFT",
            "trade_date": "2025-12-10",
            "event_time": now,
            "trade_id": "t3",
            "price": 425.0,
            "volume": 8.0,
            "conditions": [],
            "source": "simulator",
            "ingested_at": now,
        },
    ]

    count = repo.upsert_trades(rows)
    assert count == 3
    # Two distinct partition keys ((AAPL, 2025-12-10) and (MSFT, 2025-12-10)) -> 2 unlogged batches
    assert len(session.executed) == 2


def test_fetch_ohlcv_passes_expected_parameters() -> None:
    session = _FakeSession()
    session.canned_rows = [{"symbol": "NVDA", "close_price": 140.0}]
    repo = CassandraRepository(hosts=["localhost"], session=session)  # type: ignore[arg-type]

    result = repo.fetch_ohlcv_1m(symbol="NVDA", trade_date="2025-12-10", limit=30)
    assert len(result) == 1
    assert session.executed[-1][1] == ("NVDA", "2025-12-10", 30)


def test_upsert_ohlcv_and_anomalies() -> None:
    session = _FakeSession()
    repo = CassandraRepository(hosts=["localhost"], session=session)  # type: ignore[arg-type]
    now = datetime(2025, 12, 10, 12, 0, 0, tzinfo=UTC)

    ohlcv_count = repo.upsert_ohlcv_1m(
        [
            {
                "symbol": "NVDA",
                "trade_date": "2025-12-10",
                "window_start": now,
                "window_end": now,
                "open_price": 138.0,
                "high_price": 140.0,
                "low_price": 137.5,
                "close_price": 139.5,
                "total_volume": 500.0,
                "vwap": 139.0,
                "trade_count": 20,
                "price_stddev": 0.6,
            }
        ]
    )
    anomaly_count = repo.upsert_anomalies(
        [
            {
                "symbol": "NVDA",
                "trade_date": "2025-12-10",
                "detected_at": now,
                "trade_id": "t_anom",
                "price": 150.0,
                "baseline_vwap": 139.0,
                "price_stddev": 1.2,
                "z_score": 9.16,
                "severity": "HIGH",
            }
        ]
    )

    assert ohlcv_count == 1
    assert anomaly_count == 1
    assert len(session.executed) == 2


async def test_fetch_cross_midnight_and_async_fallback() -> None:
    class _BucketSession(_FakeSession):
        def execute(self, statement: Any, parameters: Any = None) -> list[dict[str, Any]]:
            self.executed.append((statement, parameters))
            _, bucket, _ = parameters
            today = datetime.now(tz=UTC).strftime("%Y-%m-%d")
            if bucket == today:
                return [{"symbol": "AAPL", "close_price": 230.0}]
            return [{"symbol": "AAPL", "close_price": 229.0}]

    session = _BucketSession()
    repo = CassandraRepository(hosts=["localhost"], session=session)  # type: ignore[arg-type]

    rows = await repo.fetch_ohlcv_1m_async(symbol="AAPL", limit=2)
    assert len(rows) == 2
    assert len(session.executed) == 2


async def test_cassandra_execute_async_callbacks_and_datetime_parsing() -> None:
    import pytest

    from src.processing.cassandra_repository import _to_utc_datetime

    iso_dt = _to_utc_datetime("2025-12-10T12:00:00")
    assert iso_dt.tzinfo == UTC
    with pytest.raises(TypeError):
        _to_utc_datetime(12345)

    class _FakeResponseFuture:
        def add_callbacks(self, on_success: Any, on_error: Any) -> None:
            on_success([{"symbol": "NVDA", "z_score": 3.1}])

    class _AsyncSession(_FakeSession):
        def execute_async(self, statement: Any, parameters: Any = None) -> _FakeResponseFuture:
            self.executed.append((statement, parameters))
            return _FakeResponseFuture()

    session = _AsyncSession()
    repo = CassandraRepository(hosts=["localhost"], session=session)  # type: ignore[arg-type]
    anomalies = await repo.fetch_anomalies_async(symbol="NVDA", trade_date="2025-12-10", limit=5)
    assert len(anomalies) == 1
    assert anomalies[0]["z_score"] == 3.1
