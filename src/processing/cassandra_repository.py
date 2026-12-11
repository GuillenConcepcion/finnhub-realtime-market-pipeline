"""Cassandra data access layer with partition-grouped unlogged batch writes."""

import asyncio
from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import structlog
from cassandra.cluster import Cluster, Session
from cassandra.query import BatchStatement, BatchType, PreparedStatement, dict_factory

logger = structlog.get_logger(__name__)


def _to_utc_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value)
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    raise TypeError(f"Unsupported timestamp type: {type(value)!r}")


class CassandraRepository:
    """Thread-safe repository encapsulating writes and reads for `market_data`."""

    def __init__(
        self,
        hosts: list[str],
        port: int = 9042,
        keyspace: str = "market_data",
        session: Session | None = None,
    ) -> None:
        self.hosts = hosts
        self.port = port
        self.keyspace = keyspace
        self._cluster: Cluster | None = None
        self._session: Session | None = session
        self._prepared: dict[str, PreparedStatement] = {}

    def connect(self) -> Session:
        """Establish Cassandra cluster connection and prepare CQL statements."""
        if self._session is None:
            self._cluster = Cluster(contact_points=self.hosts, port=self.port)
            self._session = self._cluster.connect(self.keyspace)
            self._session.row_factory = dict_factory
            logger.info("cassandra_connected", hosts=self.hosts, keyspace=self.keyspace)
        self._prepare_statements(self._session)
        return self._session

    def _prepare_statements(self, session: Session) -> None:
        if self._prepared:
            return

        self._prepared["insert_trade"] = session.prepare(
            """
            INSERT INTO trades_by_symbol (
                symbol, trade_date, event_time, trade_id,
                price, volume, conditions, source, ingested_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
        )
        self._prepared["insert_ohlcv"] = session.prepare(
            """
            INSERT INTO ohlcv_1m_by_symbol (
                symbol, trade_date, window_start, window_end,
                open_price, high_price, low_price, close_price,
                total_volume, vwap, trade_count, price_stddev
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
        )
        self._prepared["insert_anomaly"] = session.prepare(
            """
            INSERT INTO market_anomalies (
                symbol, trade_date, detected_at, trade_id,
                price, baseline_vwap, price_stddev, z_score, severity
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
        )
        self._prepared["select_trades"] = session.prepare(
            """
            SELECT symbol, trade_date, event_time, trade_id, price, volume, conditions, source
            FROM trades_by_symbol
            WHERE symbol = ? AND trade_date = ?
            LIMIT ?
            """
        )
        self._prepared["select_ohlcv"] = session.prepare(
            """
            SELECT symbol, trade_date, window_start, window_end,
                   open_price, high_price, low_price, close_price,
                   total_volume, vwap, trade_count, price_stddev
            FROM ohlcv_1m_by_symbol
            WHERE symbol = ? AND trade_date = ?
            LIMIT ?
            """
        )
        self._prepared["select_anomalies"] = session.prepare(
            """
            SELECT symbol, trade_date, detected_at, trade_id,
                   price, baseline_vwap, price_stddev, z_score, severity
            FROM market_anomalies
            WHERE symbol = ? AND trade_date = ?
            LIMIT ?
            """
        )

    def _execute_partition_batches(
        self,
        stmt_name: str,
        rows: Iterable[Mapping[str, Any]],
        param_builder: Any,
        max_batch_size: int = 50,
    ) -> int:
        session = self.connect()
        stmt = self._prepared[stmt_name]
        grouped: dict[tuple[str, str], list[tuple[Any, ...]]] = defaultdict(list)

        total = 0
        for row in rows:
            key = (str(row["symbol"]), str(row["trade_date"]))
            grouped[key].append(param_builder(row))
            total += 1

        for params_list in grouped.values():
            for idx in range(0, len(params_list), max_batch_size):
                chunk = params_list[idx : idx + max_batch_size]
                batch = BatchStatement(batch_type=BatchType.UNLOGGED)
                for params in chunk:
                    batch.add(stmt, params)
                session.execute(batch)

        return total

    def upsert_trades(self, rows: Iterable[Mapping[str, Any]]) -> int:
        """Idempotently write raw normalized trades using partition-scoped batches."""
        return self._execute_partition_batches(
            stmt_name="insert_trade",
            rows=rows,
            param_builder=lambda r: (
                str(r["symbol"]),
                str(r["trade_date"]),
                _to_utc_datetime(r["event_time"]),
                str(r["trade_id"]),
                float(r["price"]),
                float(r["volume"]),
                list(r.get("conditions") or []),
                str(r.get("source", "finnhub_ws")),
                _to_utc_datetime(r["ingested_at"]),
            ),
        )

    def upsert_ohlcv_1m(self, rows: Iterable[Mapping[str, Any]]) -> int:
        """Idempotently write 1-minute OHLCV + VWAP bars."""
        return self._execute_partition_batches(
            stmt_name="insert_ohlcv",
            rows=rows,
            param_builder=lambda r: (
                str(r["symbol"]),
                str(r["trade_date"]),
                _to_utc_datetime(r["window_start"]),
                _to_utc_datetime(r["window_end"]),
                float(r["open_price"]),
                float(r["high_price"]),
                float(r["low_price"]),
                float(r["close_price"]),
                float(r["total_volume"]),
                float(r["vwap"]),
                int(r["trade_count"]),
                float(r["price_stddev"]),
            ),
        )

    def upsert_anomalies(self, rows: Iterable[Mapping[str, Any]]) -> int:
        """Idempotently write detected statistical price anomalies."""
        return self._execute_partition_batches(
            stmt_name="insert_anomaly",
            rows=rows,
            param_builder=lambda r: (
                str(r["symbol"]),
                str(r["trade_date"]),
                _to_utc_datetime(r["detected_at"]),
                str(r["trade_id"]),
                float(r["price"]),
                float(r["baseline_vwap"]),
                float(r["price_stddev"]),
                float(r["z_score"]),
                str(r["severity"]),
            ),
        )

    def _resolve_trade_buckets(self, trade_date: str | None, days_back: int = 2) -> list[str]:
        if trade_date is not None:
            return [trade_date]
        now_utc = datetime.now(tz=UTC)
        return [
            (now_utc - timedelta(days=offset)).strftime("%Y-%m-%d") for offset in range(days_back)
        ]

    def _fetch_across_buckets(
        self,
        stmt_name: str,
        symbol: str,
        trade_date: str | None,
        limit: int,
    ) -> list[dict[str, Any]]:
        session = self.connect()
        stmt = self._prepared[stmt_name]
        rows: list[dict[str, Any]] = []
        for bucket in self._resolve_trade_buckets(trade_date):
            remaining = limit - len(rows)
            if remaining <= 0:
                break
            result = session.execute(stmt, (symbol, bucket, remaining))
            rows.extend(list(result))
            if len(rows) >= limit:
                break
        return rows[:limit]

    async def _execute_async(
        self,
        session: Session,
        stmt: PreparedStatement,
        params: tuple[Any, ...],
    ) -> list[dict[str, Any]]:
        if not hasattr(session, "execute_async"):
            return list(session.execute(stmt, params))

        loop = asyncio.get_running_loop()
        future: asyncio.Future[list[dict[str, Any]]] = loop.create_future()
        response_future = session.execute_async(stmt, params)

        def _on_success(result: Any) -> None:
            if not future.done():
                loop.call_soon_threadsafe(future.set_result, list(result))

        def _on_error(exc: Exception) -> None:
            if not future.done():
                loop.call_soon_threadsafe(future.set_exception, exc)

        response_future.add_callbacks(_on_success, _on_error)
        return await future

    async def _fetch_across_buckets_async(
        self,
        stmt_name: str,
        symbol: str,
        trade_date: str | None,
        limit: int,
    ) -> list[dict[str, Any]]:
        session = self.connect()
        stmt = self._prepared[stmt_name]
        rows: list[dict[str, Any]] = []
        for bucket in self._resolve_trade_buckets(trade_date):
            remaining = limit - len(rows)
            if remaining <= 0:
                break
            chunk = await self._execute_async(session, stmt, (symbol, bucket, remaining))
            rows.extend(chunk)
            if len(rows) >= limit:
                break
        return rows[:limit]

    def fetch_recent_trades(
        self,
        symbol: str,
        trade_date: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Query latest raw trade ticks for a symbol across recent UTC date buckets."""
        return self._fetch_across_buckets("select_trades", symbol, trade_date, limit)

    async def fetch_recent_trades_async(
        self,
        symbol: str,
        trade_date: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Asynchronously query latest raw trade ticks for a symbol."""
        return await self._fetch_across_buckets_async("select_trades", symbol, trade_date, limit)

    def fetch_ohlcv_1m(
        self,
        symbol: str,
        trade_date: str | None = None,
        limit: int = 120,
    ) -> list[dict[str, Any]]:
        """Query latest 1-minute OHLCV + VWAP candles across recent UTC date buckets."""
        return self._fetch_across_buckets("select_ohlcv", symbol, trade_date, limit)

    async def fetch_ohlcv_1m_async(
        self,
        symbol: str,
        trade_date: str | None = None,
        limit: int = 120,
    ) -> list[dict[str, Any]]:
        """Asynchronously query latest 1-minute OHLCV + VWAP candles."""
        return await self._fetch_across_buckets_async("select_ohlcv", symbol, trade_date, limit)

    def fetch_anomalies(
        self,
        symbol: str,
        trade_date: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """Query recent statistical price anomalies across recent UTC date buckets."""
        return self._fetch_across_buckets("select_anomalies", symbol, trade_date, limit)

    async def fetch_anomalies_async(
        self,
        symbol: str,
        trade_date: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """Asynchronously query recent statistical price anomalies."""
        return await self._fetch_across_buckets_async("select_anomalies", symbol, trade_date, limit)

    def close(self) -> None:
        """Shutdown Cassandra cluster connection cleanly."""
        if self._cluster is not None:
            self._cluster.shutdown()
            self._cluster = None
            self._session = None
            self._prepared.clear()
