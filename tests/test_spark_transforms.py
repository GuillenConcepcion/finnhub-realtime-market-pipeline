"""Unit tests for PySpark Structured Streaming schema and transformations."""

import json
import os
import sys

import pytest
from pyspark.sql import SparkSession

from src.processing.transforms import (
    TRADE_EVENT_SCHEMA,
    compute_ohlcv_1m,
    detect_price_anomalies,
    parse_kafka_trade_stream,
)


def test_trade_event_schema_fields() -> None:
    field_names = [f.name for f in TRADE_EVENT_SCHEMA.fields]
    assert field_names == [
        "trade_id",
        "symbol",
        "price",
        "volume",
        "event_timestamp_ms",
        "event_time_iso",
        "trade_date",
        "conditions",
        "source",
        "ingested_at_iso",
    ]


@pytest.fixture(scope="module")
def spark_session() -> SparkSession:
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    try:
        spark = (
            SparkSession.builder.appName("FinnhubSparkUnitTests")
            .master("local[1]")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )
        return spark
    except Exception as exc:
        pytest.skip(f"Local Spark JVM unavailable in this environment: {exc}")


def test_spark_ohlcv_and_anomaly_transforms(spark_session: SparkSession) -> None:
    base_ms = 1733832000000  # 2024-12-10T12:00:00Z
    payloads = [
        (
            json.dumps(
                {
                    "trade_id": f"id_{idx}",
                    "symbol": "AAPL",
                    "price": price,
                    "volume": vol,
                    "event_timestamp_ms": base_ms + idx * 1000,
                    "event_time_iso": "2024-12-10T12:00:00+00:00",
                    "trade_date": "2024-12-10",
                    "conditions": ["1"],
                    "source": "simulator",
                    "ingested_at_iso": "2024-12-10T12:00:01+00:00",
                }
            ),
        )
        for idx, (price, vol) in enumerate(
            [
                (100.0, 10.0),
                (100.2, 10.0),
                (99.9, 10.0),
                (100.1, 10.0),
                (100.0, 10.0),
                (100.1, 10.0),
                (100.0, 10.0),
                (100.2, 10.0),
                (100.0, 10.0),
                (125.0, 5.0),
            ]
        )
    ]

    kafka_df = spark_session.createDataFrame(payloads, schema=["value"])
    trades_df = parse_kafka_trade_stream(kafka_df)
    assert trades_df.count() == 10

    ohlcv_df = compute_ohlcv_1m(trades_df).collect()
    assert len(ohlcv_df) == 1
    bar = ohlcv_df[0]
    assert bar["open_price"] == 100.0
    assert bar["high_price"] == 125.0
    assert bar["low_price"] == 99.9
    assert bar["close_price"] == 125.0
    assert bar["trade_count"] == 10

    anomalies = detect_price_anomalies(trades_df, zscore_threshold=2.5).collect()
    assert len(anomalies) == 1
    assert anomalies[0]["price"] == 125.0
    assert anomalies[0]["severity"] in {"MEDIUM", "HIGH"}


def test_spark_prometheus_listener_updates_metrics() -> None:
    from types import SimpleNamespace

    from src.processing.spark_streaming_job import (
        SPARK_BATCH_DURATION_SECONDS,
        SparkPrometheusListener,
    )

    listener = SparkPrometheusListener()
    progress = SimpleNamespace(
        id="q1",
        name="trades_cassandra",
        batchId=7,
        numInputRows=42,
        inputRowsPerSecond=12.5,
        processedRowsPerSecond=25.0,
        durationMs={"triggerExecution": 1500},
    )
    listener.onQueryProgress(SimpleNamespace(progress=progress))
    metric_val = SPARK_BATCH_DURATION_SECONDS.labels(query_name="trades_cassandra")._value.get()
    assert metric_val == pytest.approx(1.5)

    listener.onQueryStarted(SimpleNamespace(id="q1", name="trades_cassandra"))
    listener.onQueryTerminated(SimpleNamespace(id="q1", exception=None))


def test_spark_ohlcv_deterministic_tie_break_on_equal_timestamps(
    spark_session: SparkSession,
) -> None:
    base_ms = 1733832000000
    payloads = [
        (
            json.dumps(
                {
                    "trade_id": tid,
                    "symbol": "NVDA",
                    "price": price,
                    "volume": 5.0,
                    "event_timestamp_ms": base_ms,
                    "event_time_iso": "2024-12-10T12:00:00+00:00",
                    "trade_date": "2024-12-10",
                    "conditions": ["1"],
                    "source": "simulator",
                    "ingested_at_iso": "2024-12-10T12:00:01+00:00",
                }
            ),
        )
        for tid, price in [("001_first", 142.0), ("002_second", 138.0)]
    ]
    df = parse_kafka_trade_stream(spark_session.createDataFrame(payloads, schema=["value"]))
    bars = compute_ohlcv_1m(df).collect()
    assert len(bars) == 1
    assert bars[0]["open_price"] == 142.0
    assert bars[0]["close_price"] == 138.0


def test_spark_write_partition_routes_to_repository(monkeypatch: pytest.MonkeyPatch) -> None:
    from pyspark.sql import Row

    from src.processing import spark_streaming_job as job_mod

    class _StubRepo:
        def __init__(self) -> None:
            self.calls: list[str] = []

        def upsert_trades(self, rows: list[dict[str, object]]) -> int:
            self.calls.append(f"trades:{len(rows)}")
            return len(rows)

        def upsert_ohlcv_1m(self, rows: list[dict[str, object]]) -> int:
            self.calls.append(f"ohlcv:{len(rows)}")
            return len(rows)

        def upsert_anomalies(self, rows: list[dict[str, object]]) -> int:
            self.calls.append(f"anomalies:{len(rows)}")
            return len(rows)

    stub = _StubRepo()
    monkeypatch.setattr(job_mod, "_get_worker_repository", lambda **_: stub)

    rows = [Row(symbol="AAPL", price=200.0)]
    job_mod._write_partition(iter(rows), ("localhost",), 9042, "market_data", "trades")
    job_mod._write_partition(iter(rows), ("localhost",), 9042, "market_data", "ohlcv")
    job_mod._write_partition(iter(rows), ("localhost",), 9042, "market_data", "anomalies")
    assert stub.calls == ["trades:1", "ohlcv:1", "anomalies:1"]
