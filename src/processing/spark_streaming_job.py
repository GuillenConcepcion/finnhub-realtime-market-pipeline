"""Apache Spark Structured Streaming job reading Kafka and sinking to Cassandra & Kafka."""

import atexit
import os
import sys
from collections.abc import Iterable
from pathlib import Path
from typing import Any, Literal

import pyspark
import structlog
from prometheus_client import Counter, Gauge, start_http_server
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from src.common.config import PipelineSettings, get_settings
from src.common.logging import configure_logging
from src.processing.cassandra_repository import CassandraRepository
from src.processing.transforms import (
    compute_ohlcv_1m,
    detect_price_anomalies,
    parse_kafka_trade_stream,
)

logger = structlog.get_logger(__name__)

SPARK_KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}"

SPARK_BATCH_DURATION_SECONDS = Gauge(
    "spark_streaming_batch_duration_seconds",
    "Total trigger execution duration of the last Spark microbatch.",
    labelnames=("query_name",),
)
SPARK_INPUT_ROWS_PER_SEC = Gauge(
    "spark_streaming_input_rows_per_second",
    "Input ingestion rate observed by Spark Structured Streaming.",
    labelnames=("query_name",),
)
SPARK_PROCESSED_ROWS_PER_SEC = Gauge(
    "spark_streaming_processed_rows_per_second",
    "Processing throughput of Spark Structured Streaming.",
    labelnames=("query_name",),
)
SPARK_PROCESSED_ROWS_TOTAL = Counter(
    "spark_streaming_processed_rows_total",
    "Cumulative input rows processed by Spark Structured Streaming.",
    labelnames=("query_name",),
)

_WORKER_REPOS: dict[tuple[tuple[str, ...], int, str], CassandraRepository] = {}


def _get_worker_repository(
    hosts: tuple[str, ...],
    port: int,
    keyspace: str,
) -> CassandraRepository:
    """Lazily create and reuse one CassandraRepository per Spark executor process."""
    key = (hosts, port, keyspace)
    repo = _WORKER_REPOS.get(key)
    if repo is None:
        repo = CassandraRepository(hosts=list(hosts), port=port, keyspace=keyspace)
        repo.connect()
        _WORKER_REPOS[key] = repo
        atexit.register(repo.close)
    return repo


def _write_partition(
    partition: Iterable[Row],
    hosts: tuple[str, ...],
    port: int,
    keyspace: str,
    target: Literal["trades", "anomalies", "ohlcv"],
) -> None:
    """Write a single Spark partition directly from the executor to Cassandra."""
    rows = [row.asDict(recursive=True) for row in partition]
    if not rows:
        return
    repo = _get_worker_repository(hosts=hosts, port=port, keyspace=keyspace)
    if target == "trades":
        repo.upsert_trades(rows)
    elif target == "anomalies":
        repo.upsert_anomalies(rows)
    else:
        repo.upsert_ohlcv_1m(rows)


class SparkPrometheusListener(StreamingQueryListener):
    """Bridge Spark StreamingQueryListener progress events to Prometheus and structlog."""

    def onQueryStarted(self, event: Any) -> None:  # noqa: N802
        logger.info("spark_query_started", query_id=str(event.id), name=event.name)

    def onQueryProgress(self, event: Any) -> None:  # noqa: N802
        progress = event.progress
        query_name = getattr(progress, "name", None) or str(progress.id)
        num_rows = int(getattr(progress, "numInputRows", 0) or 0)
        input_rate = float(getattr(progress, "inputRowsPerSecond", 0.0) or 0.0)
        proc_rate = float(getattr(progress, "processedRowsPerSecond", 0.0) or 0.0)
        durations = getattr(progress, "durationMs", None) or {}
        trigger_ms = 0.0
        try:
            trigger_ms = float(durations.get("triggerExecution", 0.0))
        except Exception:
            trigger_ms = 0.0

        SPARK_BATCH_DURATION_SECONDS.labels(query_name=query_name).set(trigger_ms / 1000.0)
        SPARK_INPUT_ROWS_PER_SEC.labels(query_name=query_name).set(input_rate)
        SPARK_PROCESSED_ROWS_PER_SEC.labels(query_name=query_name).set(proc_rate)
        if num_rows > 0:
            SPARK_PROCESSED_ROWS_TOTAL.labels(query_name=query_name).inc(num_rows)

        logger.info(
            "spark_microbatch_progress",
            query_name=query_name,
            batch_id=int(getattr(progress, "batchId", -1)),
            num_input_rows=num_rows,
            trigger_duration_ms=trigger_ms,
        )

    def onQueryTerminated(self, event: Any) -> None:  # noqa: N802
        logger.warning(
            "spark_query_terminated",
            query_id=str(event.id),
            exception=getattr(event, "exception", None),
        )


def create_spark_session(settings: PipelineSettings) -> SparkSession:
    """Build a SparkSession configured with the Kafka structured streaming connector."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = (
        SparkSession.builder.appName(settings.spark_app_name)
        .master(settings.spark_master)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.streaming.forceDeleteTempFiles", "true")
    )

    prebundled_dir = Path("/opt/spark-jars")
    prebundled_jars = (
        sorted(str(p) for p in prebundled_dir.glob("*.jar")) if prebundled_dir.exists() else []
    )
    if prebundled_jars:
        builder = builder.config("spark.jars", ",".join(prebundled_jars))
    else:
        builder = builder.config("spark.jars.packages", SPARK_KAFKA_PACKAGE)

    return builder.getOrCreate()


def run_streaming_pipeline(settings: PipelineSettings) -> None:
    """Execute concurrent Spark streaming queries for raw ticks, anomalies, and 1m OHLCV."""
    start_http_server(settings.spark_metrics_port)
    logger.info("spark_prometheus_metrics_started", port=settings.spark_metrics_port)

    spark = create_spark_session(settings)
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(SparkPrometheusListener())

    hosts = tuple(settings.cassandra_hosts)
    port = settings.cassandra_port
    keyspace = settings.cassandra_keyspace
    zscore_threshold = settings.anomaly_zscore_threshold

    checkpoint_root = Path(settings.spark_checkpoint_dir)
    checkpoint_root.mkdir(parents=True, exist_ok=True)

    raw_kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", settings.kafka_topic_raw)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", str(settings.spark_max_offsets_per_trigger))
        .option("failOnDataLoss", "false")
        .load()
    )

    trades_df = parse_kafka_trade_stream(raw_kafka_df)
    ohlcv_df = compute_ohlcv_1m(trades_df, watermark_delay=settings.spark_watermark_delay)

    def write_trades_and_anomalies(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        cached = batch_df.cache()
        try:
            cached.foreachPartition(
                lambda part: _write_partition(part, hosts, port, keyspace, "trades")
            )
            anomalies_df = detect_price_anomalies(cached, zscore_threshold=zscore_threshold)
            anomalies_df.foreachPartition(
                lambda part: _write_partition(part, hosts, port, keyspace, "anomalies")
            )
            logger.info("processed_trades_microbatch", batch_id=batch_id)
        finally:
            cached.unpersist()

    def write_ohlcv_and_publish(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        batch_df.foreachPartition(
            lambda part: _write_partition(part, hosts, port, keyspace, "ohlcv")
        )
        logger.info("processed_ohlcv_microbatch", batch_id=batch_id)

    trades_query = (
        trades_df.writeStream.queryName("trades_cassandra")
        .outputMode("append")
        .foreachBatch(write_trades_and_anomalies)
        .option("checkpointLocation", str(checkpoint_root / "trades_cassandra"))
        .trigger(processingTime=settings.spark_trigger_interval)
        .start()
    )

    ohlcv_cassandra_query = (
        ohlcv_df.writeStream.queryName("ohlcv_cassandra")
        .outputMode("update")
        .foreachBatch(write_ohlcv_and_publish)
        .option("checkpointLocation", str(checkpoint_root / "ohlcv_cassandra"))
        .trigger(processingTime=settings.spark_trigger_interval)
        .start()
    )

    ohlcv_kafka_query = (
        ohlcv_df.select(
            F.col("symbol").cast("string").alias("key"),
            F.to_json(F.struct(*ohlcv_df.columns)).alias("value"),
        )
        .writeStream.queryName("ohlcv_kafka")
        .format("kafka")
        .outputMode("update")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("topic", settings.kafka_topic_candles)
        .option("checkpointLocation", str(checkpoint_root / "ohlcv_kafka"))
        .trigger(processingTime=settings.spark_trigger_interval)
        .start()
    )

    logger.info(
        "spark_streaming_queries_started",
        raw_topic=settings.kafka_topic_raw,
        candles_topic=settings.kafka_topic_candles,
        cassandra_keyspace=settings.cassandra_keyspace,
    )

    try:
        spark.streams.awaitAnyTermination()
    finally:
        for query in (trades_query, ohlcv_cassandra_query, ohlcv_kafka_query):
            if query.isActive:
                query.stop()
        for repo in _WORKER_REPOS.values():
            repo.close()
        _WORKER_REPOS.clear()
        spark.stop()


def main() -> None:
    """CLI entrypoint for Spark Structured Streaming worker."""
    settings = get_settings()
    configure_logging(level=settings.log_level, log_format=settings.log_format)
    run_streaming_pipeline(settings)


if __name__ == "__main__":
    main()
