"""Centralized configuration using pydantic-settings."""

from functools import lru_cache
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class PipelineSettings(BaseSettings):
    """Typed environment settings shared across ingestion, processing, and serving layers."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
        populate_by_name=True,
    )

    # Finnhub & Ingestion
    finnhub_api_key: str = Field(default="", description="Finnhub API token")
    ingestion_mode: Literal["auto", "finnhub", "simulator"] = Field(
        default="auto",
        description="auto selects finnhub when API key is present, otherwise simulator.",
    )
    finnhub_ws_url: str = Field(default="wss://ws.finnhub.io")
    symbols_raw: str = Field(
        default="AAPL,MSFT,NVDA,AMZN,BINANCE:BTCUSDT,BINANCE:ETHUSDT",
        validation_alias="SYMBOLS",
    )
    simulator_tick_interval_sec: float = Field(default=0.25, gt=0.0)
    producer_metrics_port: int = Field(default=8000, ge=1, le=65535)

    # Kafka
    kafka_bootstrap_servers: str = Field(default="localhost:9092")
    kafka_topic_raw: str = Field(default="market.trades.raw")
    kafka_topic_dlq: str = Field(default="market.trades.dlq")
    kafka_topic_candles: str = Field(default="market.candles.1m")
    kafka_client_id: str = Field(default="finnhub-market-producer")

    # Spark Structured Streaming
    spark_app_name: str = Field(default="FinnhubMarketStreamProcessor")
    spark_master: str = Field(default="local[*]")
    spark_checkpoint_dir: str = Field(default="/tmp/finnhub-pipeline/checkpoints")
    spark_watermark_delay: str = Field(default="10 seconds")
    spark_trigger_interval: str = Field(default="5 seconds")
    spark_max_offsets_per_trigger: int = Field(default=5000, ge=100, le=500_000)
    spark_metrics_port: int = Field(default=8001, ge=1, le=65535)
    anomaly_zscore_threshold: float = Field(default=2.5, gt=0.0)

    # Cassandra
    cassandra_hosts_raw: str = Field(default="localhost", validation_alias="CASSANDRA_HOSTS")
    cassandra_port: int = Field(default=9042, ge=1, le=65535)
    cassandra_keyspace: str = Field(default="market_data")
    cassandra_replication_factor: int = Field(default=1, ge=1)

    # Serving API & Observability
    serving_api_host: str = Field(default="0.0.0.0")
    serving_api_port: int = Field(default=8080, ge=1, le=65535)
    log_level: str = Field(default="INFO")
    log_format: Literal["json", "console"] = Field(default="json")

    @field_validator("log_level")
    @classmethod
    def _normalize_log_level(cls, value: str) -> str:
        return value.strip().upper()

    @property
    def symbols(self) -> list[str]:
        """Return deduplicated, non-empty ticker symbols."""
        items = [s.strip() for s in self.symbols_raw.split(",") if s.strip()]
        return list(dict.fromkeys(items))

    @property
    def cassandra_hosts(self) -> list[str]:
        """Return Cassandra contact points as a list."""
        return [h.strip() for h in self.cassandra_hosts_raw.split(",") if h.strip()]

    @property
    def resolved_ingestion_mode(self) -> Literal["finnhub", "simulator"]:
        """Resolve effective ingestion mode from explicit mode and API key presence."""
        if self.ingestion_mode == "finnhub":
            return "finnhub"
        if self.ingestion_mode == "simulator":
            return "simulator"
        return "finnhub" if bool(self.finnhub_api_key.strip()) else "simulator"


@lru_cache(maxsize=1)
def get_settings() -> PipelineSettings:
    """Return cached singleton settings instance."""
    return PipelineSettings()
