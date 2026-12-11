"""Pydantic v2 data contracts for Finnhub raw messages, normalized trades, and DLQ events."""

import hashlib
from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class FinnhubRawTrade(BaseModel):
    """Single trade tick inside a Finnhub WebSocket 'trade' message."""

    model_config = ConfigDict(extra="ignore")

    s: str = Field(..., min_length=1, description="Ticker symbol")
    p: float = Field(..., gt=0.0, description="Last trade price")
    v: float = Field(..., ge=0.0, description="Trade volume")
    t: int = Field(..., ge=0, description="UNIX epoch timestamp in milliseconds")
    c: list[str] = Field(default_factory=list, description="Trade condition codes")

    @field_validator("c", mode="before")
    @classmethod
    def _coerce_conditions(cls, value: Any) -> list[str]:
        if value is None:
            return []
        return [str(item) for item in value]


class FinnhubWSMessage(BaseModel):
    """Envelope sent over Finnhub WebSocket."""

    model_config = ConfigDict(extra="ignore")

    type: str
    data: list[FinnhubRawTrade] = Field(default_factory=list)


class MarketTradeEvent(BaseModel):
    """Canonical normalized trade event published to Kafka `market.trades.raw`."""

    model_config = ConfigDict(extra="forbid")

    trade_id: str = Field(..., min_length=16)
    symbol: str = Field(..., min_length=1)
    price: float = Field(..., gt=0.0)
    volume: float = Field(..., ge=0.0)
    event_timestamp_ms: int = Field(..., ge=0)
    event_time_iso: str
    trade_date: str = Field(..., pattern=r"^\d{4}-\d{2}-\d{2}$")
    conditions: list[str] = Field(default_factory=list)
    source: Literal["finnhub_ws", "simulator"]
    ingested_at_iso: str

    @classmethod
    def from_finnhub_trade(
        cls,
        raw: FinnhubRawTrade,
        source: Literal["finnhub_ws", "simulator"] = "finnhub_ws",
        ingested_at: datetime | None = None,
    ) -> "MarketTradeEvent":
        """Normalize a raw Finnhub trade tick and compute a deterministic idempotent ID."""
        now_utc = ingested_at or datetime.now(tz=UTC)
        event_dt = datetime.fromtimestamp(raw.t / 1000.0, tz=UTC)
        digest_input = f"{raw.s}|{raw.t}|{raw.p:.8f}|{raw.v:.8f}|{','.join(raw.c)}"
        trade_id = hashlib.sha256(digest_input.encode("utf-8")).hexdigest()[:32]

        return cls(
            trade_id=trade_id,
            symbol=raw.s.strip(),
            price=raw.p,
            volume=raw.v,
            event_timestamp_ms=raw.t,
            event_time_iso=event_dt.isoformat(),
            trade_date=event_dt.strftime("%Y-%m-%d"),
            conditions=raw.c,
            source=source,
            ingested_at_iso=now_utc.isoformat(),
        )


class DeadLetterEvent(BaseModel):
    """Error envelope routed to Kafka `market.trades.dlq` on contract violations."""

    raw_payload: str
    error_reason: str
    source: str
    failed_at_iso: str = Field(default_factory=lambda: datetime.now(tz=UTC).isoformat())
