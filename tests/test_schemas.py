"""Unit tests for Pydantic v2 schemas and PipelineSettings."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import ValidationError

from src.common.config import PipelineSettings
from src.common.schemas import FinnhubRawTrade, MarketTradeEvent


def test_market_trade_event_deterministic_id() -> None:
    raw = FinnhubRawTrade(s="AAPL", p=228.5, v=15.0, t=1733800000123, c=["1"])
    ts = datetime(2025, 12, 10, 12, 0, 0, tzinfo=UTC)

    ev1 = MarketTradeEvent.from_finnhub_trade(raw, source="finnhub_ws", ingested_at=ts)
    ev2 = MarketTradeEvent.from_finnhub_trade(raw, source="finnhub_ws", ingested_at=ts)

    assert ev1.trade_id == ev2.trade_id
    assert len(ev1.trade_id) == 32
    assert ev1.symbol == "AAPL"
    assert ev1.trade_date == "2024-12-10"


def test_invalid_price_rejected() -> None:
    with pytest.raises(ValidationError):
        FinnhubRawTrade(s="AAPL", p=-10.0, v=5.0, t=1733800000000)


def test_settings_ingestion_mode_resolution() -> None:
    sim_settings = PipelineSettings(finnhub_api_key="", ingestion_mode="auto")
    assert sim_settings.resolved_ingestion_mode == "simulator"

    live_settings = PipelineSettings(finnhub_api_key="demo-token", ingestion_mode="auto")
    assert live_settings.resolved_ingestion_mode == "finnhub"

    forced_sim = PipelineSettings(finnhub_api_key="demo-token", ingestion_mode="simulator")
    assert forced_sim.resolved_ingestion_mode == "simulator"


def test_market_trade_event_matches_json_schema_contract() -> None:
    schema_path = Path(__file__).resolve().parents[1] / "schemas" / "market_trade.schema.json"
    canonical = json.loads(schema_path.read_text(encoding="utf-8"))
    generated = MarketTradeEvent.model_json_schema()

    assert set(canonical["properties"].keys()) == set(generated["properties"].keys())
    assert set(canonical["required"]).issubset(set(generated["properties"].keys()))
