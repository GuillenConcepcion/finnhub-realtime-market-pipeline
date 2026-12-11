"""Deterministic Geometric Brownian Motion (GBM) market tick simulator."""

import math
import random
import time
from collections.abc import Iterator

from src.common.schemas import FinnhubRawTrade

DEFAULT_SEED_PRICES: dict[str, float] = {
    "AAPL": 228.50,
    "MSFT": 425.10,
    "NVDA": 138.40,
    "AMZN": 205.75,
    "GOOGL": 176.30,
    "BINANCE:BTCUSDT": 96500.00,
    "BINANCE:ETHUSDT": 3420.00,
}


class MarketTickSimulator:
    """Generates realistic synthetic Finnhub trade ticks for demos and off-hours testing."""

    def __init__(
        self,
        symbols: list[str],
        seed: int | None = None,
        volatility: float = 0.0025,
        anomaly_probability: float = 0.015,
    ) -> None:
        if not symbols:
            raise ValueError("At least one ticker symbol must be provided.")
        self.symbols = symbols
        self._rng = random.Random(seed)
        self.volatility = volatility
        self.anomaly_probability = anomaly_probability
        self._prices: dict[str, float] = {
            sym: DEFAULT_SEED_PRICES.get(sym, round(50.0 + self._rng.uniform(10.0, 250.0), 2))
            for sym in symbols
        }
        self._anchors: dict[str, float] = dict(self._prices)

    def next_tick(self, symbol: str, timestamp_ms: int | None = None) -> FinnhubRawTrade:
        """Advance simulated price via mean-reverting GBM with occasional volatility spikes."""
        current = self._prices[symbol]
        anchor = self._anchors[symbol]
        dt = 1.0 / 252.0
        shock = self._rng.gauss(0.0, 1.0)

        # Inject controlled price/volume jumps so downstream anomaly detection fires in demos
        is_anomaly = self._rng.random() < self.anomaly_probability
        jump = (
            self._rng.choice([-1.0, 1.0]) * self._rng.uniform(0.015, 0.035) if is_anomaly else 0.0
        )

        # Gentle Ornstein-Uhlenbeck pull keeps multi-hour simulated demos within realistic bands
        ou_pull = 0.002 * math.log(anchor / max(current, 1e-6))
        log_return = (
            (-0.5 * self.volatility**2) * dt + self.volatility * math.sqrt(dt) * shock + ou_pull
        )
        new_price = max(0.01, round(current * math.exp(log_return + jump), 4))
        self._prices[symbol] = new_price

        base_volume = 5.0 if "BINANCE:" in symbol else 100.0
        volume_multiplier = (
            self._rng.uniform(4.0, 10.0) if is_anomaly else self._rng.uniform(0.1, 2.5)
        )
        volume = round(base_volume * volume_multiplier, 4)

        ts_ms = timestamp_ms if timestamp_ms is not None else int(time.time() * 1000)
        return FinnhubRawTrade(
            s=symbol,
            p=new_price,
            v=volume,
            t=ts_ms,
            c=["1"] if not is_anomaly else ["1", "ANOMALY_BURST"],
        )

    def stream(self, interval_sec: float = 0.25) -> Iterator[list[FinnhubRawTrade]]:
        """Yield continuous batches of synthetic trades across configured symbols."""
        while True:
            now_ms = int(time.time() * 1000)
            batch = [self.next_tick(sym, timestamp_ms=now_ms) for sym in self.symbols]
            yield batch
            time.sleep(interval_sec)
