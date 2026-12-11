"""Pure, leakage-free financial microstructure feature engineering.

This module is the single source of truth for both offline ML training /
backtesting and online FastAPI inference, eliminating training-serving skew.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from typing import Any

import numpy as np
import pandas as pd

from src.ingestion.simulator import MarketTickSimulator

ANOMALY_FEATURE_COLUMNS: list[str] = [
    "abs_log_return_1m",
    "range_pct",
    "vwap_deviation_pct",
    "volume_ratio_5m",
    "intra_bar_cv",
    "realized_vol_5m",
]

VOLATILITY_FEATURE_COLUMNS: list[str] = [
    "abs_log_return_1m",
    "range_pct",
    "vwap_deviation_pct",
    "volume_ratio_5m",
    "intra_bar_cv",
    "realized_vol_5m",
    "realized_vol_15m",
    "rsi_14",
    "return_lag_1",
    "vol_lag_1",
]


def _compute_rsi(series: pd.Series, window: int = 14) -> pd.Series:
    delta = series.diff()
    gains = delta.clip(lower=0.0)
    losses = (-delta).clip(lower=0.0)
    avg_gain = gains.ewm(alpha=1.0 / window, min_periods=1, adjust=False).mean()
    avg_loss = losses.ewm(alpha=1.0 / window, min_periods=1, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0.0, np.nan)
    rsi = 100.0 - (100.0 / (1.0 + rs))
    return rsi.fillna(50.0).clip(0.0, 100.0)


def compute_bar_features(bars: Iterable[Mapping[str, Any]] | pd.DataFrame) -> pd.DataFrame:
    """Transform chronological 1-minute OHLCV+VWAP bars into ML-ready features.

    All rolling windows and lags are strictly causal (backward-looking only) so
    no future information leaks into online scoring or offline evaluation.
    """
    df = bars.copy() if isinstance(bars, pd.DataFrame) else pd.DataFrame(list(bars))
    if df.empty:
        return df

    df = df.copy()
    if "window_start" in df.columns:
        df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
        sort_cols = ["symbol", "window_start"] if "symbol" in df.columns else ["window_start"]
        df = df.sort_values(sort_cols).reset_index(drop=True)

    numeric_cols = [
        "open_price",
        "high_price",
        "low_price",
        "close_price",
        "total_volume",
        "vwap",
        "price_stddev",
    ]
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    eps = 1e-9
    group_key = df["symbol"] if "symbol" in df.columns else pd.Series("DEFAULT", index=df.index)

    def _featurize_group(g: pd.DataFrame) -> pd.DataFrame:
        g = g.copy()
        safe_vwap = g["vwap"].where(g["vwap"] > eps, g["close_price"]).clip(lower=eps)
        prev_close = g["close_price"].shift(1).where(lambda s: s > eps, g["open_price"])
        log_ret = np.log((g["close_price"].clip(lower=eps)) / prev_close.clip(lower=eps))

        g["log_return_1m"] = log_ret.fillna(0.0)
        g["abs_log_return_1m"] = g["log_return_1m"].abs()
        g["range_pct"] = ((g["high_price"] - g["low_price"]) / safe_vwap).clip(lower=0.0)
        g["vwap_deviation_pct"] = (g["close_price"] - safe_vwap) / safe_vwap

        rolling_vol_mean = g["total_volume"].shift(1).rolling(window=5, min_periods=1).mean()
        fallback_vol = g["total_volume"].expanding(min_periods=1).mean()
        baseline_vol = rolling_vol_mean.fillna(fallback_vol).clip(lower=eps)
        g["volume_ratio_5m"] = (g["total_volume"] / baseline_vol).clip(lower=0.0, upper=25.0)

        g["intra_bar_cv"] = (g["price_stddev"].fillna(0.0) / safe_vwap).clip(lower=0.0)
        g["realized_vol_5m"] = (
            g["log_return_1m"].rolling(window=5, min_periods=2).std(ddof=0).fillna(0.0)
        )
        g["realized_vol_15m"] = (
            g["log_return_1m"].rolling(window=15, min_periods=2).std(ddof=0).fillna(0.0)
        )
        g["rsi_14"] = _compute_rsi(g["close_price"], window=14)
        g["return_lag_1"] = g["log_return_1m"].shift(1).fillna(0.0)
        g["vol_lag_1"] = g["realized_vol_5m"].shift(1).fillna(0.0)

        # Unsupervised statistical Z-score baseline (mirrors Spark intra-bar detector)
        safe_std = g["price_stddev"].fillna(0.0)
        g["zscore_baseline_score"] = np.where(
            safe_std > eps,
            (g["close_price"] - safe_vwap).abs() / safe_std,
            0.0,
        )
        return g

    parts = [_featurize_group(grp) for _, grp in df.groupby(group_key, sort=False)]
    out = pd.concat(parts, ignore_index=True)

    # Guard against any residual NaNs or infinities from degenerate bars
    feature_cols = list(dict.fromkeys(ANOMALY_FEATURE_COLUMNS + VOLATILITY_FEATURE_COLUMNS))
    for col in feature_cols + ["zscore_baseline_score", "log_return_1m"]:
        out[col] = out[col].replace([np.inf, -np.inf], np.nan).fillna(0.0)

    return out


def generate_synthetic_ohlcv_dataset(
    symbols: list[str],
    minutes: int = 240,
    ticks_per_minute: int = 12,
    seed: int = 42,
    start_ts_ms: int = 1_765_440_000_000,
    anomaly_probability: float = 0.03,
) -> pd.DataFrame:
    """Generate labeled 1-minute OHLCV bars from MarketTickSimulator for ML benchmarking.

    Each bar records `has_anomaly_burst` (1 if any tick inside the 1-minute window
    triggered the simulator's `ANOMALY_BURST` jump-diffusion shock) and
    `max_tick_zscore` (exact intra-bar Z-score observed across ticks, matching Spark).
    """
    simulator = MarketTickSimulator(
        symbols=symbols,
        seed=seed,
        anomaly_probability=anomaly_probability,
    )
    step_ms = max(1000, 60_000 // max(1, ticks_per_minute))
    rows: list[dict[str, Any]] = []

    for minute_idx in range(minutes):
        window_start_ms = start_ts_ms + minute_idx * 60_000
        window_start_dt = datetime.fromtimestamp(window_start_ms / 1000.0, tz=UTC)
        window_end_dt = datetime.fromtimestamp((window_start_ms + 60_000) / 1000.0, tz=UTC)

        for sym in symbols:
            ticks = [
                simulator.next_tick(sym, timestamp_ms=window_start_ms + t_idx * step_ms)
                for t_idx in range(ticks_per_minute)
            ]
            prices = np.array([t.p for t in ticks], dtype=float)
            volumes = np.array([t.v for t in ticks], dtype=float)
            total_vol = float(volumes.sum())
            vwap = (
                float((prices * volumes).sum() / total_vol) if total_vol > 0 else float(prices[-1])
            )
            stddev = float(np.std(prices, ddof=0))
            max_tick_z = float(np.max(np.abs(prices - vwap) / stddev)) if stddev > 1e-9 else 0.0
            has_burst = int(any("ANOMALY_BURST" in t.c for t in ticks))

            rows.append(
                {
                    "symbol": sym,
                    "trade_date": window_start_dt.strftime("%Y-%m-%d"),
                    "window_start": window_start_dt.isoformat(),
                    "window_end": window_end_dt.isoformat(),
                    "open_price": float(prices[0]),
                    "high_price": float(np.max(prices)),
                    "low_price": float(np.min(prices)),
                    "close_price": float(prices[-1]),
                    "total_volume": total_vol,
                    "vwap": vwap,
                    "trade_count": len(ticks),
                    "price_stddev": stddev,
                    "max_tick_zscore": max_tick_z,
                    "has_anomaly_burst": has_burst,
                }
            )

    raw_df = pd.DataFrame(rows)
    return compute_bar_features(raw_df)
