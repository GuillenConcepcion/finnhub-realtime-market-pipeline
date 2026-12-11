"""Serializable ML bundle for anomaly scoring, volatility forecasting, and regime detection."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd
import structlog
from sklearn.pipeline import Pipeline

from src.features.engineering import ANOMALY_FEATURE_COLUMNS, VOLATILITY_FEATURE_COLUMNS

logger = structlog.get_logger(__name__)

DEFAULT_BUNDLE_PATH = Path("artifacts/market_ml_bundle.joblib")


@dataclass
class MarketMLBundle:
    """Versioned ML inference bundle combining anomaly detection, volatility, and drift stats."""

    anomaly_pipeline: Pipeline
    anomaly_decision_cutoff: float
    volatility_pipeline: Pipeline
    volatility_model_name: str
    regime_thresholds: tuple[float, float]
    feature_stats: dict[str, tuple[float, float]]
    benchmark_report: dict[str, Any] = field(default_factory=dict)
    cqr_margin_95: float = 0.0
    model_version: str = "1.0.0"

    def classify_regime(self, realized_vol_5m: float) -> str:
        """Map 5-minute realized volatility into an interpretable market regime."""
        low_thr, high_thr = self.regime_thresholds
        if realized_vol_5m <= low_thr:
            return "LOW_VOL_CONSOLIDATION"
        if realized_vol_5m >= high_thr:
            return "HIGH_VOL_STRESS"
        return "NORMAL_TRENDING"

    def compute_top_drivers(
        self,
        row: pd.Series,
        top_k: int = 3,
    ) -> list[dict[str, Any]]:
        """Rank features by absolute standardized deviation from training distribution."""
        drivers: list[dict[str, Any]] = []
        for col in ANOMALY_FEATURE_COLUMNS:
            mean, std = self.feature_stats.get(col, (0.0, 1.0))
            val = float(row.get(col, 0.0))
            z_contrib = (val - mean) / max(std, 1e-9)
            drivers.append(
                {
                    "feature": col,
                    "value": round(val, 6),
                    "z_contribution": round(z_contrib, 3),
                }
            )
        drivers.sort(key=lambda item: abs(float(item["z_contribution"])), reverse=True)
        return drivers[:top_k]


def score_bar_dataframe(
    bundle: MarketMLBundle, featurized_df: pd.DataFrame
) -> list[dict[str, Any]]:
    """Score chronological featurized 1-minute bars with anomaly, volatility, and regime outputs."""
    if featurized_df.empty:
        return []

    x_anom = featurized_df[ANOMALY_FEATURE_COLUMNS].to_numpy(dtype=float)
    x_vol = featurized_df[VOLATILITY_FEATURE_COLUMNS].to_numpy(dtype=float)

    # IsolationForest.decision_function: higher = more normal; invert so higher = more anomalous
    raw_decision = bundle.anomaly_pipeline.decision_function(x_anom)
    ml_anom_scores = -raw_decision
    predicted_vol = np.clip(bundle.volatility_pipeline.predict(x_vol), 0.0, None)

    results: list[dict[str, Any]] = []
    for idx in range(len(featurized_df)):
        row = featurized_df.iloc[idx]
        anom_score = float(ml_anom_scores[idx])
        vol_pred = float(predicted_vol[idx])
        realized_vol = float(row.get("realized_vol_5m", 0.0))
        z_base = float(row.get("zscore_baseline_score", 0.0))

        window_start = row.get("window_start")
        ws_iso = (
            window_start.isoformat()
            if hasattr(window_start, "isoformat")
            else str(window_start or "")
        )

        results.append(
            {
                "symbol": str(row.get("symbol", "")),
                "window_start": ws_iso,
                "close_price": float(row.get("close_price", 0.0)),
                "vwap": float(row.get("vwap", 0.0)),
                "realized_vol_5m": round(realized_vol, 6),
                "predicted_volatility_5m": round(vol_pred, 6),
                "predicted_vol_bps": round(vol_pred * 10_000.0, 2),
                "cqr_low_5m": round(max(0.0, vol_pred - bundle.cqr_margin_95), 6),
                "cqr_high_5m": round(vol_pred + bundle.cqr_margin_95, 6),
                "cqr_margin_bps": round(bundle.cqr_margin_95 * 10_000.0, 2),
                "market_regime": bundle.classify_regime(realized_vol),
                "predicted_regime_5m": bundle.classify_regime(vol_pred),
                "ml_anomaly_score": round(anom_score, 4),
                "is_ml_anomaly": anom_score >= bundle.anomaly_decision_cutoff,
                "zscore_baseline_score": round(z_base, 3),
                "top_drivers": bundle.compute_top_drivers(row, top_k=3),
                "volatility_model": bundle.volatility_model_name,
                "model_version": bundle.model_version,
            }
        )

    return results


def save_bundle(bundle: MarketMLBundle, path: Path = DEFAULT_BUNDLE_PATH) -> Path:
    """Persist trained MarketMLBundle to disk using joblib."""
    path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(bundle, path)
    return path


def load_bundle(path: Path = DEFAULT_BUNDLE_PATH) -> MarketMLBundle:
    """Load a persisted MarketMLBundle from disk."""
    loaded: MarketMLBundle = joblib.load(path)
    return loaded


def load_or_build_bundle(
    symbols: list[str],
    path: Path = DEFAULT_BUNDLE_PATH,
) -> MarketMLBundle:
    """Load persisted ML bundle or bootstrap a deterministic one from synthetic history."""
    fallback_tmp = Path("/tmp/market_ml_bundle.joblib")
    for candidate in (path, fallback_tmp):
        if candidate.exists():
            try:
                bundle = load_bundle(candidate)
                logger.info(
                    "ml_bundle_loaded",
                    path=str(candidate),
                    model=bundle.volatility_model_name,
                )
                return bundle
            except Exception as exc:
                logger.warning(
                    "ml_bundle_load_failed_rebuilding",
                    path=str(candidate),
                    error=str(exc),
                )

    from src.ml.train import train_and_evaluate

    target_path = path
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
    except OSError:
        target_path = fallback_tmp

    bundle, _ = train_and_evaluate(
        symbols=symbols,
        minutes=180,
        output_path=target_path,
        report_path=target_path.with_suffix(".json"),
        enable_mlflow=False,
    )
    return bundle
