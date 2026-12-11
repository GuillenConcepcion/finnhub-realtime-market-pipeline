"""Unit tests for quantitative feature engineering and ML training/scoring pipeline."""

from pathlib import Path

from src.features.engineering import (
    ANOMALY_FEATURE_COLUMNS,
    VOLATILITY_FEATURE_COLUMNS,
    compute_bar_features,
    generate_synthetic_ohlcv_dataset,
)
from src.ml.models import load_bundle, score_bar_dataframe
from src.ml.train import chronological_split_by_symbol, train_and_evaluate


def test_feature_engineering_causal_columns_and_no_nulls() -> None:
    df = generate_synthetic_ohlcv_dataset(symbols=["AAPL", "NVDA"], minutes=40, seed=7)
    assert not df.empty
    for col in ANOMALY_FEATURE_COLUMNS + VOLATILITY_FEATURE_COLUMNS:
        assert col in df.columns
        assert df[col].isna().sum() == 0

    recomputed = compute_bar_features(df.drop(columns=["log_return_1m"]))
    assert len(recomputed) == len(df)


def test_chronological_split_preserves_temporal_order() -> None:
    df = generate_synthetic_ohlcv_dataset(symbols=["AAPL"], minutes=60, seed=11)
    train_df, test_df = chronological_split_by_symbol(df, train_ratio=0.75)
    assert train_df["window_start"].max() < test_df["window_start"].min()


def test_train_and_evaluate_benchmark_and_scoring(tmp_path: Path) -> None:
    bundle_path = tmp_path / "bundle.joblib"
    report_path = tmp_path / "report.json"

    bundle, report = train_and_evaluate(
        symbols=["AAPL", "NVDA"],
        minutes=90,
        ticks_per_minute=10,
        seed=42,
        output_path=bundle_path,
        report_path=report_path,
        enable_mlflow=False,
    )

    assert bundle_path.exists()
    assert report_path.exists()
    assert "zscore_baseline" in report["anomaly_benchmark"]
    assert "isolation_forest" in report["anomaly_benchmark"]
    assert "ml_model" in report["volatility_forecasting"]
    assert report["volatility_forecasting"]["cqr_95_margin_bps"] >= 0.0

    reloaded = load_bundle(bundle_path)
    live_bars = generate_synthetic_ohlcv_dataset(symbols=["AAPL"], minutes=20, seed=99)
    scored = score_bar_dataframe(reloaded, live_bars)
    assert len(scored) == 20
    assert scored[-1]["market_regime"] in {
        "LOW_VOL_CONSOLIDATION",
        "NORMAL_TRENDING",
        "HIGH_VOL_STRESS",
    }
    assert (
        scored[-1]["cqr_low_5m"]
        <= scored[-1]["predicted_volatility_5m"]
        <= scored[-1]["cqr_high_5m"]
    )
    assert len(scored[-1]["top_drivers"]) == 3
