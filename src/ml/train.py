"""Walk-forward ML training, Z-score vs Isolation Forest benchmark, and MLflow logging."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import structlog
from sklearn.ensemble import IsolationForest
from sklearn.linear_model import Ridge
from sklearn.metrics import (
    average_precision_score,
    confusion_matrix,
    f1_score,
    mean_absolute_error,
    precision_score,
    recall_score,
    root_mean_squared_error,
)
from sklearn.model_selection import TimeSeriesSplit
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from src.common.config import get_settings
from src.common.logging import configure_logging
from src.features.engineering import (
    ANOMALY_FEATURE_COLUMNS,
    VOLATILITY_FEATURE_COLUMNS,
    generate_synthetic_ohlcv_dataset,
)
from src.ml.models import DEFAULT_BUNDLE_PATH, MarketMLBundle, save_bundle

logger = structlog.get_logger(__name__)

DEFAULT_REPORT_PATH = Path("artifacts/ml_benchmark_report.json")


def compute_qlike(y_true: np.ndarray, y_pred: np.ndarray, eps: float = 1e-8) -> float:
    """Compute financial QLIKE volatility loss (lower is better)."""
    actual_var = np.square(np.clip(y_true, eps, None))
    pred_var = np.square(np.clip(y_pred, eps, None))
    ratio = actual_var / pred_var
    return float(np.mean(ratio - np.log(ratio) - 1.0))


def build_future_volatility_target(df: pd.DataFrame, horizon: int = 5) -> pd.DataFrame:
    """Attach strictly forward-looking `target_future_vol_5m` without leakage."""
    parts: list[pd.DataFrame] = []
    for _, grp in df.groupby("symbol", sort=False):
        g = grp.sort_values("window_start").copy()
        # Rolling std over t+1 .. t+horizon
        future_std = (
            g["log_return_1m"].shift(-1).rolling(window=horizon, min_periods=horizon).std(ddof=0)
        )
        # Align future window end back to row t by shifting -(horizon - 1)
        g["target_future_vol_5m"] = future_std.shift(-(horizon - 1))
        parts.append(g)

    combined = pd.concat(parts, ignore_index=True)
    return combined.dropna(subset=["target_future_vol_5m"]).reset_index(drop=True)


def chronological_split_by_symbol(
    df: pd.DataFrame,
    train_ratio: float = 0.75,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Perform strictly chronological per-symbol train/test split before any fitting."""
    train_parts: list[pd.DataFrame] = []
    test_parts: list[pd.DataFrame] = []

    for _, grp in df.groupby("symbol", sort=False):
        g = grp.sort_values("window_start").reset_index(drop=True)
        split_idx = max(10, int(len(g) * train_ratio))
        train_parts.append(g.iloc[:split_idx])
        test_parts.append(g.iloc[split_idx:])

    train_df = pd.concat(train_parts, ignore_index=True).sort_values("window_start")
    test_df = pd.concat(test_parts, ignore_index=True).sort_values("window_start")
    return train_df.reset_index(drop=True), test_df.reset_index(drop=True)


def _evaluate_binary_detector(
    y_true: np.ndarray,
    y_pred: np.ndarray,
    continuous_scores: np.ndarray,
) -> dict[str, Any]:
    tn, fp, fn, tp = confusion_matrix(y_true, y_pred, labels=[0, 1]).ravel()
    pr_auc = float(average_precision_score(y_true, continuous_scores)) if y_true.sum() > 0 else 0.0
    return {
        "precision": round(float(precision_score(y_true, y_pred, zero_division=0)), 4),
        "recall": round(float(recall_score(y_true, y_pred, zero_division=0)), 4),
        "f1": round(float(f1_score(y_true, y_pred, zero_division=0)), 4),
        "pr_auc": round(pr_auc, 4),
        "confusion_matrix": {"tp": int(tp), "fp": int(fp), "tn": int(tn), "fn": int(fn)},
    }


def _build_volatility_candidates() -> dict[str, Pipeline]:
    from sklearn.ensemble import HistGradientBoostingRegressor

    return {
        "Ridge": Pipeline(
            [
                ("scaler", StandardScaler()),
                ("regressor", Ridge(alpha=1.0)),
            ]
        ),
        "HistGradientBoostingRegressor": Pipeline(
            [
                ("scaler", StandardScaler()),
                (
                    "regressor",
                    HistGradientBoostingRegressor(
                        max_depth=4,
                        max_iter=80,
                        learning_rate=0.05,
                        min_samples_leaf=10,
                        random_state=42,
                    ),
                ),
            ]
        ),
    }


def _walk_forward_cv(
    train_df: pd.DataFrame,
    n_splits: int = 3,
) -> tuple[dict[str, float], dict[str, float]]:
    ordered = train_df.sort_values("window_start").reset_index(drop=True)
    x_train = ordered[VOLATILITY_FEATURE_COLUMNS].to_numpy(dtype=float)
    y_train = ordered["target_future_vol_5m"].to_numpy(dtype=float)

    tscv = TimeSeriesSplit(n_splits=n_splits)
    candidates = list(_build_volatility_candidates())
    cv_scores: dict[str, list[float]] = {name: [] for name in candidates}
    cv_residuals: dict[str, list[np.ndarray]] = {name: [] for name in candidates}

    for tr_idx, val_idx in tscv.split(x_train):
        for name, pipe in _build_volatility_candidates().items():
            pipe.fit(x_train[tr_idx], y_train[tr_idx])
            preds = np.clip(pipe.predict(x_train[val_idx]), 1e-8, None)
            cv_scores[name].append(float(root_mean_squared_error(y_train[val_idx], preds)))
            cv_residuals[name].append(np.abs(y_train[val_idx] - preds))

    mean_rmse = {name: round(float(np.mean(scores)), 6) for name, scores in cv_scores.items()}
    cqr_margins: dict[str, float] = {}
    for name, res_list in cv_residuals.items():
        all_res = np.concatenate(res_list) if res_list else np.array([0.0])
        q_level = min(1.0, 0.95 * (1.0 + 1.0 / max(len(all_res), 1)))
        cqr_margins[name] = round(float(np.quantile(all_res, q_level)), 6)

    return mean_rmse, cqr_margins


def train_and_evaluate(
    symbols: list[str],
    minutes: int = 360,
    ticks_per_minute: int = 12,
    seed: int = 42,
    zscore_threshold: float = 2.5,
    output_path: Path = DEFAULT_BUNDLE_PATH,
    report_path: Path = DEFAULT_REPORT_PATH,
    enable_mlflow: bool = True,
    mlflow_tracking_uri: str = "sqlite:///mlflow.db",
) -> tuple[MarketMLBundle, dict[str, Any]]:
    """Run full CRISP-DM benchmark, walk-forward CV, MLflow tracking, and bundle export."""
    dataset = generate_synthetic_ohlcv_dataset(
        symbols=symbols,
        minutes=minutes,
        ticks_per_minute=ticks_per_minute,
        seed=seed,
        anomaly_probability=0.035,
    )
    supervised_df = build_future_volatility_target(dataset, horizon=5)
    train_df, test_df = chronological_split_by_symbol(supervised_df, train_ratio=0.75)

    # 1. Anomaly Benchmark: Statistical Z-Score Baseline vs. Isolation Forest
    y_anom_train = train_df["has_anomaly_burst"].to_numpy(dtype=int)
    y_anom_test = test_df["has_anomaly_burst"].to_numpy(dtype=int)

    z_test_scores = test_df["max_tick_zscore"].to_numpy(dtype=float)
    z_test_preds = (z_test_scores >= zscore_threshold).astype(int)
    zscore_metrics = _evaluate_binary_detector(y_anom_test, z_test_preds, z_test_scores)

    contamination = float(np.clip(y_anom_train.mean(), 0.02, 0.45))
    anomaly_pipe = Pipeline(
        [
            ("scaler", StandardScaler()),
            (
                "iforest",
                IsolationForest(
                    n_estimators=150,
                    contamination=contamination,
                    random_state=seed,
                ),
            ),
        ]
    )
    anomaly_pipe.fit(train_df[ANOMALY_FEATURE_COLUMNS].to_numpy(dtype=float))

    # Calibrate cutoff on training distribution (decision_function < 0 => predict == -1)
    iforest_test_scores = -anomaly_pipe.decision_function(
        test_df[ANOMALY_FEATURE_COLUMNS].to_numpy(dtype=float)
    )
    iforest_test_preds = (iforest_test_scores >= 0.0).astype(int)
    iforest_metrics = _evaluate_binary_detector(
        y_anom_test, iforest_test_preds, iforest_test_scores
    )

    # 2. Volatility Forecasting: EWMA Persistence Baseline vs. Walk-Forward ML Models
    cv_rmse, cqr_margins = _walk_forward_cv(train_df, n_splits=3)
    best_model_name = min(cv_rmse, key=lambda k: cv_rmse[k])
    cqr_margin_95 = cqr_margins.get(best_model_name, 0.0)
    vol_pipe = _build_volatility_candidates()[best_model_name]

    x_vol_train = train_df[VOLATILITY_FEATURE_COLUMNS].to_numpy(dtype=float)
    y_vol_train = train_df["target_future_vol_5m"].to_numpy(dtype=float)
    x_vol_test = test_df[VOLATILITY_FEATURE_COLUMNS].to_numpy(dtype=float)
    y_vol_test = test_df["target_future_vol_5m"].to_numpy(dtype=float)

    vol_pipe.fit(x_vol_train, y_vol_train)
    ml_vol_preds = np.clip(vol_pipe.predict(x_vol_test), 1e-8, None)
    baseline_vol_preds = np.clip(test_df["realized_vol_5m"].to_numpy(dtype=float), 1e-8, None)

    vol_metrics: dict[str, Any] = {
        "walk_forward_cv_rmse": cv_rmse,
        "selected_model": best_model_name,
        "cqr_95_margin": cqr_margin_95,
        "cqr_95_margin_bps": round(cqr_margin_95 * 10_000.0, 2),
        "baseline_ewma_persistence": {
            "rmse": round(float(root_mean_squared_error(y_vol_test, baseline_vol_preds)), 6),
            "mae": round(float(mean_absolute_error(y_vol_test, baseline_vol_preds)), 6),
            "qlike": round(compute_qlike(y_vol_test, baseline_vol_preds), 4),
        },
        "ml_model": {
            "rmse": round(float(root_mean_squared_error(y_vol_test, ml_vol_preds)), 6),
            "mae": round(float(mean_absolute_error(y_vol_test, ml_vol_preds)), 6),
            "qlike": round(compute_qlike(y_vol_test, ml_vol_preds), 4),
        },
    }

    # 3. Regime Quantiles & Feature Reference Stats (strictly from training set!)
    q33, q66 = np.quantile(train_df["realized_vol_5m"].to_numpy(dtype=float), [0.33, 0.66])
    feature_stats = {
        col: (
            float(train_df[col].mean()),
            float(max(float(train_df[col].std(ddof=0)), 1e-9)),
        )
        for col in list(dict.fromkeys(ANOMALY_FEATURE_COLUMNS + VOLATILITY_FEATURE_COLUMNS))
    }

    report: dict[str, Any] = {
        "generated_at_utc": datetime.now(tz=UTC).isoformat(),
        "symbols": symbols,
        "train_rows": int(len(train_df)),
        "test_rows": int(len(test_df)),
        "test_positive_bursts": int(y_anom_test.sum()),
        "anomaly_benchmark": {
            "zscore_baseline": zscore_metrics,
            "isolation_forest": iforest_metrics,
        },
        "volatility_forecasting": vol_metrics,
        "regime_thresholds": {"low_q33": float(q33), "high_q66": float(q66)},
    }

    bundle = MarketMLBundle(
        anomaly_pipeline=anomaly_pipe,
        anomaly_decision_cutoff=0.0,
        volatility_pipeline=vol_pipe,
        volatility_model_name=best_model_name,
        regime_thresholds=(float(q33), float(q66)),
        feature_stats=feature_stats,
        benchmark_report=report,
        cqr_margin_95=cqr_margin_95,
        model_version=datetime.now(tz=UTC).strftime("%Y%m%d.%H%M"),
    )

    save_bundle(bundle, output_path)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")

    if enable_mlflow:
        _log_to_mlflow(
            tracking_uri=mlflow_tracking_uri,
            bundle=bundle,
            report=report,
            report_path=report_path,
            contamination=contamination,
            seed=seed,
        )

    logger.info(
        "ml_training_completed",
        selected_vol_model=best_model_name,
        zscore_pr_auc=zscore_metrics["pr_auc"],
        iforest_pr_auc=iforest_metrics["pr_auc"],
        baseline_vol_rmse=vol_metrics["baseline_ewma_persistence"]["rmse"],
        ml_vol_rmse=vol_metrics["ml_model"]["rmse"],
    )
    return bundle, report


def _log_to_mlflow(
    tracking_uri: str,
    bundle: MarketMLBundle,
    report: dict[str, Any],
    report_path: Path,
    contamination: float,
    seed: int,
) -> None:
    try:
        import mlflow
        import mlflow.sklearn

        mlflow.set_tracking_uri(tracking_uri)
        mlflow.set_experiment("finnhub-market-ml-benchmark")

        with mlflow.start_run(run_name=f"train-{bundle.model_version}"):
            mlflow.log_params(
                {
                    "symbols": ",".join(report["symbols"]),
                    "train_rows": report["train_rows"],
                    "test_rows": report["test_rows"],
                    "iforest_contamination": round(contamination, 4),
                    "volatility_model": bundle.volatility_model_name,
                    "seed": seed,
                }
            )
            anom = report["anomaly_benchmark"]
            vol = report["volatility_forecasting"]
            mlflow.log_metrics(
                {
                    "zscore_pr_auc": anom["zscore_baseline"]["pr_auc"],
                    "zscore_f1": anom["zscore_baseline"]["f1"],
                    "iforest_pr_auc": anom["isolation_forest"]["pr_auc"],
                    "iforest_f1": anom["isolation_forest"]["f1"],
                    "baseline_vol_rmse": vol["baseline_ewma_persistence"]["rmse"],
                    "baseline_vol_qlike": vol["baseline_ewma_persistence"]["qlike"],
                    "ml_vol_rmse": vol["ml_model"]["rmse"],
                    "ml_vol_qlike": vol["ml_model"]["qlike"],
                }
            )
            mlflow.log_artifact(str(report_path))
            mlflow.sklearn.log_model(
                bundle.anomaly_pipeline,
                name="isolation_forest",
                skops_trusted_types=["sklearn.tree._tree.Tree"],
            )
            mlflow.sklearn.log_model(
                bundle.volatility_pipeline,
                name="volatility_model",
                skops_trusted_types=["sklearn.tree._tree.Tree"],
            )
    except ImportError:
        logger.warning("mlflow_not_installed_skipping_tracking")
    except Exception as exc:
        logger.warning("mlflow_logging_failed", error=str(exc))


def main() -> int:
    """CLI entrypoint for training and benchmarking market ML models."""
    parser = argparse.ArgumentParser(description="Train Finnhub Market ML & Benchmark Pipeline")
    parser.add_argument("--minutes", type=int, default=360)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--no-mlflow", action="store_true")
    args = parser.parse_args()

    settings = get_settings()
    configure_logging(level=settings.log_level, log_format=settings.log_format)

    _, report = train_and_evaluate(
        symbols=settings.symbols,
        minutes=args.minutes,
        seed=args.seed,
        zscore_threshold=settings.anomaly_zscore_threshold,
        enable_mlflow=not args.no_mlflow,
    )
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
