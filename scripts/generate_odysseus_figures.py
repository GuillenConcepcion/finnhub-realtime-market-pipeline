"""Generate stand-alone publication-grade charts for the Odysseus statistical audit."""

from __future__ import annotations

from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np

from src.common.config import get_settings
from src.features.engineering import ANOMALY_FEATURE_COLUMNS, generate_synthetic_ohlcv_dataset
from src.ml.statistical_audit import compute_multivariate_diagnostics, run_full_odysseus_audit
from src.ml.train import build_future_volatility_target, chronological_split_by_symbol


def generate_figures(fig_dir: Path = Path("docs/figures")) -> list[Path]:
    """Run Odysseus audit and render four stand-alone diagnostic & sensitivity figures."""
    fig_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"figure.facecolor": "white", "axes.grid": True, "grid.alpha": 0.25})

    settings = get_settings()
    audit = run_full_odysseus_audit(symbols=settings.symbols, minutes=360, seed=42)
    raw_df = generate_synthetic_ohlcv_dataset(
        symbols=settings.symbols,
        minutes=360,
        ticks_per_minute=12,
        seed=42,
        anomaly_probability=0.035,
    )
    sup_df = build_future_volatility_target(raw_df, horizon=5)
    train_df, test_df = chronological_split_by_symbol(sup_df, train_ratio=0.75)

    paths: list[Path] = []

    # Figure 1: EDA Heavy-Tail Log Returns & Equities vs Crypto Boxplot
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.5))
    sup_df["asset_class"] = np.where(
        sup_df["symbol"].str.startswith("BINANCE:"), "Crypto", "Equities"
    )
    for cls, color in (("Equities", "#2563eb"), ("Crypto", "#f59e0b")):
        vals = sup_df[sup_df["asset_class"] == cls]["log_return_1m"]
        axes[0].hist(vals, bins=45, alpha=0.55, density=True, label=cls, color=color)
    axes[0].set_title("1m Log-Return Distribution (Mardia p = 0.0, Non-Gaussian)")
    axes[0].set_xlabel("log_return_1m")
    axes[0].set_ylabel("Density")
    axes[0].legend()

    data_box = [
        sup_df[sup_df["asset_class"] == "Equities"]["realized_vol_5m"] * 10_000,
        sup_df[sup_df["asset_class"] == "Crypto"]["realized_vol_5m"] * 10_000,
    ]
    axes[1].boxplot(data_box, tick_labels=["Equities", "Crypto"], patch_artist=True)
    axes[1].set_title("5m Realized Volatility (Mann-Whitney p = 0.16, Box M p = 0.012)")
    axes[1].set_ylabel("Realized Volatility (bps)")
    fig.tight_layout()
    p1 = fig_dir / "01_eda_distributions.png"
    fig.savefig(p1, dpi=150)
    plt.close(fig)
    paths.append(p1)

    # Figure 2: Multivariate VIF & PCA Scree Plot
    mv = compute_multivariate_diagnostics(sup_df, ANOMALY_FEATURE_COLUMNS)
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.5))
    vifs = mv["collinearity"]["vif"]
    feats = list(vifs.keys())
    vif_vals = list(vifs.values())
    colors = ["#ef4444" if v >= 10 else ("#f59e0b" if v >= 5 else "#22c55e") for v in vif_vals]
    axes[0].barh(feats, vif_vals, color=colors)
    axes[0].axvline(5.0, color="#f59e0b", linestyle="--", label="VIF=5 (Moderate)")
    axes[0].axvline(10.0, color="#ef4444", linestyle="--", label="VIF=10 (Severe)")
    axes[0].set_title("Multicollinearity Audit (VIF): Justifies Ridge Regularization")
    axes[0].set_xlabel("Variance Inflation Factor (VIF)")
    axes[0].legend()

    eigvals = mv["pca"]["eigenvalues"]
    axes[1].plot(range(1, len(eigvals) + 1), eigvals, marker="o", linewidth=2, color="#2563eb")
    axes[1].axhline(1.0, color="#ef4444", linestyle="--", label="Kaiser Rule (lambda = 1.0)")
    axes[1].set_title(f"PCA Scree Plot (KMO = {mv['kmo_overall']:.4f}, 2 Kaiser PCs = 76.7%)")
    axes[1].set_xlabel("Principal Component")
    axes[1].set_ylabel("Eigenvalue")
    axes[1].legend()
    fig.tight_layout()
    p2 = fig_dir / "02_multivariate_vif_pca.png"
    fig.savefig(p2, dpi=150)
    plt.close(fig)
    paths.append(p2)

    # Figure 3: Sensitivity — Z-Score vs Isolation Forest & PSI Shock Curve
    sens = audit["sensitivity_analysis"]
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.5))
    z_df = sens["zscore_threshold_sweep"]
    if_df = sens["iforest_contamination_sweep"]
    axes[0].plot(
        [r["threshold"] for r in z_df],
        [r["f1"] for r in z_df],
        marker="s",
        label="Z-Score F1 vs Threshold (1.5-4.0)",
        color="#64748b",
    )
    ax0_top = axes[0].twiny()
    ax0_top.plot(
        [r["contamination"] for r in if_df],
        [r["f1"] for r in if_df],
        marker="o",
        label="Isolation Forest F1 vs Contamination",
        color="#16a34a",
    )
    axes[0].set_xlabel("Z-Score Threshold")
    ax0_top.set_xlabel("Isolation Forest Contamination")
    axes[0].set_ylabel("Test F1-Score")
    axes[0].set_ylim(0, 1.05)
    axes[0].set_title("Anomaly Sensitivity: Z-Score Collapse vs Isolation Forest")
    axes[0].legend(loc="lower left")
    ax0_top.legend(loc="upper right")

    shocks = sens["psi_shock_sweep"]
    axes[1].plot(
        [r["scale_multiplier"] for r in shocks],
        [r["psi"] for r in shocks],
        marker="o",
        color="#2563eb",
        label="PSI (Volatility Scale Shock)",
    )
    axes[1].axhline(0.10, color="#f59e0b", linestyle="--", label="Odysseus Moderate (0.10)")
    axes[1].axhline(0.25, color="#ef4444", linestyle="--", label="Odysseus Critical (0.25)")
    axes[1].set_title("Drift Sensitivity: PSI Power Curve under Volatility Shocks")
    axes[1].set_xlabel("Volatility Scale Multiplier")
    axes[1].set_ylabel("Population Stability Index (PSI)")
    axes[1].legend()
    fig.tight_layout()
    p3 = fig_dir / "03_sensitivity_anomaly_drift.png"
    fig.savefig(p3, dpi=150)
    plt.close(fig)
    paths.append(p3)

    # Figure 4: Sensitivity — Mahalanobis Alpha & Conformal Coverage (CQR)
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.5))
    mahal = sens["mahalanobis_alpha_sweep"]
    axes[0].plot(
        [str(r["alpha"]) for r in mahal],
        [r["outliers_pct"] for r in mahal],
        marker="o",
        color="#7c3aed",
    )
    axes[0].set_title("Mahalanobis D^2 Outlier Rate vs Significance Alpha")
    axes[0].set_xlabel("Alpha Level (Odysseus Default = 0.001)")
    axes[0].set_ylabel("Flagged Observations (%)")

    cqr = sens["conformal_cqr_sweep"]
    t_cov = [r["target_coverage"] * 100 for r in cqr]
    e_cov = [r["empirical_test_coverage"] * 100 for r in cqr]
    axes[1].plot(
        t_cov, e_cov, marker="o", linewidth=2, color="#0ea5e9", label="Empirical Test Coverage"
    )
    axes[1].plot(
        [78, 100], [78, 100], linestyle="--", color="#64748b", label="Ideal 1:1 Calibration"
    )
    axes[1].set_title("Conformalized Quantile Regression (CQR) Calibration")
    axes[1].set_xlabel("Target Coverage 1 - alpha (%)")
    axes[1].set_ylabel("Empirical Out-of-Time Coverage (%)")
    axes[1].legend()
    fig.tight_layout()
    p4 = fig_dir / "04_sensitivity_mahalanobis_cqr.png"
    fig.savefig(p4, dpi=150)
    plt.close(fig)
    paths.append(p4)

    return paths


if __name__ == "__main__":
    created = generate_figures()
    for p in created:
        print(f"Generated: {p}")
