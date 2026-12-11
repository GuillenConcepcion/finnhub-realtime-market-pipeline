"""Odysseus-calibrated EDA, descriptive, inferential, multivariate & sensitivity audit.

Implements the statistical rules and thresholds defined in Proyecto Odysseus:
- Univariate 8-metric summary + skewness (|gamma_1| > 1.0) & Tukey (1.5*IQR) / Z-score
- Multivariate diagnostics: Mardia (1970), Mahalanobis D^2 (alpha=0.001), Box's M,
  Bartlett's Sphericity, Kaiser-Meyer-Olkin (KMO), PCA (Kaiser lambda > 1.0), VIF
- Inferential tests: Shapiro-Wilk, Mann-Whitney U, Welch t-test, Kruskal-Wallis,
  one-way ANOVA, Pearson r vs Spearman rho, and Ljung-Box autocorrelation
- Drift & Conformal Uncertainty: Adaptive PSI, 2-sample KS, Wasserstein W1, CQR (95%)
- Sensitivity sweeps across thresholds, contamination, Mahalanobis alpha, PSI bins & shocks,
  Ridge alpha, conformal coverage, and 1,000-resample bootstrap confidence intervals.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from scipy import stats
from sklearn.ensemble import IsolationForest
from sklearn.linear_model import Ridge
from sklearn.metrics import (
    average_precision_score,
    f1_score,
    precision_score,
    recall_score,
    root_mean_squared_error,
)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from src.common.config import get_settings
from src.features.engineering import (
    ANOMALY_FEATURE_COLUMNS,
    VOLATILITY_FEATURE_COLUMNS,
    generate_synthetic_ohlcv_dataset,
)
from src.ml.train import (
    build_future_volatility_target,
    chronological_split_by_symbol,
    compute_qlike,
)


@dataclass(frozen=True)
class OdysseusParams:
    """Canonical statistical thresholds imported from Proyecto Odysseus."""

    alpha: float = 0.05
    alpha_mahalanobis: float = 0.001
    iqr_multiplier: float = 1.5
    zscore_eda_threshold: float = 3.0
    zscore_spark_threshold: float = 2.5
    skewness_robust_threshold: float = 1.0
    vif_moderate: float = 5.0
    vif_severe: float = 10.0
    kmo_adequate: float = 0.60
    kmo_meritorious: float = 0.80
    psi_moderate: float = 0.10
    psi_critical: float = 0.25
    conformal_alpha: float = 0.05
    regularize_cov_eps: float = 1e-6
    bootstrap_resamples: int = 1000


def compute_descriptive_table(
    df: pd.DataFrame,
    columns: list[str],
    params: OdysseusParams = OdysseusParams(),
) -> list[dict[str, Any]]:
    """Compute Odysseus 10-step descriptive summary + normality + outlier audit."""
    rows: list[dict[str, Any]] = []
    for col in columns:
        series = pd.to_numeric(df[col], errors="coerce").dropna()
        n = int(len(series))
        arr = series.to_numpy(dtype=float)
        q1, med, q3 = np.quantile(arr, [0.25, 0.50, 0.75])
        iqr = float(q3 - q1)
        mean_val = float(np.mean(arr))
        std_val = float(np.std(arr, ddof=1)) if n > 1 else 0.0
        skew_val = float(stats.skew(arr, bias=False)) if n > 2 else 0.0
        kurt_val = float(stats.kurtosis(arr, fisher=True, bias=False)) if n > 3 else 0.0

        lo = float(q1) - params.iqr_multiplier * iqr
        hi = float(q3) + params.iqr_multiplier * iqr
        tukey_outliers = int(np.sum((arr < lo) | (arr > hi)))
        z_outliers = (
            int(np.sum(np.abs((arr - mean_val) / std_val) > params.zscore_eda_threshold))
            if std_val > 1e-12
            else 0
        )

        sample = arr[:5000] if n > 5000 else arr
        _, shapiro_p = stats.shapiro(sample) if len(sample) >= 3 and std_val > 1e-12 else (1.0, 1.0)

        rows.append(
            {
                "feature": col,
                "count": n,
                "missing_pct": round(float(df[col].isna().mean() * 100.0), 3),
                "mean": round(mean_val, 6),
                "std": round(std_val, 6),
                "median": round(float(med), 6),
                "q1": round(float(q1), 6),
                "q3": round(float(q3), 6),
                "iqr": round(iqr, 6),
                "min": round(float(np.min(arr)), 6),
                "max": round(float(np.max(arr)), 6),
                "skewness": round(skew_val, 3),
                "excess_kurtosis": round(kurt_val, 3),
                "use_robust_stats": abs(skew_val) > params.skewness_robust_threshold,
                "tukey_outliers": tukey_outliers,
                "z3_outliers": z_outliers,
                "shapiro_p": float(shapiro_p),
                "normal_at_alpha": bool(shapiro_p > params.alpha),
            }
        )
    return rows


def compute_multivariate_diagnostics(
    df: pd.DataFrame,
    columns: list[str],
    group_col: str | None = None,
    params: OdysseusParams = OdysseusParams(),
) -> dict[str, Any]:
    """Run Odysseus multivariate diagnostics: Mardia, Mahalanobis, VIF, Bartlett, KMO, PCA."""
    x = df[columns].to_numpy(dtype=float)
    n, p = x.shape
    mu = np.mean(x, axis=0)
    xc = x - mu
    cov = np.cov(xc, rowvar=False)
    if np.linalg.cond(cov) > 1e12 or np.isnan(np.linalg.cond(cov)):
        cov = cov + np.eye(p) * params.regularize_cov_eps

    try:
        cov_inv = np.linalg.inv(cov)
    except np.linalg.LinAlgError:
        cov_inv = np.linalg.pinv(cov + np.eye(p) * params.regularize_cov_eps)

    # 1. Mahalanobis D^2
    d2 = np.sum((xc @ cov_inv) * xc, axis=1)
    crit_d2 = float(stats.chi2.ppf(1.0 - params.alpha_mahalanobis, df=p))
    mahal_mask = d2 > crit_d2

    # 2. Mardia (1970) Multivariate Normality
    g_mat = xc @ cov_inv @ xc.T
    b1_p = float(np.sum(g_mat**3) / (n**2))
    df_skew = int(p * (p + 1) * (p + 2) / 6)
    c_k = ((n + 1) * (n + 3)) / (n * ((n + 1) * (p + 1) - 6)) if n > p + 1 else 1.0
    skew_stat = float((n * c_k * b1_p) / 6.0)
    skew_p = float(1.0 - stats.chi2.cdf(skew_stat, df=df_skew))

    b2_p = float(np.mean(np.diag(g_mat) ** 2))
    expected_kurt = float(p * (p + 2))
    z_kurt = float((b2_p - expected_kurt) / np.sqrt(8.0 * p * (p + 2) / n))
    kurt_p = float(2.0 * (1.0 - stats.norm.cdf(abs(z_kurt))))

    # 3. Collinearity: |R|, Condition Number, VIF
    corr = np.corrcoef(x, rowvar=False)
    corr = np.nan_to_num(corr, nan=0.0)
    np.fill_diagonal(corr, 1.0)
    det_r = float(max(1e-12, np.linalg.det(corr)))
    eig_corr = np.maximum(np.linalg.eigvalsh(corr), 1e-12)
    cond_num = float(np.sqrt(np.max(eig_corr) / np.min(eig_corr)))
    inv_r = np.linalg.pinv(corr)
    vifs = {
        col: round(float(max(1.0, val)), 3)
        for col, val in zip(columns, np.diag(inv_r), strict=True)
    }

    # 4. Bartlett Sphericity & KMO
    df_bart = int(p * (p - 1) / 2)
    bart_stat = float(max(0.0, -(n - 1.0 - (2.0 * p + 5.0) / 6.0) * np.log(det_r)))
    bart_p = float(1.0 - stats.chi2.cdf(bart_stat, df=df_bart))

    d_inv = np.diag(1.0 / np.sqrt(np.maximum(1e-12, np.diag(inv_r))))
    partial_corr = -d_inv @ inv_r @ d_inv
    np.fill_diagonal(partial_corr, 0.0)
    r2_mat = corr**2
    a2_mat = partial_corr**2
    np.fill_diagonal(r2_mat, 0.0)
    np.fill_diagonal(a2_mat, 0.0)
    sum_r2 = float(np.sum(r2_mat))
    sum_a2 = float(np.sum(a2_mat))
    kmo = float(sum_r2 / (sum_r2 + sum_a2)) if (sum_r2 + sum_a2) > 0 else 0.0

    # 5. PCA Eigenvalues (Kaiser Rule lambda > 1.0)
    eigvals = np.sort(np.maximum(eig_corr, 0.0))[::-1]
    var_pct = (eigvals / np.sum(eigvals)) * 100.0
    kaiser_k = int(np.sum(eigvals > 1.0))

    # 6. Box's M Test (Covariance Homogeneity across groups if provided)
    box_m: dict[str, Any] | None = None
    if group_col and group_col in df.columns:
        groups = [grp[columns].to_numpy(dtype=float) for _, grp in df.groupby(group_col)]
        groups = [g for g in groups if len(g) > p + 1]
        if len(groups) >= 2:
            n_total = sum(len(g) for g in groups)
            k_grp = len(groups)
            s_pooled = np.zeros((p, p))
            log_dets = 0.0
            for g in groups:
                sg = np.cov(g, rowvar=False) + np.eye(p) * params.regularize_cov_eps
                s_pooled += (len(g) - 1) * sg
                _, ld = np.linalg.slogdet(sg)
                log_dets += (len(g) - 1) * float(ld)
            s_pooled /= n_total - k_grp
            _, ld_pooled = np.linalg.slogdet(s_pooled)
            m_stat = float(max(0.0, (n_total - k_grp) * float(ld_pooled) - log_dets))
            df_box = int((p * (p + 1) * (k_grp - 1)) / 2)
            box_p = float(1.0 - stats.chi2.cdf(m_stat, df=df_box))
            box_m = {
                "box_m_stat": round(m_stat, 3),
                "df": df_box,
                "p_value": box_p,
                "homogeneous_covariances": bool(box_p >= params.alpha),
            }

    return {
        "n": n,
        "p": p,
        "mahalanobis": {
            "alpha": params.alpha_mahalanobis,
            "critical_chi2": round(crit_d2, 3),
            "outliers_count": int(np.sum(mahal_mask)),
            "outliers_pct": round(float(np.mean(mahal_mask) * 100.0), 2),
        },
        "mardia": {
            "skewness_b1p": round(b1_p, 3),
            "skewness_p": skew_p,
            "kurtosis_b2p": round(b2_p, 3),
            "kurtosis_z": round(z_kurt, 3),
            "kurtosis_p": kurt_p,
            "is_multivariate_normal": bool(skew_p > params.alpha and kurt_p > params.alpha),
        },
        "collinearity": {
            "det_R": det_r,
            "condition_number": round(cond_num, 3),
            "vif": vifs,
            "moderate_vif_count": sum(
                1 for v in vifs.values() if params.vif_moderate <= v < params.vif_severe
            ),
            "severe_vif_count": sum(1 for v in vifs.values() if v >= params.vif_severe),
        },
        "bartlett": {"chi2": round(bart_stat, 3), "df": df_bart, "p_value": bart_p},
        "kmo_overall": round(kmo, 4),
        "pca": {
            "eigenvalues": [round(float(v), 4) for v in eigvals],
            "variance_explained_pct": [round(float(v), 2) for v in var_pct],
            "kaiser_components": kaiser_k,
        },
        "box_m": box_m,
    }


def _adaptive_psi(ref: np.ndarray, cur: np.ndarray, bins: int | None = None) -> float:
    n_ref = len(ref)
    b_count = bins or min(10, max(3, n_ref // 25))
    quantiles = np.linspace(0.0, 1.0, b_count + 1)
    edges = np.unique(np.quantile(ref, quantiles))
    if len(edges) < 2:
        return 0.0
    edges[0] = -np.inf
    edges[-1] = np.inf
    exp_counts, _ = np.histogram(ref, bins=edges)
    act_counts, _ = np.histogram(cur, bins=edges)
    eps = 1e-6
    exp_pct = np.clip(exp_counts / max(1, len(ref)), eps, None)
    act_pct = np.clip(act_counts / max(1, len(cur)), eps, None)
    return float(np.sum((act_pct - exp_pct) * np.log(act_pct / exp_pct)))


def compute_inferential_analysis(
    train_df: pd.DataFrame,
    test_df: pd.DataFrame,
    params: OdysseusParams = OdysseusParams(),
) -> dict[str, Any]:
    """Run inferential hypothesis tests across asset classes, regimes, and drift."""
    full_df = pd.concat([train_df, test_df], ignore_index=True)
    full_df["asset_class"] = np.where(
        full_df["symbol"].astype(str).str.startswith("BINANCE:"), "Crypto", "Equities"
    )

    # 1. Equities vs Crypto (Welch t + Mann-Whitney U + Rank-Biserial r)
    asset_tests: list[dict[str, Any]] = []
    eq = full_df[full_df["asset_class"] == "Equities"]
    cr = full_df[full_df["asset_class"] == "Crypto"]
    for col in ("abs_log_return_1m", "realized_vol_5m", "range_pct", "volume_ratio_5m"):
        x1 = eq[col].to_numpy(dtype=float)
        x2 = cr[col].to_numpy(dtype=float)
        t_stat, welch_p = stats.ttest_ind(x1, x2, equal_var=False)
        u_stat, mw_p = stats.mannwhitneyu(x1, x2, alternative="two-sided")
        rank_biserial = 1.0 - (2.0 * float(u_stat)) / (len(x1) * len(x2))
        asset_tests.append(
            {
                "metric": col,
                "equities_median": round(float(np.median(x1)), 6),
                "crypto_median": round(float(np.median(x2)), 6),
                "welch_t": round(float(t_stat), 3),
                "welch_p": float(welch_p),
                "mannwhitney_u": float(u_stat),
                "mannwhitney_p": float(mw_p),
                "rank_biserial_r": round(float(rank_biserial), 4),
                "significant_alpha_05": bool(mw_p < params.alpha),
            }
        )

    # 2. Volatility Regimes (Kruskal-Wallis + ANOVA on target_future_vol_5m)
    q33, q66 = np.quantile(train_df["realized_vol_5m"].to_numpy(dtype=float), [0.33, 0.66])
    regime_labels = np.where(
        full_df["realized_vol_5m"] <= q33,
        "LOW_VOL",
        np.where(full_df["realized_vol_5m"] >= q66, "HIGH_VOL_STRESS", "NORMAL"),
    )
    full_df["regime"] = regime_labels
    reg_groups = [
        full_df[full_df["regime"] == name]["target_future_vol_5m"].to_numpy(dtype=float)
        for name in ("LOW_VOL", "NORMAL", "HIGH_VOL_STRESS")
    ]
    kw_h, kw_p = stats.kruskal(*reg_groups)
    f_stat, anova_p = stats.f_oneway(*reg_groups)
    n_tot = sum(len(g) for g in reg_groups)
    eta2_h = float(max(0.0, (kw_h - 3 + 1) / max(1, n_tot - 3)))

    # 3. Pearson vs Spearman correlation against future volatility
    corr_rows: list[dict[str, Any]] = []
    y_vol = train_df["target_future_vol_5m"].to_numpy(dtype=float)
    for col in VOLATILITY_FEATURE_COLUMNS:
        x_col = train_df[col].to_numpy(dtype=float)
        pr, pp = stats.pearsonr(x_col, y_vol)
        sr, sp = stats.spearmanr(x_col, y_vol)
        corr_rows.append(
            {
                "feature": col,
                "pearson_r": round(float(pr), 4),
                "pearson_p": float(pp),
                "spearman_rho": round(float(sr), 4),
                "spearman_p": float(sp),
            }
        )

    # 4. Train vs Test Drift Audit (PSI + KS + Wasserstein W1)
    drift_rows: list[dict[str, Any]] = []
    for col in ANOMALY_FEATURE_COLUMNS:
        ref = train_df[col].to_numpy(dtype=float)
        cur = test_df[col].to_numpy(dtype=float)
        psi_val = _adaptive_psi(ref, cur)
        ks_stat, ks_p = stats.ks_2samp(ref, cur)
        w1 = float(stats.wasserstein_distance(ref, cur))
        is_drift = bool(
            (ks_p < params.alpha and psi_val >= 0.05) or (ks_p < 0.10 and psi_val >= 0.25)
        )
        drift_rows.append(
            {
                "feature": col,
                "psi": round(psi_val, 4),
                "ks_stat": round(float(ks_stat), 4),
                "ks_p": float(ks_p),
                "wasserstein_w1": round(w1, 6),
                "odysseus_drift_alert": is_drift,
            }
        )

    # 5. Ljung-Box Autocorrelation check on AAPL 1m log-returns & abs returns (clustering)
    aapl_ret = full_df[full_df["symbol"] == full_df["symbol"].iloc[0]]["log_return_1m"].to_numpy(
        dtype=float
    )
    lb_ret = _ljung_box(aapl_ret, max_lag=5)
    lb_abs = _ljung_box(np.abs(aapl_ret), max_lag=5)

    return {
        "equities_vs_crypto": asset_tests,
        "regime_kruskal_anova": {
            "kruskal_h": round(float(kw_h), 3),
            "kruskal_p": float(kw_p),
            "kruskal_eta2": round(eta2_h, 4),
            "anova_f": round(float(f_stat), 3),
            "anova_p": float(anova_p),
            "regime_medians": {
                name: round(float(np.median(grp)), 6)
                for name, grp in zip(
                    ("LOW_VOL", "NORMAL", "HIGH_VOL_STRESS"), reg_groups, strict=True
                )
            },
        },
        "target_correlations": corr_rows,
        "train_test_drift": drift_rows,
        "ljung_box_clustering": {"returns_lag5": lb_ret, "abs_returns_lag5": lb_abs},
    }


def _ljung_box(series: np.ndarray, max_lag: int = 5) -> dict[str, Any]:
    n = len(series)
    centered = series - np.mean(series)
    denom = float(np.dot(centered, centered))
    if denom <= 1e-12 or n <= max_lag + 1:
        return {"q_stat": 0.0, "df": max_lag, "p_value": 1.0}
    q_val = 0.0
    for k in range(1, max_lag + 1):
        rk = float(np.dot(centered[k:], centered[:-k]) / denom)
        q_val += (rk**2) / (n - k)
    q_val *= n * (n + 2)
    p_val = float(1.0 - stats.chi2.cdf(q_val, df=max_lag))
    return {"q_stat": round(q_val, 3), "df": max_lag, "p_value": p_val}


def run_sensitivity_analysis(
    train_df: pd.DataFrame,
    test_df: pd.DataFrame,
    params: OdysseusParams = OdysseusParams(),
    seed: int = 42,
) -> dict[str, Any]:
    """Perform multi-axis sensitivity sweeps across statistical tests and ML hyperparameters."""
    y_test_anom = test_df["has_anomaly_burst"].to_numpy(dtype=int)
    z_scores = test_df["max_tick_zscore"].to_numpy(dtype=float)

    # 1. Z-Score Threshold Sweep
    z_sweep: list[dict[str, Any]] = []
    for thr in (1.5, 2.0, 2.5, 3.0, 3.5, 4.0):
        preds = (z_scores >= thr).astype(int)
        fp = int(np.sum((preds == 1) & (y_test_anom == 0)))
        tn = int(np.sum((preds == 0) & (y_test_anom == 0)))
        z_sweep.append(
            {
                "threshold": thr,
                "precision": round(float(precision_score(y_test_anom, preds, zero_division=0)), 4),
                "recall": round(float(recall_score(y_test_anom, preds, zero_division=0)), 4),
                "f1": round(float(f1_score(y_test_anom, preds, zero_division=0)), 4),
                "fpr": round(fp / max(1, fp + tn), 4),
            }
        )

    # 2. Isolation Forest Contamination & Estimator Sensitivity
    x_tr_anom = train_df[ANOMALY_FEATURE_COLUMNS].to_numpy(dtype=float)
    x_te_anom = test_df[ANOMALY_FEATURE_COLUMNS].to_numpy(dtype=float)
    iforest_sweep: list[dict[str, Any]] = []
    for contam in (0.03, 0.05, 0.10, 0.20, 0.30, 0.38):
        pipe = Pipeline(
            [
                ("scaler", StandardScaler()),
                (
                    "iforest",
                    IsolationForest(n_estimators=150, contamination=contam, random_state=seed),
                ),
            ]
        )
        pipe.fit(x_tr_anom)
        scores = -pipe.decision_function(x_te_anom)
        preds = (scores >= 0.0).astype(int)
        iforest_sweep.append(
            {
                "contamination": contam,
                "precision": round(float(precision_score(y_test_anom, preds, zero_division=0)), 4),
                "recall": round(float(recall_score(y_test_anom, preds, zero_division=0)), 4),
                "f1": round(float(f1_score(y_test_anom, preds, zero_division=0)), 4),
                "pr_auc": round(float(average_precision_score(y_test_anom, scores)), 4),
            }
        )

    # 3. Mahalanobis Alpha & Regularization Sensitivity
    diag_base = compute_multivariate_diagnostics(train_df, ANOMALY_FEATURE_COLUMNS, params=params)
    x_all_anom = train_df[ANOMALY_FEATURE_COLUMNS].to_numpy(dtype=float)
    mu = np.mean(x_all_anom, axis=0)
    xc = x_all_anom - mu
    cov = np.cov(xc, rowvar=False) + np.eye(x_all_anom.shape[1]) * params.regularize_cov_eps
    d2 = np.sum((xc @ np.linalg.pinv(cov)) * xc, axis=1)
    mahal_sweep: list[dict[str, Any]] = []
    for alpha_m in (0.05, 0.01, 0.005, 0.001, 0.0001):
        crit = float(stats.chi2.ppf(1.0 - alpha_m, df=x_all_anom.shape[1]))
        mahal_sweep.append(
            {
                "alpha": alpha_m,
                "critical_chi2": round(crit, 3),
                "outliers_pct": round(float(np.mean(d2 > crit) * 100.0), 2),
            }
        )

    # 4. PSI Binning & Distribution Shift Sensitivity (Volatility Shock Power Curve)
    ref_vol = train_df["realized_vol_5m"].to_numpy(dtype=float)
    cur_vol = test_df["realized_vol_5m"].to_numpy(dtype=float)
    psi_bin_sweep = [
        {"bins": b, "psi_realized_vol_5m": round(_adaptive_psi(ref_vol, cur_vol, bins=b), 4)}
        for b in (3, 5, 8, 10, 15, 20)
    ]
    psi_shock_sweep: list[dict[str, Any]] = []
    for mult in (1.0, 1.15, 1.35, 1.60, 2.0):
        shocked = ref_vol * mult
        psi_val = _adaptive_psi(ref_vol, shocked)
        ks_stat, ks_p = stats.ks_2samp(ref_vol, shocked)
        psi_shock_sweep.append(
            {
                "scale_multiplier": mult,
                "psi": round(psi_val, 4),
                "ks_stat": round(float(ks_stat), 4),
                "ks_p": float(ks_p),
                "triggers_alert": bool(psi_val >= params.psi_critical),
            }
        )

    # 5. Ridge Regularization & Conformal Coverage (CQR) Sensitivity
    x_tr_vol = train_df[VOLATILITY_FEATURE_COLUMNS].to_numpy(dtype=float)
    y_tr_vol = train_df["target_future_vol_5m"].to_numpy(dtype=float)
    x_te_vol = test_df[VOLATILITY_FEATURE_COLUMNS].to_numpy(dtype=float)
    y_te_vol = test_df["target_future_vol_5m"].to_numpy(dtype=float)

    ridge_sweep: list[dict[str, Any]] = []
    for r_alpha in (0.01, 0.1, 1.0, 10.0, 100.0, 500.0):
        r_pipe = Pipeline([("scaler", StandardScaler()), ("reg", Ridge(alpha=r_alpha))])
        r_pipe.fit(x_tr_vol, y_tr_vol)
        preds = np.clip(r_pipe.predict(x_te_vol), 1e-8, None)
        ridge_sweep.append(
            {
                "ridge_alpha": r_alpha,
                "test_rmse": round(float(root_mean_squared_error(y_te_vol, preds)), 6),
                "test_qlike": round(compute_qlike(y_te_vol, preds), 4),
            }
        )

    # Split train_df chronologically into proper-train (75%) and conformal-cal (25%)
    cal_split = int(len(train_df) * 0.75)
    cqr_pipe = Pipeline([("scaler", StandardScaler()), ("reg", Ridge(alpha=1.0))])
    cqr_pipe.fit(x_tr_vol[:cal_split], y_tr_vol[:cal_split])
    cal_resid = np.abs(
        y_tr_vol[cal_split:] - np.clip(cqr_pipe.predict(x_tr_vol[cal_split:]), 1e-8, None)
    )
    te_preds = np.clip(cqr_pipe.predict(x_te_vol), 1e-8, None)

    cqr_sweep: list[dict[str, Any]] = []
    n_cal = len(cal_resid)
    for target_cov in (0.80, 0.90, 0.95, 0.99):
        q_level = min(1.0, np.ceil((n_cal + 1) * target_cov) / n_cal)
        q_conf = float(np.quantile(cal_resid, q_level))
        lo = np.maximum(0.0, te_preds - q_conf)
        hi = te_preds + q_conf
        emp_cov = float(np.mean((y_te_vol >= lo) & (y_te_vol <= hi)))
        cqr_sweep.append(
            {
                "target_coverage": target_cov,
                "q_conf": round(q_conf, 6),
                "empirical_test_coverage": round(emp_cov, 4),
                "mean_band_width": round(float(np.mean(hi - lo)), 6),
            }
        )

    # 6. Bootstrap 95% Confidence Intervals (B=1000) for PR-AUC & RMSE
    rng = np.random.default_rng(seed)
    best_if = Pipeline(
        [
            ("scaler", StandardScaler()),
            ("iforest", IsolationForest(n_estimators=150, contamination=0.35, random_state=seed)),
        ]
    )
    best_if.fit(x_tr_anom)
    if_scores = -best_if.decision_function(x_te_anom)

    n_te = len(y_test_anom)
    boot_z_ap, boot_if_ap, boot_rmse = [], [], []
    for _ in range(params.bootstrap_resamples):
        idx = rng.integers(0, n_te, size=n_te)
        if y_test_anom[idx].sum() > 0:
            boot_z_ap.append(float(average_precision_score(y_test_anom[idx], z_scores[idx])))
            boot_if_ap.append(float(average_precision_score(y_test_anom[idx], if_scores[idx])))
        boot_rmse.append(float(root_mean_squared_error(y_te_vol[idx], te_preds[idx])))

    return {
        "zscore_threshold_sweep": z_sweep,
        "iforest_contamination_sweep": iforest_sweep,
        "mahalanobis_alpha_sweep": mahal_sweep,
        "psi_bin_sweep": psi_bin_sweep,
        "psi_shock_sweep": psi_shock_sweep,
        "ridge_alpha_sweep": ridge_sweep,
        "conformal_cqr_sweep": cqr_sweep,
        "bootstrap_95ci": {
            "resamples": params.bootstrap_resamples,
            "zscore_pr_auc_ci95": [
                round(float(x), 4) for x in np.quantile(boot_z_ap, [0.025, 0.975])
            ],
            "iforest_pr_auc_ci95": [
                round(float(x), 4) for x in np.quantile(boot_if_ap, [0.025, 0.975])
            ],
            "ridge_rmse_ci95": [round(float(x), 6) for x in np.quantile(boot_rmse, [0.025, 0.975])],
        },
        "baseline_mahalanobis_pct": diag_base["mahalanobis"]["outliers_pct"],
    }


def run_full_odysseus_audit(
    symbols: list[str] | None = None,
    minutes: int = 360,
    seed: int = 42,
    output_json: Path = Path("artifacts/odysseus_statistical_audit.json"),
) -> dict[str, Any]:
    """Execute end-to-end EDA, inferential, multivariate & sensitivity audit."""
    settings = get_settings()
    active_symbols = symbols or settings.symbols
    params = OdysseusParams()

    raw_df = generate_synthetic_ohlcv_dataset(
        symbols=active_symbols,
        minutes=minutes,
        ticks_per_minute=12,
        seed=seed,
        anomaly_probability=0.035,
    )
    supervised_df = build_future_volatility_target(raw_df, horizon=5)
    train_df, test_df = chronological_split_by_symbol(supervised_df, train_ratio=0.75)

    descriptive = compute_descriptive_table(
        supervised_df, VOLATILITY_FEATURE_COLUMNS + ["target_future_vol_5m"], params=params
    )
    supervised_with_class = supervised_df.copy()
    supervised_with_class["asset_class"] = np.where(
        supervised_with_class["symbol"].astype(str).str.startswith("BINANCE:"), "Crypto", "Equities"
    )
    multivariate = compute_multivariate_diagnostics(
        supervised_with_class,
        ANOMALY_FEATURE_COLUMNS,
        group_col="asset_class",
        params=params,
    )
    inferential = compute_inferential_analysis(train_df, test_df, params=params)
    sensitivity = run_sensitivity_analysis(train_df, test_df, params=params, seed=seed)

    audit = {
        "odysseus_params": params.__dict__,
        "dataset_summary": {
            "total_rows": int(len(supervised_df)),
            "train_rows": int(len(train_df)),
            "test_rows": int(len(test_df)),
            "duplicates": int(supervised_df.duplicated(subset=["symbol", "window_start"]).sum()),
            "symbols": active_symbols,
        },
        "descriptive_statistics": descriptive,
        "multivariate_diagnostics": multivariate,
        "inferential_analysis": inferential,
        "sensitivity_analysis": sensitivity,
    }

    output_json.parent.mkdir(parents=True, exist_ok=True)
    output_json.write_text(json.dumps(audit, indent=2), encoding="utf-8")
    return audit


if __name__ == "__main__":
    result = run_full_odysseus_audit()
    print(json.dumps(result, indent=2))
