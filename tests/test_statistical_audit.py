"""Unit tests for Odysseus-calibrated statistical, inferential, and sensitivity audit."""

from pathlib import Path

from src.ml.statistical_audit import OdysseusParams, run_full_odysseus_audit


def test_odysseus_full_statistical_and_sensitivity_audit(tmp_path: Path) -> None:
    out_json = tmp_path / "audit.json"
    audit = run_full_odysseus_audit(
        symbols=["AAPL", "BINANCE:BTCUSDT"],
        minutes=80,
        seed=42,
        output_json=out_json,
    )

    assert out_json.exists()
    assert audit["odysseus_params"]["alpha"] == OdysseusParams.alpha
    assert audit["odysseus_params"]["alpha_mahalanobis"] == 0.001
    assert audit["dataset_summary"]["duplicates"] == 0

    mv = audit["multivariate_diagnostics"]
    assert mv["mardia"]["is_multivariate_normal"] is False
    assert "kmo_overall" in mv
    assert "box_m" in mv and mv["box_m"] is not None

    inf = audit["inferential_analysis"]
    assert len(inf["equities_vs_crypto"]) == 4
    assert "kruskal_h" in inf["regime_kruskal_anova"]
    assert len(inf["train_test_drift"]) == 6

    sens = audit["sensitivity_analysis"]
    assert len(sens["zscore_threshold_sweep"]) == 6
    assert len(sens["iforest_contamination_sweep"]) == 6
    assert len(sens["conformal_cqr_sweep"]) == 4
    assert len(sens["bootstrap_95ci"]["iforest_pr_auc_ci95"]) == 2
