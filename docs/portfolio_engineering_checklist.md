# Senior Data Science & MLOps Portfolio Playbook

**Author:** Guillén Concepción — *Senior Data Scientist & MLOps Engineer*  
**Purpose:** Universal engineering, statistical rigor, MLOps, FinOps, and publishing checklist to replicate across **all future portfolio repositories** before pushing to GitHub or sharing on LinkedIn.

> **Tip (Antigravity):** Run `/learn` in any workspace when you want Antigravity to persist these portfolio standards globally across future projects.

---

## 1. Data Engineering & Streaming Standards
- [ ] **Typed Contracts at the Edge:** Enforce Pydantic v2 models + JSON Schema contract parity tests (`tests/test_schemas.py`), routing malformed payloads to a dedicated Dead-Letter Queue (DLQ) with a replay CLI (`--dry-run` + batch replay).
- [ ] **Deterministic Idempotency:** Compute stable content hashes (e.g., SHA-256 `trade_id`) so `at-least-once` broker retries converge cleanly without duplicates.
- [ ] **Bounded State & Checkpoints:** Partition NoSQL/time-series keys safely (e.g., `(entity, date)` + TWCS/TTL), configure `maxOffsetsPerTrigger` backpressure limits, and use PersistentVolumeClaims (`PVC`, never `emptyDir`) in Kubernetes.
- [ ] **Reproducible Demo Fallback:** Include an `auto` deterministic synthetic data generator (with realistic mean-reversion + labeled anomaly injections) so reviewers can run the entire stack 24/7 with zero external API keys.

## 2. Quantitative Data Science & MLOps Standards
- [ ] **Zero Training-Serving Skew:** Place feature transforms in one pure, causal library module imported identically by offline training notebooks, batch trainers, and real-time inference APIs.
- [ ] **Leakage-Free Validation:** Split strictly chronologically per entity (`window_start`), tune with walk-forward `TimeSeriesSplit`, and benchmark every ML model against a strong domain baseline (`Z-Score`, `EWMA persistence`) using domain-appropriate losses (`PR-AUC`, `QLIKE`).
- [ ] **Uncertainty & Statistical Governance (Odysseus Pattern):** Quantify multicollinearity (`VIF`), multivariate normality (`Mardia`), covariance shifts (`Box's M`, `Mahalanobis`), drift (`PSI`, `KS`, `Wasserstein W1`), bootstrap CIs, and **Conformal Prediction (CQR)** bands surfaced live in the serving API.
- [ ] **Fast Cold Start & Experiment Tracking:** Track runs in MLflow and bake pre-trained lightweight bundles (`artifacts/`) into serving container images so Kubernetes `readinessProbe` checks pass immediately.

## 3. Observability, Security & FinOps Guardrails
- [ ] **Low-Cardinality Telemetry:** Never put raw URL paths, IDs, or symbols into unbounded Prometheus `endpoint` labels—normalize via route templates (`route.path`).
- [ ] **Pin Dashboard Plugin Versions:** Pin external Grafana plugins (`yesoreyeram-infinity-datasource 3.7.1`) in both `Dockerfile.grafana` and Kubernetes manifests, validating JSON syntax in CI.
- [ ] **Zero-Cost Hybrid Cloud Telemetry:** When forwarding metrics to Grafana Cloud via `remote_write`, apply `write_relabel_configs` to drop noisy runtime/GC metrics and keep active series well below the `10,000` Free Forever cap (`$0`).
- [ ] **Secrets & Container Hygiene:** Non-root Docker/Podman users, `.env` / `secrets.yaml` / cloud push configs strictly excluded in `.gitignore`, accompanied by `.example` templates.

## 4. CI/CD, Testing & Open-Source Polish
- [ ] **Automated CI Gates:** `ruff check`, `ruff format --check`, `mypy`, schema/dashboard JSON/YAML validation, `pytest --cov` targeting **>= 80–85% coverage** (including mocked I/O reconnect loops), Kustomize build, and container build checks.
- [ ] **Architecture & Visual Proof:** Include C4 Levels 1–3, Flowcharts, and Sequence Diagrams in Mermaid (`docs/architecture.md` + `README.md`), plus a lightweight animated GIF (`~1 MB`), HD walkthrough video (`MP4`), and clear Business Impact metrics before publishing on GitHub & LinkedIn.
- [ ] **OSS Completeness:** Include `LICENSE`, `SECURITY.md`, `CONTRIBUTING.md`, `.github/PULL_REQUEST_TEMPLATE.md`, and complete author credentials (`Guillén Concepción`).
