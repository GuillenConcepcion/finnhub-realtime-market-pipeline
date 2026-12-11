<p align="center">
  <img src="docs/images/odysseusquant_hero_banner.jpg" alt="OdysseusQuant — Real-Time Market Streaming & Conformal MLOps" width="100%" />
</p>

# OdysseusQuant — Real-Time Market Streaming & Conformal MLOps

> **Technical Repository:** `finnhub-realtime-market-pipeline`  

[![CI Pipeline](https://img.shields.io/badge/CI-Ruff%20%7C%20Mypy%20%7C%20Pytest%20(28)-blue?style=flat-square)](#ci-cd--testing)
[![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.8%20KRaft-231F20?style=flat-square&logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5%20Structured%20Streaming-E25A1C?style=flat-square&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Apache Cassandra](https://img.shields.io/badge/Apache%20Cassandra-4.1%20TWCS-1287B1?style=flat-square&logo=apachecassandra&logoColor=white)](https://cassandra.apache.org/)
[![scikit-learn](https://img.shields.io/badge/scikit--learn-1.10-F7931E?style=flat-square&logo=scikitlearn&logoColor=white)](https://scikit-learn.org/)
[![MLflow](https://img.shields.io/badge/MLflow-3.18-0194E2?style=flat-square&logo=mlflow&logoColor=white)](https://mlflow.org/)
[![Grafana](https://img.shields.io/badge/Grafana-11.3-F46800?style=flat-square&logo=grafana&logoColor=white)](https://grafana.com/)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-Kustomize-326CE5?style=flat-square&logo=kubernetes&logoColor=white)](https://kubernetes.io/)

An end-to-end, production-grade **real-time financial market streaming, quantitative Data Science, and MLOps platform** engineered with **Finnhub WebSocket API**, **Apache Kafka (KRaft)**, **Apache Spark Structured Streaming**, **Apache Cassandra**, **scikit-learn**, **MLflow**, **FastAPI**, **Prometheus**, **Grafana**, and **Kubernetes (Kustomize)**.

> Inspired by [finnhub-streaming-data-pipeline by RSKriegs](https://github.com/RSKriegs/finnhub-streaming-data-pipeline) and evolved to **Senior Data Science & MLOps production standards**: KRaft broker architecture, Pydantic v2 contracts with Dead-Letter Queue (DLQ) isolation & replay CLI, mean-reverting OU-GBM simulator, executor-side Spark `foreachPartition` writes (`maxOffsetsPerTrigger`, `trade_id` tie-breaking), Cassandra TWCS date-bucketed partitioning, shared causal feature engineering with walk-forward MLflow benchmarking + Conformal Prediction (`CQR95`), FastAPI WebSocket + 3-tab Web Platform, 4 Grafana dashboards (Infinity `3.7.1`), and hybrid Grafana Cloud `remote_write` with FinOps relabeling.

---

## 🎯 Project Objectives, Business Benefits & Quantifiable Impact

| Dimension | Objectives & Benefits | Measured Results in Repository |
| :--- | :--- | :--- |
| **Streaming Reliability** | Zero duplicate ingestion & resilient micro-batch recovery across UTC midnight without coordinator OOMs | Deterministic 32-char `SHA-256` `trade_id`, DLQ isolation + replay CLI, `maxOffsetsPerTrigger=5000`, K8s `spark-checkpoints-pvc` |
| **Quantitative ML Precision** | Eliminate training-serving skew & replace univariate Z-score noise with multivariate regime & volatility scoring | Isolation Forest **`PR-AUC 0.9579`** vs. Z-Score `0.3896`; `Ridge` 5m volatility **QLIKE `1.2147`** vs. EWMA `178.7655` |
| **Statistical & Conformal Rigor** | Formally validate model assumptions and deliver calibrated uncertainty bounds to downstream consumers | Odysseus audit (`KMO 0.8046`, Mardia $p=0.0$, Box's M $p=0.0119$); online **`CQR 95%` (`±148.2 bps`, `94.38%` empirical coverage)** |
| **Hybrid Cloud FinOps ($0)** | Demonstrate real-time cloud observability without surprise billing or high-cardinality explosions | Route-template normalized Prometheus labels + `write_relabel_configs` keeping Grafana Cloud strictly within Free Forever limits |
| **Production Engineering** | One-command Podman deployment, deterministic tests, and complete OSS governance ready for team adoption | `ruff`, `mypy`, Grafana JSON + Kustomize YAML checks, **28 / 28 tests (`85%` coverage)** |

---

## 🎬 Live Platform Demo

![Finnhub Quant & MLOps Platform Walkthrough](docs/demo/finnhub_platform_demo.gif)

- **Full Continuous HD Walkthrough Video:** [Finnhub Quant & MLOps End-to-End Demo (MP4, 7.0 MB)](docs/demo/finnhub_platform_demo.mp4)
- **Live UI & API Artifacts (`docs/demo/`):** [Web Live Market + CQR95](docs/demo/01_web_live_market.png) · [Web ML Benchmarks](docs/demo/02_web_ml_benchmarks.png) · [Web Odysseus Workbench](docs/demo/03_web_odysseus_workbench.png) · [FastAPI Swagger Docs](docs/demo/04_fastapi_swagger_docs.png) · [Grafana Pipeline SLIs](docs/demo/05_grafana_pipeline_slis.png) · [Grafana Market Analytics](docs/demo/06_grafana_market_analytics.png) · [Grafana ML Models & Drift](docs/demo/07_grafana_ml_models.png) · [Grafana Odysseus Audit](docs/demo/08_grafana_odysseus_audit.png) · [Grafana Cloud Telemetry](docs/demo/09_grafana_cloud_slis.png)
- **Odysseus Diagnostic Figures (`docs/figures/`):** [EDA Distributions](docs/figures/01_eda_distributions.png) · [Multivariate VIF & PCA](docs/figures/02_multivariate_vif_pca.png) · [Anomaly & PSI Drift Sensitivity](docs/figures/03_sensitivity_anomaly_drift.png) · [Mahalanobis & Conformal CQR](docs/figures/04_sensitivity_mahalanobis_cqr.png)

---

## 🏗️ End-to-End Architecture (Flow, C4 & Sequence)

> Full **C4 Model (Levels 1–3)**, detailed ADRs (001–008), and stack diagrams: [docs/architecture.md](docs/architecture.md)

### 1. System Data & MLOps Flowchart

```mermaid
flowchart LR
    subgraph L1["1. Data Ingestion"]
        FH["Finnhub WebSocket API<br/>(or GBM Jump Simulator)"]
        PR["Python Async Producer<br/>Pydantic v2 + Prometheus :8000"]
        FH --> PR
    end

    subgraph L2["2. Message Broker (Kafka KRaft)"]
        T_RAW["Topic: market.trades.raw"]
        T_DLQ["Topic: market.trades.dlq<br/>(+ dlq_replay CLI)"]
        T_BARS["Topic: market.candles.1m"]
    end

    subgraph L3["3. Stream Processing (Spark 3.5)"]
        SP["Structured Streaming<br/>Watermark 10s | 1m OHLCV + VWAP<br/>foreachPartition + Prometheus :8001"]
    end

    subgraph L4["4. Serving DB (Cassandra 4.1)"]
        C1["trades_by_symbol<br/>((symbol, trade_date), event_time)"]
        C2["ohlcv_1m_by_symbol<br/>((symbol, trade_date), window_start)"]
        C3["market_anomalies<br/>TWCS Compaction"]
    end

    subgraph ML["5. Quantitative ML & MLOps"]
        FE["Causal Feature Engineering<br/>(Zero Training-Serving Skew)"]
        TR["Walk-Forward Training & Benchmark<br/>Isolation Forest + Ridge/HGBR"]
        MLF["MLflow SQLite Registry<br/>+ artifacts/market_ml_bundle.joblib"]
        FE --> TR --> MLF
    end

    subgraph L5["6. Serving, Web Terminal & Observability"]
        API["FastAPI Async Serving :8080<br/>REST + /ws/market + /dashboard<br/>Online ML + Drift Metrics"]
        PROM["Prometheus :9090"]
        GRAF["Grafana 11.3 :3000<br/>4 Dashboards + 4 Alert Rules"]
        API --> GRAF
        PROM --> GRAF
    end

    PR -->|Validated JSON| T_RAW
    PR -->|Contract Errors| T_DLQ
    T_RAW --> SP
    SP --> T_BARS
    SP -->|Partition-Scoped Batches| C1 & C2 & C3
    C1 & C2 & C3 -->|Async Cross-Midnight Reads| API
    MLF --> API
    FE --> API
    PR & SP & API -->|Scrape /metrics| PROM
```

### 2. Real-Time Tick-to-CQR Inference Sequence

```mermaid
sequenceDiagram
    autonumber
    participant Feed as Finnhub WS / OU-GBM Simulator
    participant Prod as Python Producer (:8000)
    participant Kafka as Kafka KRaft (.raw / .dlq)
    participant Spark as PySpark Streaming (:8001)
    participant Cass as Cassandra 4.1 (TWCS)
    participant API as FastAPI + ML Bundle (:8080)
    participant Obs as Web UI / Grafana (:3000 & Cloud)

    Feed->>Prod: Raw tick JSON {s, p, v, t, c}
    Prod->>Prod: Pydantic v2 validation + SHA-256 trade_id
    alt Malformed Payload
        Prod->>Kafka: Route to market.trades.dlq
    else Valid Tick
        Prod->>Kafka: Idempotent publish (acks=all, key=symbol)
    end
    Kafka->>Spark: Read microbatch (maxOffsetsPerTrigger=5000)
    Spark->>Spark: 1m OHLCV+VWAP (trade_id tie-break) + Z-Score
    Spark->>Cass: foreachPartition UNLOGGED batch ((symbol, trade_date))
    Obs->>API: /ws/market or GET /api/v1/ml/predict/{symbol}
    API->>Cass: Concurrent execute_async [today, yesterday]
    Cass-->>API: Chronological 1m OHLCV bars
    API->>API: compute_bar_features() + IForest + Ridge + CQR95
    API-->>Obs: Volatility bps, [cqr_low_5m, cqr_high_5m], regime & drivers
    Prod-->>Obs: Metrics via Prometheus -> local Grafana & Cloud remote_write
```

*(See [docs/architecture.md](docs/architecture.md#2-c4-architecture-model) for C4 Context, Container, and Component diagrams.)*

---

## ✨ Key Engineering & Data Science Highlights

| Layer | Technology | Senior Production Design Decisions |
| :--- | :--- | :--- |
| **1. Data Ingestion** | Python 3.12, `websockets`, `pydantic v2`, `confluent-kafka` | Exponential backoff + jitter WebSocket recovery, deterministic 32-char SHA-256 `trade_id` for idempotency, strict JSON Schema validation with DLQ routing (`market.trades.dlq`) + `dlq_replay.py` CLI, and `auto` fallback to a Geometric Brownian Motion (GBM) jump-diffusion simulator. |
| **2. Message Broker** | Apache Kafka 3.8 (KRaft) | ZooKeeper-free KRaft deployment, Snappy compression, idempotent producer (`acks=all`, `enable.idempotence=true`), symbol-keyed partitioning to preserve per-ticker ordering. |
| **3. Stream Processing** | Apache Spark 3.5 Structured Streaming | Explicit `StructType` schema enforcement, event-time watermarking (`10 seconds`), stateful 1m OHLCV + VWAP aggregations, executor-side `foreachPartition` Cassandra writes (zero driver `.collect()`), and `SparkPrometheusListener` exporting microbatch metrics on `:8001/metrics`. |
| **4. Serving Database** | Apache Cassandra 4.1 | Composite date-bucketed partition keys `((symbol, trade_date), ...)` preventing unbounded wide partitions, `TimeWindowCompactionStrategy` (TWCS), TTL retention, partition-scoped `UNLOGGED` batch upserts, and async `execute_async` reads spanning `[today, yesterday]` across UTC midnight. |
| **5. Quantitative ML & MLOps** | `scikit-learn`, `pandas`, `MLflow`, `joblib` | Shared causal feature module (`src/features/engineering.py`) eliminating training-serving skew; chronological walk-forward CV (`TimeSeriesSplit`); Isolation Forest vs. Z-Score anomaly benchmark; 5m realized volatility forecasting + market regime detection + top-3 feature drivers; tracked in MLflow (`sqlite:///mlflow.db`) and explored in CRISP-DM notebook `notebooks/01_eda_and_ml_benchmark.ipynb`. |
| **6. Serving, UI & Observability** | FastAPI, WebSockets, Prometheus, Grafana 11.3 | Concurrent async endpoints + 1.5s TTL summary cache, `/ws/market` live WebSocket push, self-contained 3-tab HTML5/Canvas `/dashboard` Web Platform (Live Market, ML Benchmarks & Forecast, Odysseus Statistical & Sensitivity Workbench), **4 Grafana dashboards** (*SLIs & Ops*, *Market Analytics*, *ML Models & Drift*, *Odysseus Statistical Audit*), and **4 provisioned alert rules** (Lag, DLQ, Kafka Errors, ML Feature Drift). |
| **Platform & CI/CD** | `uv`, Podman/Docker Compose, Kubernetes (Kustomize), GitHub Actions | Multi-stage non-root `uv` images (pre-bundled Spark Kafka JARs & Grafana Infinity plugin), memory-tuned `compose.yaml`, Kustomize ConfigMaps (`prometheus-config`, `grafana-datasources`) + HPA, and CI gating (`ruff`, `mypy`, JSON validation, `pytest`, schema drift test, container builds). |

---

## 📊 Quantitative ML Benchmarks (CRISP-DM & Walk-Forward Validation)

Evaluated via `uv run python -m src.ml.train` (`360` simulated 1m bars across `AAPL`, `MSFT`, `NVDA`, `AMZN`, `BINANCE:BTCUSDT`, `BINANCE:ETHUSDT`; strict chronological `75% train / 25% test` split = `1,596` train / `534` test rows with `205` labeled `ANOMALY_BURST` ground-truth windows):

### 1. Multivariate Anomaly Detection: Z-Score Baseline vs. Isolation Forest
| Detector | Precision | Recall | F1-Score | PR-AUC | Confusion Matrix (TP / FP / TN / FN) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Z-Score Baseline** (`z >= 2.5`) | `0.7407` | `0.0976` | `0.1724` | `0.3896` | `20 / 7 / 322 / 185` |
| **Isolation Forest** (`6 microstructure features`) | **`0.8750`** | **`0.9220`** | **`0.8979`** | **`0.9579`** | `189 / 27 / 302 / 16` |

### 2. Short-Horizon (5-Minute) Realized Volatility Forecasting
| Model | Walk-Forward CV RMSE | Test RMSE | Test MAE | Test QLIKE | CQR 95% Half-Width |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **EWMA Persistence Baseline** | — | `0.011350` | `0.009038` | `178.7655` | — |
| **Walk-Forward Selected ML (`Ridge`)** | `0.007784` | **`0.008364`** | **`0.006556`** | **`1.2147`** | **`±148.20 bps`** |

*(Candidate comparison in 3-fold `TimeSeriesSplit`: `Ridge` `0.007784` vs. `HistGradientBoostingRegressor` `0.007850`.)*

### 3. Odysseus Statistical Audit & Sensitivity Highlights
Full dossier: [statistical_and_sensitivity_report.md](docs/statistical_and_sensitivity_report.md) · Deep Engineering Audit & P0/P1/P2 Roadmap: [project_audit_and_roadmap.md](docs/project_audit_and_roadmap.md) · Notebook: [02_odysseus_eda_inferential_sensitivity.ipynb](notebooks/02_odysseus_eda_inferential_sensitivity.ipynb) · Stack Flowchart: [architecture.md](docs/architecture.md#technology-stack-flowchart-data-streaming-ml--mlops)
- **Multivariate Normality & Heteroscedasticity:** Mardia test rejects normality ($b_{1,p}=33.324, b_{2,p}=115.093, p=0.0$); Box's M test confirms heterogeneous covariances between Equities and Crypto ($M=38.301, p=0.0119$).
- **Sampling Adequacy & Collinearity:** $\text{KMO}=0.8046$ (*Meritorious*), Bartlett $\chi^2=12488.65$ ($p=0.0$), 2 Kaiser PCA components (`76.67%` variance), and severe VIF in `range_pct` (`26.068`) & `intra_bar_cv` (`19.600`) justifying `Ridge`.
- **Bootstrap 95% CI ($B=1,000$) & Conformal Prediction (CQR):** Disjoint PR-AUC intervals (`[0.2909, 0.4043]` Z-Score vs. `[0.9678, 0.9922]` Isolation Forest) and **`94.38%`** empirical out-of-time CQR coverage for the `95%` target.

---

## 📁 Project Structure

```text
finnhub-realtime-market-pipeline/
├── .github/workflows/ci.yml           # Ruff, Mypy, Grafana JSON check, Pytest, Kustomize & builds
├── artifacts/
│   ├── ml_benchmark_report.json       # Latest serialized walk-forward ML benchmark report
│   └── odysseus_statistical_audit.json# Odysseus EDA, inferential, multivariate & sensitivity JSON
├── docs/
│   ├── architecture.md                # C4 diagrams (L1-L3), Sequence flows & ADRs (001-008)
│   ├── project_audit_and_roadmap.md   # Deep codebase audit, coverage & P0/P1/P2 roadmap
│   ├── portfolio_engineering_checklist.md # Reusable Senior MLOps blueprint for all repos
│   ├── linkedin_github_launch_guide.md # GitHub tags/checklist & LinkedIn launch posts (ES/EN)
│   ├── statistical_and_sensitivity_report.md # Odysseus statistical & sensitivity dossier
│   ├── demo/                          # Unified MP4 video, animated GIF & 9 HD artifact PNGs
│   ├── figures/                       # Diagnostic EDA, VIF/PCA, PSI & CQR sensitivity PNGs
│   └── images/odysseusquant_hero_banner.jpg # OdysseusQuant 16:9 digital hero cover artwork
├── infra/
│   ├── cassandra/init.cql             # TWCS keyspace & time-series tables
│   ├── grafana/
│   │   ├── dashboards/
│   │   │   ├── market_pipeline_dashboard.json   # SLIs, Equities & Crypto dual-axis, Spark latency
│   │   │   ├── market_analytics_dashboard.json  # $symbol Candlesticks, VWAP, Z-Score anomalies
│   │   │   ├── market_ml_dashboard.json         # ML benchmarks, 5m volatility forecast & drift
│   │   │   └── odysseus_statistical_dashboard.json # Odysseus VIF, univariate/multivariate & sensitivity
│   │   └── provisioning/
│   │       ├── alerting/alerts.yml              # 4 provisioned rules (Lag, DLQ, Kafka, ML Drift)
│   │       ├── dashboards/dashboards.yml
│   │       └── datasources/datasources.yml      # Prometheus + Infinity (MarketServingAPI)
│   └── prometheus/prometheus.yml      # Scrape targets: producer:8000, serving-api:8080, spark:8001
├── k8s/
│   ├── base/                          # Namespace, ConfigMaps, StatefulSets, Deployments, Monitoring
│   └── overlays/prod/                 # Production replicas & HPA patches
├── notebooks/
│   ├── 01_eda_and_ml_benchmark.ipynb  # CRISP-DM EDA, fat-tail analysis, ML benchmarks & MLflow
│   └── 02_odysseus_eda_inferential_sensitivity.ipynb # Odysseus inferential & sensitivity audit
├── schemas/market_trade.schema.json   # Canonical JSON Schema contract (CI drift-checked)
├── scripts/
│   ├── demo.py                        # Automated end-to-end live pipeline demo & health verifier
│   ├── generate_odysseus_figures.py   # Render stand-alone statistical & sensitivity figures
│   └── sync_grafana_cloud.py          # Sync 4 dashboards & Prometheus remote_write to Grafana Cloud
├── src/
│   ├── common/                        # Typed pydantic-settings config, structlog, Pydantic schemas
│   ├── features/                      # Causal financial feature engineering (no train-serve skew)
│   ├── ingestion/                     # Finnhub WS client, GBM simulator, Kafka publisher, dlq_replay
│   ├── ml/                            # Walk-forward trainer, MLflow logger, online scoring & Odysseus audit
│   ├── processing/                    # PySpark transforms, foreachPartition runner, async Cassandra repo
│   └── serving/                       # FastAPI REST + /ws/market + /api/v1/ml/* + /dashboard UI
├── tests/                             # 28 unit & integration tests across all layers (85% cov)
├── compose.yaml                       # Full local Podman / Docker Compose stack
├── Dockerfile.app                     # Multi-stage uv image (Producer & FastAPI + ML inference)
├── Dockerfile.grafana                 # Grafana 11.3 with pinned Infinity 3.7.1 datasource plugin
├── Dockerfile.spark                   # Multi-stage uv + OpenJDK 17 image + pre-bundled Kafka JARs
├── Makefile                           # setup, lint, format, typecheck, test, train, demo, up, down
└── pyproject.toml                     # uv dependencies, Ruff, Mypy, Pytest configuration
```

---

## 🚀 Quick Start

### Option A: Full Stack with Podman or Docker Compose

```bash
# 1. Clone and enter the repository
git clone https://github.com/GuillenConcepcion/finnhub-realtime-market-pipeline.git
cd finnhub-realtime-market-pipeline

# 2. Optional: configure your Finnhub API key (leave empty to auto-run the GBM simulator)
cp .env.example .env

# 3. Train & export the ML bundle (optional — serving-api also auto-bootstraps if absent)
uv sync --all-groups
make train

# 4. Launch the entire pipeline (using Docker or Podman)
docker compose -f compose.yaml up -d --build
# Or with Podman:
podman compose -f compose.yaml up -d --build
```

Once healthy, run the automated live demo verification or open the dashboards directly:

```bash
# Run automated end-to-end live demo (auto-detects Docker localhost or Podman WSL2 IP)
make demo
# Or stream 3 live snapshots for a specific symbol:
uv run python scripts/demo.py --symbol NVDA --watch 3 --interval 5
```

- **Interactive 3-Tab Quant & MLOps Web Platform (Market + ML + Odysseus Workbench):** [http://localhost:8080/dashboard](http://localhost:8080/dashboard)
- **Grafana SLIs & Ops Dashboard:** [http://localhost:3000/d/finnhub-market-pipeline](http://localhost:3000/d/finnhub-market-pipeline) (`admin` / `admin`)
- **Grafana Market Analytics (`$symbol`):** [http://localhost:3000/d/finnhub-market-analytics](http://localhost:3000/d/finnhub-market-analytics)
- **Grafana ML Models & Drift:** [http://localhost:3000/d/finnhub-market-ml](http://localhost:3000/d/finnhub-market-ml)
- **Grafana Odysseus Statistical & Sensitivity Audit:** [http://localhost:3000/d/finnhub-odysseus-audit](http://localhost:3000/d/finnhub-odysseus-audit)
- **FastAPI Serving Swagger UI & ML/Audit Endpoints:** [http://localhost:8080/docs](http://localhost:8080/docs) (`/api/v1/ml/benchmark`, `/api/v1/ml/predict/{symbol}`, `/api/v1/ml/anomalies/{symbol}`, `/api/v1/ml/audit`, `/api/v1/ml/audit/vif`, `/api/v1/ml/audit/sensitivity`, `/ws/market`)
- **Prometheus Targets & Metrics:** [http://localhost:9090](http://localhost:9090)
- **Spark Streaming Metrics:** [http://localhost:8001/metrics](http://localhost:8001/metrics) · **Producer Metrics:** [http://localhost:8000/metrics](http://localhost:8000/metrics)

> [!NOTE]
> **Podman on Windows (WSL2):** If your Podman machine runs with `UserModeNetworking: false`, published ports bind to the WSL2 VM IP (e.g. `172.17.212.149`) rather than `127.0.0.1`. `scripts/demo.py` resolves that IP automatically via `podman machine ssh`.

### Option B: Local ML Experimentation, Notebook & Development (`uv`)

```bash
# Install Python 3.12 toolchain, MLflow, Jupyter kernel & dev dependencies
uv sync --all-groups

# Train models, run walk-forward CV benchmarks & log runs to MLflow (sqlite:///mlflow.db)
make train

# Browse experiments, parameters, metrics & sklearn artifacts in MLflow UI
uv run mlflow ui --backend-store-uri sqlite:///mlflow.db

# Inspect or replay Dead-Letter Queue payloads
uv run python -m src.ingestion.dlq_replay --dry-run --max-messages 50

# Run static analysis, type checking, and tests
make lint
make typecheck
make test
```

Open [notebooks/01_eda_and_ml_benchmark.ipynb](notebooks/01_eda_and_ml_benchmark.ipynb) with the `.venv` Python 3.12 kernel to explore the full CRISP-DM analysis interactively.

### Option C: Sync Dashboards & Prometheus `remote_write` to Grafana Cloud

```bash
# 1. Populate GRAFANA_CLOUD_API_TOKEN & GRAFANA_CLOUD_PROM_* in .env (see .env.example)
# 2. Validate dashboard datasource remapping cleanly
uv run python scripts/sync_grafana_cloud.py --dry-run

# 3. Upload all 4 dashboards to Grafana Cloud and generate gitignored prometheus.cloud.yml
make cloud-sync

# 4. Recreate Prometheus with remote_write enabled
PROMETHEUS_CONFIG_FILE=./infra/prometheus/prometheus.cloud.yml \
  podman compose -f compose.yaml up -d --no-deps prometheus
```

### Option D: Kubernetes Deployment (Kustomize)

```bash
# Copy and populate your secrets manifest (never commit real tokens)
cp k8s/base/secrets.yaml.example k8s/base/secrets.yaml

# Preview or apply the production overlay
kubectl kustomize k8s/overlays/prod
kubectl apply -k k8s/overlays/prod
```

---

## 🧪 CI/CD & Testing

Every pull request runs automated verification via [ci.yml](.github/workflows/ci.yml):
- **Code Style & Imports:** `ruff check src tests scripts` and `ruff format --check src tests scripts`
- **Static Typing:** `mypy src scripts`
- **Dashboard & Schema Integrity:** JSON syntax check across `infra/grafana/dashboards/*.json` and schema drift verification against [market_trade.schema.json](schemas/market_trade.schema.json)
- **Unit & Integration Tests (28 tests, 85% coverage):** `pytest --cov=src` covering Pydantic contracts, DLQ routing & replay, OU-GBM simulator & Finnhub WS reconnects, Kafka publisher backpressure, Cassandra partition batching & cross-midnight async reads, PySpark transformations, tie-breaking, partition sinks & Prometheus listener, causal feature engineering, walk-forward ML training/CQR scoring, Odysseus statistical/sensitivity audit, Grafana Cloud sync, and FastAPI REST/WebSocket/ML/Audit endpoints
- **Infrastructure & OSS Governance:** `kubectl kustomize` rendering, multi-stage builds (`Dockerfile.app` with baked `artifacts/`, `Dockerfile.spark`, `Dockerfile.grafana` pinned to Infinity `3.7.1`), [LICENSE](LICENSE), [SECURITY.md](SECURITY.md), [CONTRIBUTING.md](CONTRIBUTING.md), and [PULL_REQUEST_TEMPLATE.md](.github/PULL_REQUEST_TEMPLATE.md)

---

## 🗺️ Roadmap

| Phase | Milestone | Status |
| :--- | :--- | :---: |
| **Phase 1 — Core Streaming Backbone** | Kafka KRaft, Pydantic v2 SHA-256 contracts + DLQ replay, PySpark `foreachPartition`, Cassandra TWCS (`((symbol, trade_date))`) | ✅ **Completed** |
| **Phase 2 — Quantitative ML & Odysseus Audit** | Shared causal features, `IsolationForest` vs. Z-Score & `Ridge` 5m volatility, MLflow tracking, Odysseus Mardia/KMO/VIF/PSI/CQR audit, 4 Grafana dashboards & 3-tab Web UI | ✅ **Completed** |
| **Phase 3 — P0/P1 Production Hardening** | Route-normalized Prometheus cardinality, Spark `maxOffsetsPerTrigger` + K8s PVC, Infinity `3.7.1` parity, OU-GBM simulator, online `CQR95` intervals, `write_relabel_configs` Grafana Cloud FinOps, OSS governance & 85% coverage | ✅ **Completed** |
| **Phase 4 — P2 Enterprise Scale-Out** | Cassandra historical retraining CLI (`train.py --source cassandra`), incremental online `river` Half-Space Trees, WebSocket rate limiting & K8s `NetworkPolicy`, Kafka Schema Registry | 🔜 **Planned** |

---

## 📋 Portfolio Standards & Launch Kit
- **Reusable Blueprint Across Projects:** [docs/portfolio_engineering_checklist.md](docs/portfolio_engineering_checklist.md)
- **GitHub & LinkedIn Launch Copy (ES / EN):** [docs/linkedin_github_launch_guide.md](docs/linkedin_github_launch_guide.md)

---

## 👨‍💻 Author & Contact

**Guillén Concepción** — *Senior Data Scientist & MLOps Engineer*  
Designing and deploying scalable, resilient, cloud-native AI and streaming data architectures from research to production.

- **LinkedIn:** [linkedin.com/in/guillen-concepcion-25266b127](https://www.linkedin.com/in/guillen-concepcion-25266b127)
- **GitHub:** [github.com/GuillenConcepcion](https://github.com/GuillenConcepcion)
- **Email:** [guillenconcepcion@gmail.com](mailto:guillenconcepcion@gmail.com)
