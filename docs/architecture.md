# OdysseusQuant — Architecture, C4 Model, Sequence Flows & ADRs

**Technical Repository:** `finnhub-realtime-market-pipeline`  
**Author:** Guillén Concepción — *Senior Data Scientist & MLOps Engineer*

---

## 1. Objectives, Business Value & Quantifiable Impact

### Project Objectives
1. **Sub-Second Streaming Integrity:** Guarantee schema-validated, idempotent market tick ingestion with Dead-Letter Queue (DLQ) recovery and micro-batch processing without losing events across UTC midnight partitions.
2. **Leakage-Free Quantitative ML:** Eliminate training-serving skew via shared causal feature engineering, replace brittle univariate Z-score alerts with multivariate anomaly scoring, and deliver calibrated 5-minute volatility intervals.
3. **Production Observability & FinOps Governance:** Provide unified local (Podman/Kubernetes) and hybrid Cloud telemetry (Prometheus + Grafana Cloud `remote_write`) strictly inside `$0` free-tier active-series quotas.

### Measured Impact Summary
- **Anomaly Detection Quality:** Multivariate `IsolationForest` improves out-of-time **PR-AUC from `0.3896` (Z-Score) to `0.9579`** and **F1 from `0.1724` to `0.8979`** (`360`-bar walk-forward benchmark).
- **Volatility Calibration:** `Ridge` regression cuts 5-minute **QLIKE loss from `178.7655` (EWMA persistence) to `1.2147`** (`RMSE 0.008364` vs `0.011350`) with **Conformal Prediction (CQR)** achieving **`94.38%` empirical out-of-time coverage** at a `95%` nominal target (`±148.2 bps` online half-width).
- **Operational Reliability & Cost:** **28/28 automated tests (`85%` coverage)**, `0` schema drift errors, deterministic `SHA-256` idempotency, bounded Spark Kafka replay (`maxOffsetsPerTrigger=5000`), and hybrid Grafana Cloud ingestion guarded by `write_relabel_configs`.

---

## 2. C4 Architecture Model

### C4 Level 1 — System Context Diagram

```mermaid
flowchart TB
    QUANT["Trader / Quant Analyst / Portfolio Reviewer<br/>[Person]<br/>Inspects live market candles, anomalies & Odysseus stats"]
    OPS["SRE / MLOps Engineer<br/>[Person]<br/>Monitors SLIs, drift alerts, DLQ & K8s capacity"]

    SYS["OdysseusQuant<br/>[Software System: finnhub-realtime-market-pipeline]<br/>Real-time streaming, ML volatility/CQR inference & statistical audit"]

    FINNHUB["Finnhub WebSocket API<br/>[External System]<br/>Live equity & crypto trades (wss://ws.finnhub.io)"]
    GCLOUD["Grafana Cloud Hosted Metrics<br/>[External SaaS]<br/>Hybrid Prometheus remote_write SLIs (Free Tier 10k series)"]

    QUANT -->|Views 3-tab Web UI & Grafana| SYS
    OPS -->|Monitors alerts, Prometheus & K8s| SYS
    FINNHUB -->|Pushes raw JSON trades| SYS
    SYS -->|Streams relabeled SLIs via remote_write| GCLOUD
```

### C4 Level 2 — Container Diagram

```mermaid
flowchart TB
    subgraph EXT["External Sources & Cloud"]
        FH["Finnhub WS / OU-GBM Simulator"]
        GC["Grafana Cloud (:443 remote_write)"]
    end

    subgraph STREAM["Streaming & Storage Tier (Podman / Kubernetes)"]
        PROD["Python 3.12 Producer Container<br/>[Container: aiohttp/websockets + Pydantic v2]<br/>Validates ticks, SHA-256 trade_id, metrics :8000"]
        KFK["Apache Kafka 3.8 KRaft<br/>[Container: Event Broker]<br/>Topics: market.trades.raw, .dlq, .candles.1m"]
        SPK["PySpark 3.5 Structured Streaming<br/>[Container: OpenJDK 17 + Spark]<br/>1m OHLCV+VWAP, watermark 10s, maxOffsets=5000, :8001"]
        CASS["Apache Cassandra 4.1<br/>[Container: NoSQL Time-Series DB]<br/>TWCS tables partitioned by (symbol, trade_date)"]
    end

    subgraph ML["Offline Research & Governance"]
        MLF["MLflow Tracking (sqlite:///mlflow.db)<br/>+ joblib Bundle & Odysseus JSON Artifacts"]
    end

    subgraph SERVING["Serving & Observability Tier"]
        API["FastAPI Async API + Web UI (:8080)<br/>[Container: Uvicorn + scikit-learn + scipy]<br/>REST, /ws/market, /dashboard, /api/v1/ml/* & /metrics"]
        PROM["Prometheus v2.55 (:9090)<br/>[Container: Time-Series Scraper]<br/>Scrapes :8000, :8001, :8080 + write_relabel_configs"]
        GRAF["Grafana 11.3 (:3000)<br/>[Container: Infinity 3.7.1 + 4 Dashboards]<br/>SLIs, Market Analytics, ML Models & Odysseus Audit"]
    end

    FH -->|Ticks| PROD
    PROD -->|market.trades.raw & .dlq| KFK
    KFK -->|ReadStream| SPK
    SPK -->|UNLOGGED Partition Batches| CASS
    SPK -->|market.candles.1m| KFK
    MLF -->|Pre-bundled artifacts/| API
    CASS -->|Async cross-midnight reads| API
    API -->|HTTP JSON Infinity| GRAF
    PROD & SPK & API -->|Scrape /metrics| PROM
    PROM -->|Local PromQL| GRAF
    PROM -->|Filtered remote_write| GC
```

### C4 Level 3 — Component Diagram (Serving, ML & Feature Consistency)

```mermaid
flowchart LR
    subgraph SHARED["Shared Causal Feature Module"]
        FE["src/features/engineering.py<br/>compute_bar_features()<br/>(log_ret, range_pct, vwap_dev, vol_5m/15m, rsi_14)"]
    end

    subgraph OFFLINE["Offline Training & Odysseus Audit"]
        TR["src/ml/train.py<br/>TimeSeriesSplit CV, IsolationForest,<br/>Ridge & OOF CQR95 calibration"]
        OD["src/ml/statistical_audit.py<br/>Mardia, KMO, Bartlett, VIF, Box M,<br/>Mahalanobis, PSI/KS/W1 & CQR sweeps"]
        ART["artifacts/<br/>market_ml_bundle.joblib +<br/>odysseus_statistical_audit.json"]
        FE --> TR --> ART
        FE --> OD --> ART
    end

    subgraph FASTAPI["FastAPI Process (src/serving/api.py)"]
        LIFE["Lifespan Loader + Route Label<br/>Prometheus Middleware"]
        SCORE["src/ml/models.py<br/>score_bar_dataframe()<br/>Anomaly + Ridge + CQR95 + Drivers"]
        CACHE["TTL Summary Cache (1.5s)<br/>+ Async Cassandra Repo"]
        WS["/ws/market Push &<br/>3-Tab Canvas UI (/dashboard)"]
        ART --> LIFE
        FE --> SCORE
        LIFE --> SCORE
        CACHE --> SCORE
        SCORE --> WS
    end
```

---

## 3. End-to-End Technology Stack Flowchart

```mermaid
flowchart TB
    subgraph SRC["1. Data Ingestion & Contracts"]
        WS["Finnhub WebSocket API (wss://ws.finnhub.io)"]
        SIM["Mean-Reverting OU-GBM Simulator (seed, ANOMALY_BURST)"]
        PYD["Python 3.12 Async Producer + Pydantic v2 (SHA-256 trade_id)"]
        WS --> PYD
        SIM --> PYD
    end

    subgraph BROKER["2. Event Streaming Backbone (Apache Kafka 3.8 KRaft)"]
        RAW["Topic: market.trades.raw (3 partitions, Snappy, acks=all)"]
        DLQ["Topic: market.trades.dlq + dlq_replay.py CLI"]
        BARS["Topic: market.candles.1m"]
    end

    subgraph PROC["3. Stream Processing & Storage"]
        SPARK["PySpark 3.5 Structured Streaming<br/>(Watermark 10s, trade_id tie-break, foreachPartition)"]
        CASS["Apache Cassandra 4.1<br/>(TWCS, Date-Bucketed Partitions, Async Reads)"]
        SPARK --> CASS
    end

    subgraph QUANT["4. Quantitative ML, Odysseus Audit & MLflow"]
        FEAT["Causal Feature Engine (src/features/engineering.py)"]
        AUDIT["Odysseus Audit (Mardia, Mahalanobis, VIF, KMO, Box M, PSI, CQR)"]
        TRAIN["Walk-Forward CV (Isolation Forest + Ridge + CQR95)"]
        MLFLOW["MLflow Tracking (sqlite:///mlflow.db) + Pre-bundled Artifacts"]
        FEAT --> AUDIT
        FEAT --> TRAIN --> MLFLOW
    end

    subgraph SERVE["5. Serving, Dashboards & Hybrid Observability"]
        API["FastAPI Serving :8080 (REST + /ws/market + /api/v1/ml/* + /audit*)"]
        UI["3-Tab HTML5/Canvas Platform (/dashboard)"]
        PROM["Prometheus :9090 (Scrape + Route-Normalized Metrics)"]
        GRAF["Grafana 11.3 :3000 (Infinity 3.7.1, 4 Dashboards + 4 Alert Rules)"]
        GCLOUD["Grafana Cloud (remote_write + write_relabel_configs)"]
        API --> UI
        API --> GRAF
        PROM --> GRAF
        PROM --> GCLOUD
    end

    subgraph PLATFORM["6. Packaging, Containers & CI/CD"]
        UV["uv + Ruff + Mypy + Pytest (28 tests, 85% coverage)"]
        POD["Podman Compose + Kustomize K8s (PVC + HPA) + GitHub Actions"]
    end

    PYD -->|Valid MarketTradeEvent| RAW
    PYD -->|Contract Errors| DLQ
    DLQ -->|Validated Replay| RAW
    RAW --> SPARK
    SPARK --> BARS
    CASS --> API
    MLFLOW --> API
    FEAT --> API
    PYD -->|Metrics :8000| PROM
    SPARK -->|Metrics :8001| PROM
    API -->|Metrics :8080| PROM
    UV --> POD
```

---

## 4. Real-Time Tick Ingestion & ML CQR Serving Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    participant Feed as Finnhub WS / OU-GBM Simulator
    participant Prod as Python Producer (:8000)
    participant Kafka as Kafka KRaft (.raw / .dlq)
    participant Spark as PySpark Streaming (:8001)
    participant Cass as Cassandra 4.1 (TWCS)
    participant API as FastAPI + ML Bundle (:8080)
    participant Client as Web UI / Grafana (:3000 & Cloud)

    Feed->>Prod: Raw tick JSON {s, p, v, t, c}
    Prod->>Prod: Pydantic v2 validation + SHA-256 trade_id
    alt Invalid Payload
        Prod->>Kafka: Publish to market.trades.dlq
    else Valid MarketTradeEvent
        Prod->>Kafka: Idempotent publish (acks=all, key=symbol)
    end

    Kafka->>Spark: Read microbatch (maxOffsetsPerTrigger=5000)
    Spark->>Spark: 1m OHLCV+VWAP (trade_id tie-break) + Z-score anomalies
    Spark->>Cass: foreachPartition UNLOGGED batch ((symbol, trade_date))
    Spark->>Kafka: Emit updated 1m bars to market.candles.1m

    Client->>API: Connect /ws/market or GET /api/v1/ml/predict/{symbol}
    API->>Cass: Concurrent execute_async across [today, yesterday]
    Cass-->>API: Chronological 1m OHLCV+VWAP bars
    API->>API: compute_bar_features() + IsolationForest + Ridge + CQR95
    API-->>Client: JSON {predicted_vol_bps, cqr_low_5m, cqr_high_5m, regime, drivers}

    Prod-->>Client: Metrics scraped by Prometheus -> local Grafana & Cloud remote_write
```

---

## 5. Architecture Decision Records (ADRs)

### ADR-001: Apache Kafka in KRaft Mode
- **Decision:** Deploy Apache Kafka 3.8 using KRaft consensus (`KAFKA_PROCESS_ROLES=broker,controller`) instead of ZooKeeper ensembles.
- **Rationale:** Simplifies Kubernetes StatefulSet topology, eliminates split-brain ZooKeeper maintenance, and accelerates broker metadata recovery.

### ADR-002: Cassandra Date-Bucketed Partition Keys & TWCS
- **Decision:** Model all tables with composite partition keys `((symbol, trade_date), ...)` and `TimeWindowCompactionStrategy` (`compaction_window_unit: DAYS`, `compaction_window_size: 1`) paired with explicit `default_time_to_live`.
- **Rationale:** Bounds partition size deterministically on high-throughput tick streams and isolates SSTables per day so TTL drops expire whole SSTables without tombstone scans.

### ADR-003: Idempotent Ingestion & Partition-Scoped Unlogged Batches
- **Decision:** Generate a deterministic 32-char SHA-256 `trade_id` from `(symbol, timestamp_ms, price, volume, conditions)` at ingestion, tie-break equal-timestamp Spark `open`/`close` aggregations by `trade_id`, and scope Cassandra `UNLOGGED` batches by `(symbol, trade_date)`.
- **Rationale:** Ensures Spark micro-batch retries converge to effective exactly-once state in Cassandra with zero coordinator cross-partition overhead.

### ADR-004: FastAPI Serving Layer, 4 Grafana Dashboards & 3-Tab Web Platform
- **Decision:** Expose Cassandra tables, ML predictions, and Odysseus diagnostics via async FastAPI (`/api/v1/*`, `/ws/market`, `/dashboard`) consumed by Grafana's `yesoreyeram-infinity-datasource` (pinned to `3.7.1` for Grafana `11.3.0` compatibility) alongside 4 provisioned dashboards and 4 alerting rules.
- **Rationale:** Avoids brittle Cassandra Grafana plugins, separates Equity vs Crypto scales, and eliminates `react/jsx-runtime` SystemJS plugin crashes in Grafana 11.3.

### ADR-005: Deterministic Mean-Reverting Off-Hours Simulator (`INGESTION_MODE=auto`)
- **Decision:** Fall back automatically to a deterministic Geometric Brownian Motion simulator with weak Ornstein-Uhlenbeck anchor pull (`0.002 * log(anchor / current)`) and `ANOMALY_BURST` jumps when `FINNHUB_API_KEY` is unset.
- **Rationale:** Enables reproducible CI tests and multi-hour live portfolio demos without unbounded random-walk price drift.

### ADR-006: Deterministic Offline Container Pre-Bundling
- **Decision:** Pre-bundle Spark Kafka JARs in `/opt/spark-jars` (`Dockerfile.spark`), pin Infinity `3.7.1` (`Dockerfile.grafana`), bake `artifacts/` into `Dockerfile.app`, and back Spark K8s checkpoints with `spark-checkpoints-pvc`.
- **Rationale:** Eliminates cold-start runtime downloads, avoids rebuilding ML bundles during Kubernetes `10s` `readinessProbe`, and preserves stream offsets across pod restarts.

### ADR-007: Quantitative ML & Odysseus Statistical Governance
- **Decision:** Standardize EDA, inferential testing, drift checks, and sensitivity sweeps under `OdysseusParams` (`src/ml/statistical_audit.py`), and propagate walk-forward out-of-fold CQR intervals (`cqr_margin_95`) into `MarketMLBundle`.
- **Rationale:** Mardia ($p=0.0$), Box's M ($p=0.0119$), and `range_pct` VIF ($26.068$) empirically justify multivariate Isolation Forest, Ridge regularization, and distribution-free Conformal Prediction (`94.38%` empirical coverage).

### ADR-008: Hybrid Grafana Cloud Observability & FinOps Cardinality Governance
- **Decision:** Normalize FastAPI Prometheus `endpoint` labels via `route.path` templates, provide `scripts/sync_grafana_cloud.py` to remap dashboard UIDs automatically, and apply `write_relabel_configs` keeping only `(up|finnhub_.*|market_.*|spark_.*|ml_.*)`.
- **Rationale:** Prevents 404/symbol cardinality explosions and keeps hybrid Grafana Cloud streaming comfortably under the `10,000` active series Free Forever cap at `$0`.
