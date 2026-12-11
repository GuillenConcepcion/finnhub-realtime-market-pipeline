# OdysseusQuant — GitHub & LinkedIn Launch Pack

**Brand Name:** OdysseusQuant — *Real-Time Market Streaming & Conformal MLOps*  
**Technical Repository:** `finnhub-realtime-market-pipeline`  
**Author:** Guillén Concepción — Senior Data Scientist & MLOps Engineer

---

## 1. GitHub Repository Metadata

- **Suggested Description (About):**
  > OdysseusQuant: Production real-time financial market streaming (Kafka KRaft, PySpark, Cassandra TWCS), causal ML + Conformal Prediction (CQR95), Odysseus statistical/sensitivity audit, 3-tab Web Platform & hybrid Grafana Cloud observability.
- **Recommended Topics (Tags):**
  `data-engineering` `mlops` `kafka` `pyspark` `cassandra` `fastapi` `scikit-learn` `mlflow` `conformal-prediction` `grafana` `prometheus` `kubernetes` `quantitative-finance` `python`

### Pre-Push Checklist
- [x] `LICENSE` (MIT), `SECURITY.md`, `CONTRIBUTING.md`, `.github/PULL_REQUEST_TEMPLATE.md` added
- [x] `docs/images/odysseusquant_hero_banner.jpg` (`514 KB`), `docs/demo/finnhub_platform_demo.gif` (`~1.05 MB`), `docs/demo/finnhub_platform_demo.mp4` (`6.99 MB`), and 9 HD screenshots linked in `README.md`
- [x] Secrets verified excluded (`git check-ignore -v .env infra/prometheus/prometheus.cloud.yml`)
- [ ] Tip after `git push`: In GitHub's web README editor, you can optionally drag-and-drop `docs/demo/finnhub_platform_demo.mp4` directly to render a native inline GitHub `<video>` player.

---

## 2. LinkedIn Post Draft (Español)

> **¿Cómo llevar un pipeline de datos financieros en tiempo real a estándares de producción en Data Science & MLOps (sin sorpresas de costos en la nube)?**
>
> Acabo de publicar **OdysseusQuant — Real-Time Market Streaming & Conformal MLOps** (`finnhub-realtime-market-pipeline`), diseñada de extremo a extremo desde la ingesta de ticks hasta la inferencia cuantitativa con incertidumbre calibrada:
>
> 🔹 **Streaming Resiliente e Idempotente:** Finnhub WebSocket API (con simulador Ornstein-Uhlenbeck determinista para demos 24/7) → **Pydantic v2** con hash SHA-256 + Dead-Letter Queue (`dlq_replay`) → **Apache Kafka 3.8 (KRaft)** → **PySpark Structured Streaming** (`foreachPartition`, `maxOffsetsPerTrigger`) → **Apache Cassandra 4.1** con particionado diario `((symbol, trade_date))` y `TWCS`.  
> 🔹 **ML Cuantitativo sin Data Leakage:** Mismo módulo causal en training y serving (`src/features/`), **Isolation Forest vs. Z-Score** (`PR-AUC 0.9579 vs. 0.3896`) y **Ridge** para volatilidad realizada a 5 min reduciendo **QLIKE de `178.77` a `1.21`** con tracking en **MLflow** e **intervalos conformes CQR (94.38% de cobertura empírica)**.  
> 🔹 **Auditoría Estadística "Odysseus":** Validación formal con Mardia ($p=0$), KMO (`0.8046`), Mahalanobis, VIF (`Ridge` justificado por colinealidad `26.07` en rango), Box's M y curvas de sensibilidad PSI/KS/Wasserstein.  
> 🔹 **Observabilidad Híbrida & FinOps ($0):** Plataforma web en **FastAPI + WebSocket** (`/dashboard` en Canvas + Swagger `/docs`), **4 dashboards en Grafana 11.3** y telemetría híbrida por `remote_write` hacia **Grafana Cloud** protegida con `write_relabel_configs` y normalización de cardinalidad.  
> 🔹 **Calidad de Ingeniería:** `ruff`, `mypy`, `Kustomize Kubernetes (PVC + HPA)` y **28/28 tests automatizados (`85%` de cobertura)**.
>
> 🎥 Adjunto la imagen de portada / video de **OdysseusQuant** corriendo en vivo (velas OHLCV+VWAP, bandas `CQR95`, OpenAPI y los 4 dashboards en Grafana local + Cloud). (`docs/images/odysseusquant_hero_banner.jpg` · `docs/demo/finnhub_platform_demo.mp4`)
>
> 🔗 **Repositorio en GitHub:** https://github.com/GuillenConcepcion/finnhub-realtime-market-pipeline  
>
> #DataScience #MLOps #DataEngineering #ApacheKafka #PySpark #FastAPI #MachineLearning #QuantFinance #Grafana #Kubernetes

---

## 3. LinkedIn Post Draft (English)

> **Building OdysseusQuant — Real-Time Market Streaming, Conformal Volatility Forecasting & Hybrid Grafana Cloud MLOps**
>
> Excited to share **OdysseusQuant** (`finnhub-realtime-market-pipeline`), a production-grade architecture combining streaming data engineering, rigorous statistical auditing, and observable MLOps:
>
> - **Resilient Streaming Backbone:** Finnhub WebSocket (with deterministic mean-reverting OU-GBM fallback) → **Pydantic v2** + SHA-256 idempotency + DLQ replay → **Apache Kafka 3.8 (KRaft)** → **PySpark Structured Streaming** → **Apache Cassandra 4.1** (`TWCS`, date-bucketed keys, cross-midnight async reads).
> - **Leakage-Free Quantitative ML:** Single shared causal feature engine (`src/features/`), **Isolation Forest (`0.9579` PR-AUC vs. `0.3896` Z-Score)**, **Ridge 5m volatility forecasting (`1.21` QLIKE vs. `178.77` EWMA)**, **MLflow** tracking, and live **Conformal Prediction (CQR 95%)** uncertainty bands.
> - **Odysseus Statistical & Sensitivity Audit:** Formal validation across Mardia, KMO (`0.8046`), VIF, Box's M, Mahalanobis, adaptive PSI / KS / Wasserstein drift, and bootstrap confidence intervals.
> - **Observability & $0 FinOps Guardrails:** 3-tab HTML5/Canvas FastAPI Web Platform, 4 Grafana dashboards + alerts, Kubernetes (Kustomize + PVC + HPA), and Grafana Cloud `remote_write` with Prometheus cardinality relabeling.
> - **Engineering Hygiene:** `ruff`, `mypy`, and **28/28 pytest suite (`85%` coverage)**.
>
> 💻 **GitHub Repo & Architecture Diagrams (C4 + Sequence):** https://github.com/GuillenConcepcion/finnhub-realtime-market-pipeline
>
> #DataScience #MLOps #StreamingData #ApacheKafka #Spark #Cassandra #FastAPI #ConformalPrediction #Grafana #Kubernetes
