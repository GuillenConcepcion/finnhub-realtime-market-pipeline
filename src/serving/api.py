"""FastAPI serving and observability API for Cassandra-backed market analytics."""

import asyncio
import json
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import structlog
from fastapi import (
    Depends,
    FastAPI,
    HTTPException,
    Query,
    Request,
    Response,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.encoders import jsonable_encoder
from fastapi.responses import HTMLResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel

from src.common.config import PipelineSettings, get_settings
from src.common.logging import configure_logging
from src.features.engineering import compute_bar_features
from src.ml.models import MarketMLBundle, load_or_build_bundle, score_bar_dataframe
from src.processing.cassandra_repository import CassandraRepository
from src.serving.dashboard_ui import DASHBOARD_HTML

logger = structlog.get_logger(__name__)

API_REQUESTS_TOTAL = Counter(
    "market_serving_api_requests_total",
    "Total HTTP requests served by the market data API.",
    labelnames=("endpoint", "status_code"),
)

API_REQUEST_DURATION_SECONDS = Histogram(
    "market_serving_api_request_duration_seconds",
    "Latency of market serving API endpoints.",
    labelnames=("endpoint",),
)

ML_INFERENCE_DURATION_SECONDS = Histogram(
    "ml_inference_duration_seconds",
    "Latency of online ML feature computation and scoring.",
    labelnames=("symbol",),
)

ML_PREDICTED_VOLATILITY = Gauge(
    "ml_predicted_volatility_5m",
    "Predicted 5-minute forward return volatility from the ML model.",
    labelnames=("symbol",),
)

ML_ANOMALY_SCORE = Gauge(
    "ml_anomaly_score",
    "Latest Isolation Forest multivariate anomaly score (higher = more anomalous).",
    labelnames=("symbol",),
)

ML_FEATURE_DRIFT_SCORE = Gauge(
    "ml_feature_psi_drift",
    "Mean standardized feature drift magnitude relative to ML training baseline.",
    labelnames=("symbol",),
)

ML_ANOMALY_BENCHMARK_PR_AUC = Gauge(
    "ml_anomaly_benchmark_pr_auc",
    "Offline benchmark PR-AUC comparing Z-Score baseline vs Isolation Forest.",
    labelnames=("detector",),
)

ML_VOLATILITY_BENCHMARK_RMSE = Gauge(
    "ml_volatility_benchmark_rmse",
    "Offline walk-forward RMSE comparing persistence baseline vs ML volatility model.",
    labelnames=("model",),
)


class HealthResponse(BaseModel):
    """Service readiness payload."""

    status: str
    cassandra_connected: bool
    configured_symbols: list[str]
    timestamp_utc: str


def get_repository(request: Request) -> CassandraRepository:
    """Resolve the active CassandraRepository stored on application state."""
    repo: CassandraRepository | None = getattr(request.app.state, "repo", None)
    if repo is None:
        raise HTTPException(status_code=503, detail="Cassandra repository is not initialized.")
    return repo


async def _build_symbol_summary(
    repo: CassandraRepository,
    symbol: str,
    trade_date: str | None,
) -> dict[str, Any]:
    candles, anomalies = await asyncio.gather(
        repo.fetch_ohlcv_1m_async(symbol=symbol, trade_date=trade_date, limit=1),
        repo.fetch_anomalies_async(symbol=symbol, trade_date=trade_date, limit=10),
    )
    latest = candles[0] if candles else {}
    return {
        "symbol": symbol,
        "close_price": latest.get("close_price"),
        "vwap": latest.get("vwap"),
        "total_volume": latest.get("total_volume"),
        "trade_count": latest.get("trade_count"),
        "price_stddev": latest.get("price_stddev"),
        "recent_anomalies": len(anomalies),
        "window_start": latest.get("window_start"),
    }


async def _compute_market_summary(
    repo: CassandraRepository,
    symbols: list[str],
    trade_date: str | None,
    cache: dict[str, tuple[float, list[dict[str, Any]]]],
    ttl_seconds: float = 1.5,
) -> list[dict[str, Any]]:
    cache_key = trade_date or "__latest__"
    now = time.monotonic()
    cached = cache.get(cache_key)
    if cached is not None and (now - cached[0]) < ttl_seconds:
        return cached[1]

    summary = list(
        await asyncio.gather(*[_build_symbol_summary(repo, sym, trade_date) for sym in symbols])
    )
    cache[cache_key] = (now, summary)
    return summary


def get_ml_bundle(request: Request) -> MarketMLBundle:
    """Resolve the active MarketMLBundle stored on application state."""
    bundle: MarketMLBundle | None = getattr(request.app.state, "ml_bundle", None)
    if bundle is None:
        raise HTTPException(status_code=503, detail="ML bundle is not initialized.")
    return bundle


def _publish_benchmark_metrics(bundle: MarketMLBundle) -> None:
    report = bundle.benchmark_report
    anom = report.get("anomaly_benchmark", {})
    vol = report.get("volatility_forecasting", {})
    if "zscore_baseline" in anom:
        ML_ANOMALY_BENCHMARK_PR_AUC.labels(detector="zscore").set(
            float(anom["zscore_baseline"].get("pr_auc", 0.0))
        )
    if "isolation_forest" in anom:
        ML_ANOMALY_BENCHMARK_PR_AUC.labels(detector="isolation_forest").set(
            float(anom["isolation_forest"].get("pr_auc", 0.0))
        )
    if "baseline_ewma_persistence" in vol:
        ML_VOLATILITY_BENCHMARK_RMSE.labels(model="baseline_ewma").set(
            float(vol["baseline_ewma_persistence"].get("rmse", 0.0))
        )
    if "ml_model" in vol:
        ML_VOLATILITY_BENCHMARK_RMSE.labels(model="ml_model").set(
            float(vol["ml_model"].get("rmse", 0.0))
        )


def _score_candles_payload(
    bundle: MarketMLBundle,
    symbol: str,
    candles: list[dict[str, Any]],
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    if not candles:
        return None, []
    t0 = time.perf_counter()
    featurized = compute_bar_features(candles)
    scored = score_bar_dataframe(bundle, featurized)
    elapsed = time.perf_counter() - t0
    ML_INFERENCE_DURATION_SECONDS.labels(symbol=symbol).observe(elapsed)
    if not scored:
        return None, []
    latest = scored[-1]
    ML_PREDICTED_VOLATILITY.labels(symbol=symbol).set(float(latest["predicted_volatility_5m"]))
    ML_ANOMALY_SCORE.labels(symbol=symbol).set(float(latest["ml_anomaly_score"]))
    drivers = latest.get("top_drivers", [])
    if drivers:
        mean_abs_z = sum(abs(float(d["z_contribution"])) for d in drivers) / len(drivers)
        ML_FEATURE_DRIFT_SCORE.labels(symbol=symbol).set(round(mean_abs_z, 4))
    return latest, list(reversed(scored))


def _load_or_build_odysseus_audit(symbols: list[str]) -> dict[str, Any]:
    for candidate in (
        Path("artifacts/odysseus_statistical_audit.json"),
        Path("/tmp/odysseus_statistical_audit.json"),
    ):
        if candidate.exists():
            try:
                loaded: dict[str, Any] = json.loads(candidate.read_text(encoding="utf-8"))
                return loaded
            except Exception as exc:
                logger.warning("odysseus_audit_load_failed", path=str(candidate), error=str(exc))

    from src.ml.statistical_audit import run_full_odysseus_audit

    return run_full_odysseus_audit(
        symbols=symbols,
        minutes=120,
        output_json=Path("/tmp/odysseus_statistical_audit.json"),
    )


def create_app(
    settings: PipelineSettings | None = None,
    repository: CassandraRepository | None = None,
    ml_bundle: MarketMLBundle | None = None,
    odysseus_audit: dict[str, Any] | None = None,
) -> FastAPI:
    """Create and configure the FastAPI serving application."""
    cfg = settings or get_settings()
    configure_logging(level=cfg.log_level, log_format=cfg.log_format)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        repo = repository or CassandraRepository(
            hosts=cfg.cassandra_hosts,
            port=cfg.cassandra_port,
            keyspace=cfg.cassandra_keyspace,
        )
        try:
            repo.connect()
        except Exception as exc:
            logger.warning("cassandra_initial_connect_deferred", error=str(exc))
        app.state.repo = repo
        app.state.settings = cfg
        app.state.summary_cache = {}
        active_bundle = ml_bundle or load_or_build_bundle(cfg.symbols)
        _publish_benchmark_metrics(active_bundle)
        app.state.ml_bundle = active_bundle
        app.state.odysseus_audit = odysseus_audit or _load_or_build_odysseus_audit(cfg.symbols)
        yield
        if repository is None:
            repo.close()

    app = FastAPI(
        title="Finnhub Real-Time Market Data Serving API",
        description="Low-latency REST & Grafana serving layer backed by Apache Cassandra.",
        version="1.0.0",
        lifespan=lifespan,
    )

    @app.middleware("http")
    async def instrument_requests(request: Request, call_next: Any) -> Response:
        start = time.perf_counter()
        response: Response = await call_next(request)
        elapsed = time.perf_counter() - start
        route = request.scope.get("route")
        endpoint = str(getattr(route, "path", None) or "unmatched")
        API_REQUESTS_TOTAL.labels(endpoint=endpoint, status_code=str(response.status_code)).inc()
        API_REQUEST_DURATION_SECONDS.labels(endpoint=endpoint).observe(elapsed)
        return response

    @app.get("/health", response_model=HealthResponse, tags=["Observability"])
    def health(request: Request) -> HealthResponse:
        repo: CassandraRepository | None = getattr(request.app.state, "repo", None)
        connected = False
        if repo is not None:
            try:
                repo.connect()
                connected = True
            except Exception:
                connected = False
        return HealthResponse(
            status="ok" if connected else "degraded",
            cassandra_connected=connected,
            configured_symbols=cfg.symbols,
            timestamp_utc=datetime.now(tz=UTC).isoformat(),
        )

    @app.get("/metrics", tags=["Observability"])
    def metrics() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/dashboard", response_class=HTMLResponse, tags=["Observability"])
    def interactive_dashboard() -> HTMLResponse:
        """Serve the lightweight interactive real-time market analytics terminal."""
        return HTMLResponse(content=DASHBOARD_HTML)

    @app.get("/api/v1/symbols", tags=["Market Data"])
    def list_symbols() -> dict[str, list[str]]:
        return {"symbols": cfg.symbols}

    @app.get("/api/v1/trades/{symbol}", tags=["Market Data"])
    async def get_trades(
        symbol: str,
        trade_date: str | None = Query(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
        limit: int = Query(default=100, ge=1, le=1000),
        repo: CassandraRepository = Depends(get_repository),
    ) -> dict[str, Any]:
        rows = await repo.fetch_recent_trades_async(
            symbol=symbol, trade_date=trade_date, limit=limit
        )
        return {"symbol": symbol, "count": len(rows), "trades": rows}

    @app.get("/api/v1/ohlcv/{symbol}", tags=["Market Data"])
    async def get_ohlcv(
        symbol: str,
        trade_date: str | None = Query(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
        limit: int = Query(default=120, ge=1, le=1440),
        repo: CassandraRepository = Depends(get_repository),
    ) -> dict[str, Any]:
        rows = await repo.fetch_ohlcv_1m_async(symbol=symbol, trade_date=trade_date, limit=limit)
        return {"symbol": symbol, "count": len(rows), "candles": rows}

    @app.get("/api/v1/anomalies/{symbol}", tags=["Market Data"])
    async def get_anomalies(
        symbol: str,
        trade_date: str | None = Query(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
        limit: int = Query(default=50, ge=1, le=500),
        repo: CassandraRepository = Depends(get_repository),
    ) -> dict[str, Any]:
        rows = await repo.fetch_anomalies_async(symbol=symbol, trade_date=trade_date, limit=limit)
        return {"symbol": symbol, "count": len(rows), "anomalies": rows}

    @app.get("/api/v1/market/summary", tags=["Market Data"])
    async def get_market_summary(
        request: Request,
        trade_date: str | None = Query(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
        repo: CassandraRepository = Depends(get_repository),
    ) -> list[dict[str, Any]]:
        cache: dict[str, tuple[float, list[dict[str, Any]]]] = getattr(
            request.app.state, "summary_cache", {}
        )
        return await _compute_market_summary(
            repo=repo,
            symbols=cfg.symbols,
            trade_date=trade_date,
            cache=cache,
        )

    @app.get("/api/v1/ml/benchmark", tags=["Machine Learning"])
    def get_ml_benchmark(bundle: MarketMLBundle = Depends(get_ml_bundle)) -> dict[str, Any]:
        """Return walk-forward ML benchmark metrics (Z-Score vs Isolation Forest & Volatility)."""
        return {
            "model_version": bundle.model_version,
            "volatility_model": bundle.volatility_model_name,
            **bundle.benchmark_report,
        }

    @app.get("/api/v1/ml/predict/{symbol}", tags=["Machine Learning"])
    async def predict_market_ml(
        symbol: str,
        trade_date: str | None = Query(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
        limit: int = Query(default=60, ge=1, le=300),
        repo: CassandraRepository = Depends(get_repository),
        bundle: MarketMLBundle = Depends(get_ml_bundle),
    ) -> dict[str, Any]:
        """Score latest 1m bars for volatility forecast, regime, and multivariate anomaly score."""
        candles = await repo.fetch_ohlcv_1m_async(symbol=symbol, trade_date=trade_date, limit=limit)
        latest, history = _score_candles_payload(bundle, symbol, candles)
        return {
            "symbol": symbol,
            "count": len(history),
            "latest": latest,
            "history": history,
        }

    @app.get("/api/v1/ml/anomalies/{symbol}", tags=["Machine Learning"])
    async def get_ml_anomalies(
        symbol: str,
        trade_date: str | None = Query(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
        limit: int = Query(default=60, ge=1, le=300),
        repo: CassandraRepository = Depends(get_repository),
        bundle: MarketMLBundle = Depends(get_ml_bundle),
    ) -> dict[str, Any]:
        """Return bars flagged by Isolation Forest alongside Z-score baseline and top drivers."""
        candles = await repo.fetch_ohlcv_1m_async(symbol=symbol, trade_date=trade_date, limit=limit)
        _, history = _score_candles_payload(bundle, symbol, candles)
        flagged = [row for row in history if row["is_ml_anomaly"]]
        return {
            "symbol": symbol,
            "total_bars_scored": len(history),
            "ml_anomalies_count": len(flagged),
            "anomalies": flagged,
        }

    @app.get("/api/v1/ml/audit", tags=["Machine Learning"])
    def get_odysseus_audit(request: Request) -> dict[str, Any]:
        """Return Odysseus EDA, descriptive, inferential, multivariate & sensitivity audit."""
        audit: dict[str, Any] | None = getattr(request.app.state, "odysseus_audit", None)
        if audit is None:
            raise HTTPException(status_code=503, detail="Odysseus audit is not initialized.")
        return audit

    @app.get("/api/v1/ml/audit/vif", tags=["Machine Learning"])
    def get_odysseus_vif(request: Request) -> list[dict[str, Any]]:
        """Return per-feature Variance Inflation Factor rows for Grafana Infinity."""
        audit: dict[str, Any] | None = getattr(request.app.state, "odysseus_audit", None)
        if audit is None:
            raise HTTPException(status_code=503, detail="Odysseus audit is not initialized.")
        vif_map = audit.get("multivariate_diagnostics", {}).get("collinearity", {}).get("vif", {})
        return [{"feature": str(k), "vif": float(v)} for k, v in vif_map.items()]

    @app.get("/api/v1/ml/audit/sensitivity", tags=["Machine Learning"])
    def get_odysseus_sensitivity(request: Request) -> dict[str, Any]:
        """Return Odysseus sensitivity sweeps (Z-Score, IForest, Mahalanobis, PSI, CQR)."""
        audit: dict[str, Any] | None = getattr(request.app.state, "odysseus_audit", None)
        if audit is None:
            raise HTTPException(status_code=503, detail="Odysseus audit is not initialized.")
        sens: dict[str, Any] = audit.get("sensitivity_analysis", {})
        return sens

    @app.websocket("/ws/market")
    async def market_stream_ws(
        websocket: WebSocket,
        symbol: str | None = None,
        limit: int = 45,
        interval_sec: float = 2.0,
    ) -> None:
        """Push live Cassandra market snapshots and selected symbol bars over WebSocket."""
        await websocket.accept()
        active_symbol = symbol if symbol in cfg.symbols else cfg.symbols[0]
        active_limit = max(5, min(limit, 240))
        active_interval = max(0.5, min(interval_sec, 30.0))

        repo: CassandraRepository | None = getattr(websocket.app.state, "repo", None)
        cache: dict[str, tuple[float, list[dict[str, Any]]]] = getattr(
            websocket.app.state, "summary_cache", {}
        )
        bundle: MarketMLBundle | None = getattr(websocket.app.state, "ml_bundle", None)
        if repo is None:
            await websocket.close(code=1013, reason="Repository unavailable")
            return

        try:
            while True:
                summary, candles, anomalies, trades = await asyncio.gather(
                    _compute_market_summary(repo, cfg.symbols, None, cache),
                    repo.fetch_ohlcv_1m_async(active_symbol, None, active_limit),
                    repo.fetch_anomalies_async(active_symbol, None, 20),
                    repo.fetch_recent_trades_async(active_symbol, None, 20),
                )
                ml_latest = None
                if bundle is not None and candles:
                    ml_latest, _ = _score_candles_payload(bundle, active_symbol, candles)
                payload = jsonable_encoder(
                    {
                        "type": "snapshot",
                        "symbol": active_symbol,
                        "cassandra_connected": True,
                        "summary": summary,
                        "candles": candles,
                        "anomalies": anomalies,
                        "trades": trades,
                        "ml_latest": ml_latest,
                        "timestamp_utc": datetime.now(tz=UTC).isoformat(),
                    }
                )
                await websocket.send_json(payload)

                try:
                    msg = await asyncio.wait_for(websocket.receive_json(), timeout=active_interval)
                    if isinstance(msg, dict):
                        req_sym = msg.get("symbol")
                        if isinstance(req_sym, str) and req_sym in cfg.symbols:
                            active_symbol = req_sym
                        req_lim = msg.get("limit")
                        if isinstance(req_lim, int):
                            active_limit = max(5, min(req_lim, 240))
                except TimeoutError:
                    continue
        except WebSocketDisconnect:
            return

    return app


app = create_app()
