"""Unit tests for the FastAPI serving layer."""

from typing import Any

from fastapi.testclient import TestClient

from src.common.config import PipelineSettings
from src.serving.api import create_app


class _StubRepository:
    def connect(self) -> None:
        return None

    def close(self) -> None:
        return None

    def fetch_recent_trades(
        self, symbol: str, trade_date: str | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        return [{"symbol": symbol, "price": 228.5, "volume": 10.0}]

    async def fetch_recent_trades_async(
        self, symbol: str, trade_date: str | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        return self.fetch_recent_trades(symbol=symbol, trade_date=trade_date, limit=limit)

    def fetch_ohlcv_1m(
        self, symbol: str, trade_date: str | None = None, limit: int = 120
    ) -> list[dict[str, Any]]:
        return [
            {
                "symbol": symbol,
                "open_price": 228.0,
                "high_price": 229.0,
                "low_price": 227.5,
                "close_price": 228.8,
                "total_volume": 150.0,
                "vwap": 228.4,
                "trade_count": 12,
                "price_stddev": 0.45,
                "window_start": "2025-12-10T12:00:00+00:00",
            }
        ]

    async def fetch_ohlcv_1m_async(
        self, symbol: str, trade_date: str | None = None, limit: int = 120
    ) -> list[dict[str, Any]]:
        return self.fetch_ohlcv_1m(symbol=symbol, trade_date=trade_date, limit=limit)

    def fetch_anomalies(
        self, symbol: str, trade_date: str | None = None, limit: int = 50
    ) -> list[dict[str, Any]]:
        return [{"symbol": symbol, "z_score": 3.1, "severity": "MEDIUM"}]

    async def fetch_anomalies_async(
        self, symbol: str, trade_date: str | None = None, limit: int = 50
    ) -> list[dict[str, Any]]:
        return self.fetch_anomalies(symbol=symbol, trade_date=trade_date, limit=limit)


def test_serving_api_endpoints() -> None:
    settings = PipelineSettings(symbols_raw="AAPL,NVDA")
    app = create_app(settings=settings, repository=_StubRepository())  # type: ignore[arg-type]

    with TestClient(app) as client:
        health_resp = client.get("/health")
        assert health_resp.status_code == 200
        assert health_resp.json()["status"] == "ok"
        assert health_resp.json()["cassandra_connected"] is True

        symbols_resp = client.get("/api/v1/symbols")
        assert symbols_resp.status_code == 200
        assert symbols_resp.json()["symbols"] == ["AAPL", "NVDA"]

        ohlcv_resp = client.get("/api/v1/ohlcv/AAPL")
        assert ohlcv_resp.status_code == 200
        assert ohlcv_resp.json()["candles"][0]["vwap"] == 228.4

        summary_resp = client.get("/api/v1/market/summary")
        assert summary_resp.status_code == 200
        summary = summary_resp.json()
        assert len(summary) == 2
        assert summary[0]["recent_anomalies"] == 1

        metrics_resp = client.get("/metrics")
        assert metrics_resp.status_code == 200
        assert "market_serving_api_requests_total" in metrics_resp.text
        assert 'endpoint="/api/v1/ohlcv/{symbol}"' in metrics_resp.text
        assert 'endpoint="/api/v1/ohlcv/AAPL"' not in metrics_resp.text

        dashboard_resp = client.get("/dashboard")
        assert dashboard_resp.status_code == 200
        assert "text/html" in dashboard_resp.headers["content-type"]
        assert "Finnhub Quant & MLOps Platform" in dashboard_resp.text
        assert "/api/v1/ml/audit" in dashboard_resp.text

        with client.websocket_connect("/ws/market?symbol=AAPL") as ws:
            snap = ws.receive_json()
            assert snap["type"] == "snapshot"
            assert snap["symbol"] == "AAPL"
            assert len(snap["summary"]) == 2
            ws.send_json({"symbol": "NVDA", "limit": 20})
            snap2 = ws.receive_json()
            assert snap2["symbol"] == "NVDA"

        bench_resp = client.get("/api/v1/ml/benchmark")
        assert bench_resp.status_code == 200
        assert "anomaly_benchmark" in bench_resp.json()

        pred_resp = client.get("/api/v1/ml/predict/AAPL")
        assert pred_resp.status_code == 200
        latest_pred = pred_resp.json()["latest"]
        assert latest_pred["market_regime"] in {
            "LOW_VOL_CONSOLIDATION",
            "NORMAL_TRENDING",
            "HIGH_VOL_STRESS",
        }
        assert latest_pred["predicted_regime_5m"] in {
            "LOW_VOL_CONSOLIDATION",
            "NORMAL_TRENDING",
            "HIGH_VOL_STRESS",
        }
        assert latest_pred["cqr_low_5m"] <= latest_pred["predicted_volatility_5m"]
        assert latest_pred["predicted_volatility_5m"] <= latest_pred["cqr_high_5m"]

        ml_anom_resp = client.get("/api/v1/ml/anomalies/AAPL")
        assert ml_anom_resp.status_code == 200
        assert ml_anom_resp.json()["total_bars_scored"] == 1

        audit_resp = client.get("/api/v1/ml/audit")
        assert audit_resp.status_code == 200
        assert "multivariate_diagnostics" in audit_resp.json()

        vif_resp = client.get("/api/v1/ml/audit/vif")
        assert vif_resp.status_code == 200
        assert len(vif_resp.json()) > 0

        sens_resp = client.get("/api/v1/ml/audit/sensitivity")
        assert sens_resp.status_code == 200
        assert "conformal_cqr_sweep" in sens_resp.json()
