"""Automated end-to-end live demonstration for the Finnhub streaming pipeline.

Verifies health across FastAPI, Cassandra, Prometheus, Producer, and Grafana,
displays live throughput SLIs, 1-minute OHLCV + VWAP bars, and Z-score
anomalies, and prints clickable URLs for all interactive dashboards.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
import time
from typing import Any

import httpx


def _resolve_default_host() -> str:
    """Resolve the reachable host IP for local Docker or Podman WSL2 stacks."""
    env_host = os.environ.get("DEMO_HOST")
    if env_host:
        return env_host

    for candidate in ("127.0.0.1", "localhost"):
        try:
            resp = httpx.get(f"http://{candidate}:8080/health", timeout=1.5)
            if resp.status_code == 200:
                return candidate
        except httpx.HTTPError:
            pass

    try:
        out = subprocess.check_output(
            ["podman", "machine", "ssh", "ip -4 -o addr show eth0"],
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=12,
        )
        match = re.search(r"inet\s+(\d+\.\d+\.\d+\.\d+)/", out)
        if match:
            return match.group(1)
    except (OSError, subprocess.SubprocessError):
        pass

    return "127.0.0.1"


def _parse_prometheus_metrics(raw_text: str) -> tuple[dict[str, float], float, float]:
    """Extract per-symbol ingested totals, DLQ count, and Kafka errors."""
    ingested: dict[str, float] = {}
    dlq_total = 0.0
    kafka_errors = 0.0

    for line in raw_text.splitlines():
        if line.startswith("#") or not line.strip():
            continue
        if line.startswith("finnhub_trades_ingested_total{"):
            sym_match = re.search(r'symbol="([^"]+)"', line)
            val_match = re.search(r"\s+([0-9.eE+-]+)$", line)
            if sym_match and val_match:
                ingested[sym_match.group(1)] = float(val_match.group(1))
        elif line.startswith("finnhub_dlq_events_total"):
            val_match = re.search(r"\s+([0-9.eE+-]+)$", line)
            if val_match:
                dlq_total += float(val_match.group(1))
        elif line.startswith("finnhub_kafka_delivery_errors_total"):
            val_match = re.search(r"\s+([0-9.eE+-]+)$", line)
            if val_match:
                kafka_errors += float(val_match.group(1))

    return ingested, dlq_total, kafka_errors


def _print_header(title: str) -> None:
    bar = "=" * 78
    print(f"\n{bar}\n  {title}\n{bar}")


def run_demo_iteration(host: str, symbol: str) -> bool:
    """Execute one complete end-to-end pipeline verification and demo snapshot."""
    api_base = f"http://{host}:8080"
    prom_base = f"http://{host}:9090"
    prod_base = f"http://{host}:8000"
    graf_base = f"http://{host}:3000"

    _print_header(f"FINNHUB REAL-TIME MARKET PIPELINE — LIVE DEMO ({host})")

    with httpx.Client(timeout=5.0) as client:
        # 1. Health Checks
        print("[1/4] Checking 5-layer service health...")
        health = client.get(f"{api_base}/health").json()
        prom_ready = client.get(f"{prom_base}/-/ready").text.strip()
        graf_health = client.get(f"{graf_base}/api/health").json()
        prod_metrics_txt = client.get(f"{prod_base}/metrics").text

        print(
            f"  • Serving API + Cassandra : {health['status']} "
            f"(cassandra_connected={health['cassandra_connected']})"
        )
        print(f"  • Prometheus              : {prom_ready}")
        print(
            f"  • Grafana                 : v{graf_health['version']} "
            f"(database={graf_health['database']})"
        )

        # 2. Ingestion & Kafka Metrics
        ingested, dlq_total, kafka_errors = _parse_prometheus_metrics(prod_metrics_txt)
        total_ticks = int(sum(ingested.values()))
        print(
            f"\n[2/4] Ingestion & Kafka KRaft SLIs: "
            f"total_ingested={total_ticks:,} ticks | DLQ={int(dlq_total)} | "
            f"kafka_errors={int(kafka_errors)}"
        )

        # 3. Spark + Cassandra Market Summary
        summary: list[dict[str, Any]] = client.get(f"{api_base}/api/v1/market/summary").json()
        print("\n[3/4] Spark 1m OHLCV + VWAP + Anomaly Summary (Cassandra):")
        print(
            f"  {'SYMBOL':<17} {'CLOSE':>11} {'VWAP':>11} {'VOLUME':>12} {'TICKS':>7} {'ANOM':>5}"
        )
        print("  " + "-" * 68)
        for row in summary:
            close_p = row.get("close_price")
            vwap_p = row.get("vwap")
            vol = row.get("total_volume")
            ticks = row.get("trade_count") or 0
            anom = row.get("recent_anomalies") or 0
            close_s = f"${close_p:,.2f}" if close_p is not None else "--"
            vwap_s = f"${vwap_p:,.2f}" if vwap_p is not None else "--"
            vol_s = f"{vol:,.2f}" if vol is not None else "--"
            print(
                f"  {row['symbol']:<17} {close_s:>11} {vwap_s:>11} {vol_s:>12} {ticks:>7} {anom:>5}"
            )

        # 4. Symbol Drilldown (OHLCV + Z-score anomalies)
        ohlcv = client.get(f"{api_base}/api/v1/ohlcv/{symbol}?limit=3").json()
        anomalies = client.get(f"{api_base}/api/v1/anomalies/{symbol}?limit=3").json()

        print(f"\n[4/4] Drilldown for {symbol}:")
        candles = ohlcv.get("candles", [])
        if candles:
            latest = candles[0]
            print(
                f"  • Latest 1m bar ({latest['window_start']}): "
                f"O=${latest['open_price']:.2f} H=${latest['high_price']:.2f} "
                f"L=${latest['low_price']:.2f} C=${latest['close_price']:.2f} "
                f"VWAP=${latest['vwap']:.2f}"
            )
        else:
            print("  • Waiting for first 1-minute candle...")

        anom_rows = anomalies.get("anomalies", [])
        if anom_rows:
            for item in anom_rows[:3]:
                print(
                    f"  • Anomaly [{item['severity']}] z={item['z_score']:.2f} | "
                    f"price=${item['price']:.2f} vs baseline_vwap=${item['baseline_vwap']:.2f} "
                    f"at {item['detected_at']}"
                )
        else:
            print(f"  • No Z-score anomalies detected yet for {symbol}.")

    print("\nInteractive Dashboards & Endpoints:")
    print(f"  • Web Market Terminal   : {api_base}/dashboard")
    print(f"  • Grafana SLIs & Ops    : {graf_base}/d/finnhub-market-pipeline")
    print(f"  • Grafana Analytics     : {graf_base}/d/finnhub-market-analytics")
    print(f"  • Serving OpenAPI Docs  : {api_base}/docs")
    print(f"  • Prometheus Targets    : {prom_base}/targets")

    return bool(health.get("cassandra_connected"))


def main() -> int:
    """CLI entrypoint for running the live pipeline demo."""
    parser = argparse.ArgumentParser(description="Finnhub Real-Time Market Pipeline Live Demo")
    parser.add_argument("--host", default=None, help="Host/IP where stack ports are exposed")
    parser.add_argument("--symbol", default="AAPL", help="Ticker symbol for OHLCV/anomaly detail")
    parser.add_argument(
        "--watch",
        type=int,
        default=1,
        help="Number of snapshots to run (default: 1)",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=5.0,
        help="Seconds between --watch snapshots (default: 5.0)",
    )
    args = parser.parse_args()

    host = args.host or _resolve_default_host()
    try:
        for idx in range(args.watch):
            ok = run_demo_iteration(host=host, symbol=args.symbol)
            if not ok:
                print("\n[WARN] Cassandra is not connected yet.", file=sys.stderr)
            if idx + 1 < args.watch:
                time.sleep(args.interval)
    except httpx.HTTPError as exc:
        print(f"\n[ERROR] Could not reach pipeline stack at {host}: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
