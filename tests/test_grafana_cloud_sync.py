"""Unit tests for Grafana Cloud dashboard sync and Prometheus remote_write config."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx

from scripts.sync_grafana_cloud import (
    prepare_dashboard_for_cloud,
    render_prometheus_cloud_config,
    sync_dashboards_to_cloud,
)


def test_prepare_dashboard_rewrites_prometheus_and_infinity_uids() -> None:
    sample = {
        "id": 42,
        "uid": "finnhub-test",
        "templating": {
            "list": [
                {
                    "name": "symbol",
                    "datasource": {"type": "prometheus", "uid": "prometheus"},
                }
            ]
        },
        "panels": [
            {
                "id": 1,
                "datasource": {"type": "prometheus", "uid": "prometheus"},
                "targets": [{"datasource": {"type": "prometheus", "uid": "prometheus"}}],
            },
            {
                "id": 2,
                "datasource": {
                    "type": "yesoreyeram-infinity-datasource",
                    "uid": "market-serving-api",
                },
                "targets": [
                    {
                        "datasource": {
                            "type": "yesoreyeram-infinity-datasource",
                            "uid": "market-serving-api",
                        }
                    }
                ],
            },
        ],
    }

    cloud_dash = prepare_dashboard_for_cloud(
        sample,
        prom_uid="grafanacloud-prom",
        infinity_uid="cloud-inf-uid",
    )

    assert cloud_dash["id"] is None
    assert cloud_dash["uid"] == "finnhub-test"
    assert cloud_dash["templating"]["list"][0]["datasource"]["uid"] == "grafanacloud-prom"
    assert cloud_dash["panels"][0]["datasource"]["uid"] == "grafanacloud-prom"
    assert cloud_dash["panels"][0]["targets"][0]["datasource"]["uid"] == "grafanacloud-prom"
    assert cloud_dash["panels"][1]["datasource"]["uid"] == "cloud-inf-uid"
    assert cloud_dash["panels"][1]["targets"][0]["datasource"]["uid"] == "cloud-inf-uid"


def test_render_prometheus_cloud_config_injects_remote_write() -> None:
    base_yml = 'global:\n  scrape_interval: 5s\nscrape_configs:\n  - job_name: "serving-api"\n'
    rendered = render_prometheus_cloud_config(
        base_yml,
        remote_write_url="https://prometheus-prod-10.grafana.net/api/prom/push",
        username="123456",
        password="glc_test_token",
    )

    assert "external_labels:" in rendered
    assert 'project: "finnhub-realtime-market-pipeline"' in rendered
    assert "remote_write:" in rendered
    assert "write_relabel_configs:" in rendered
    assert "(up|finnhub_.*|market_.*|spark_.*|ml_.*)" in rendered
    assert 'url: "https://prometheus-prod-10.grafana.net/api/prom/push"' in rendered
    assert 'username: "123456"' in rendered
    assert 'password: "glc_test_token"' in rendered


def test_sync_dashboards_to_cloud_with_mock_transport(tmp_path: Path) -> None:
    dash_file = tmp_path / "sample.json"
    dash_file.write_text(
        json.dumps(
            {
                "id": 9,
                "uid": "finnhub-sample",
                "title": "Sample",
                "panels": [
                    {
                        "id": 1,
                        "datasource": {"type": "prometheus", "uid": "prometheus"},
                        "targets": [{"datasource": {"type": "prometheus", "uid": "prometheus"}}],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    uploaded: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/api/datasources":
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 1,
                        "uid": "grafanacloud-shortporcupine-prom",
                        "name": "grafanacloud-shortporcupine-prom",
                        "type": "prometheus",
                        "isDefault": True,
                    }
                ],
            )
        if request.method == "POST" and request.url.path == "/api/datasources":
            return httpx.Response(
                200,
                json={"datasource": {"id": 2, "uid": "cloud-inf-99"}},
            )
        if request.method == "GET" and request.url.path == "/api/folders":
            return httpx.Response(200, json=[])
        if request.method == "POST" and request.url.path == "/api/folders":
            return httpx.Response(
                200, json={"uid": "fld-finnhub", "title": "Finnhub Quant & MLOps"}
            )
        if request.method == "POST" and request.url.path == "/api/dashboards/db":
            body = json.loads(request.content.decode("utf-8"))
            uploaded.append(body)
            return httpx.Response(
                200,
                json={
                    "uid": body["dashboard"]["uid"],
                    "url": "/d/finnhub-sample",
                    "status": "success",
                },
            )
        return httpx.Response(404, json={"message": "not found"})

    transport = httpx.MockTransport(handler)
    with httpx.Client(
        base_url="https://shortporcupine1236.grafana.net", transport=transport
    ) as cli:
        result = sync_dashboards_to_cloud(
            cli,
            dashboards_dir=tmp_path,
            serving_api_public_url="https://api.example.com",
        )

    assert result["prometheus_uid"] == "grafanacloud-shortporcupine-prom"
    assert result["infinity_uid"] == "cloud-inf-99"
    assert result["folder_uid"] == "fld-finnhub"
    assert len(uploaded) == 1
    assert uploaded[0]["dashboard"]["id"] is None
    assert (
        uploaded[0]["dashboard"]["panels"][0]["datasource"]["uid"]
        == "grafanacloud-shortporcupine-prom"
    )
