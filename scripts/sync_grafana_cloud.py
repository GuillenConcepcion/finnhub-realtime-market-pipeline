"""Synchronize local Grafana dashboards and Prometheus remote_write with Grafana Cloud."""

from __future__ import annotations

import argparse
import copy
import json
import os
import sys
from pathlib import Path
from typing import Any, cast

import httpx

ROOT_DIR = Path(__file__).resolve().parents[1]
DEFAULT_DASHBOARDS_DIR = ROOT_DIR / "infra" / "grafana" / "dashboards"
DEFAULT_PROM_BASE_CONFIG = ROOT_DIR / "infra" / "prometheus" / "prometheus.yml"
DEFAULT_PROM_CLOUD_CONFIG = ROOT_DIR / "infra" / "prometheus" / "prometheus.cloud.yml"
DEFAULT_ENV_FILE = ROOT_DIR / ".env"
DEFAULT_CLOUD_URL = "https://shortporcupine1236.grafana.net"
DEFAULT_FOLDER_TITLE = "Finnhub Quant & MLOps"


def load_dotenv_file(env_path: Path = DEFAULT_ENV_FILE) -> None:
    """Load simple KEY=VALUE pairs from `.env` into `os.environ` if not already set."""
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def _rewrite_datasource_ref(
    obj: Any,
    prom_uid: str,
    infinity_uid: str | None,
) -> Any:
    """Recursively rewrite local datasource UIDs inside a dashboard payload."""
    if isinstance(obj, list):
        return [_rewrite_datasource_ref(item, prom_uid, infinity_uid) for item in obj]
    if not isinstance(obj, dict):
        return obj

    rewritten: dict[str, Any] = {}
    for key, val in obj.items():
        if key == "datasource" and isinstance(val, dict):
            ds_type = val.get("type")
            ds_uid = val.get("uid")
            if ds_type == "prometheus" or ds_uid == "prometheus":
                rewritten[key] = {"type": "prometheus", "uid": prom_uid}
            elif infinity_uid and (
                ds_type == "yesoreyeram-infinity-datasource" or ds_uid == "market-serving-api"
            ):
                rewritten[key] = {
                    "type": "yesoreyeram-infinity-datasource",
                    "uid": infinity_uid,
                }
            else:
                rewritten[key] = copy.deepcopy(val)
        else:
            rewritten[key] = _rewrite_datasource_ref(val, prom_uid, infinity_uid)
    return rewritten


def prepare_dashboard_for_cloud(
    dashboard: dict[str, Any],
    prom_uid: str,
    infinity_uid: str | None = None,
) -> dict[str, Any]:
    """Prepare a local Grafana dashboard JSON payload for Grafana Cloud import."""
    payload = copy.deepcopy(dashboard)
    payload["id"] = None
    return cast(
        dict[str, Any],
        _rewrite_datasource_ref(payload, prom_uid=prom_uid, infinity_uid=infinity_uid),
    )


def render_prometheus_cloud_config(
    base_config_text: str,
    remote_write_url: str,
    username: str,
    password: str,
    project_label: str = "finnhub-realtime-market-pipeline",
    environment_label: str = "podman-local",
) -> str:
    """Inject external_labels and remote_write block into a base Prometheus YAML config."""
    lines = base_config_text.rstrip().splitlines()
    out_lines: list[str] = []
    inserted_ext_labels = False

    for line in lines:
        out_lines.append(line)
        if line.strip() == "global:":
            out_lines.extend(
                [
                    "  external_labels:",
                    f'    project: "{project_label}"',
                    f'    environment: "{environment_label}"',
                ]
            )
            inserted_ext_labels = True

    if not inserted_ext_labels:
        out_lines = [
            "global:",
            "  external_labels:",
            f'    project: "{project_label}"',
            f'    environment: "{environment_label}"',
            *out_lines,
        ]

    out_lines.extend(
        [
            "",
            "remote_write:",
            f'  - url: "{remote_write_url.strip()}"',
            "    basic_auth:",
            f'      username: "{username.strip()}"',
            f'      password: "{password.strip()}"',
            "    write_relabel_configs:",
            "      - source_labels: [__name__]",
            '        regex: "(up|finnhub_.*|market_.*|spark_.*|ml_.*)"',
            "        action: keep",
            "    queue_config:",
            "      max_samples_per_send: 2000",
            "      capacity: 10000",
            "      max_shards: 4",
            "",
        ]
    )
    return "\n".join(out_lines)


def _discover_prometheus_uid(datasources: list[dict[str, Any]], override: str | None) -> str:
    """Resolve the target Prometheus datasource UID in Grafana Cloud."""
    if override:
        return override
    prom_sources = [ds for ds in datasources if ds.get("type") == "prometheus"]
    for ds in prom_sources:
        if ds.get("isDefault") or "grafanacloud" in str(ds.get("name", "")).lower():
            return str(ds["uid"])
    if prom_sources:
        return str(prom_sources[0]["uid"])
    return "prometheus"


def sync_dashboards_to_cloud(
    client: httpx.Client,
    dashboards_dir: Path,
    folder_title: str = DEFAULT_FOLDER_TITLE,
    prom_uid_override: str | None = None,
    serving_api_public_url: str | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Upload all local Grafana JSON dashboards to Grafana Cloud."""
    dashboard_paths = sorted(dashboards_dir.glob("*.json"))
    if not dashboard_paths:
        raise FileNotFoundError(f"No Grafana dashboard JSON files found in {dashboards_dir}")

    if dry_run:
        prom_uid = prom_uid_override or "grafanacloud-prom"
        inf_uid = "market-serving-api" if serving_api_public_url else None
        prepared = [
            prepare_dashboard_for_cloud(
                json.loads(p.read_text(encoding="utf-8")),
                prom_uid=prom_uid,
                infinity_uid=inf_uid,
            )
            for p in dashboard_paths
        ]
        return {
            "dry_run": True,
            "prometheus_uid": prom_uid,
            "infinity_uid": inf_uid,
            "dashboards": [str(d.get("uid")) for d in prepared],
        }

    ds_resp = client.get("/api/datasources")
    ds_resp.raise_for_status()
    datasources: list[dict[str, Any]] = ds_resp.json()

    prom_uid = _discover_prometheus_uid(datasources, prom_uid_override)
    infinity_uid: str | None = None

    existing_inf = next(
        (ds for ds in datasources if ds.get("type") == "yesoreyeram-infinity-datasource"),
        None,
    )
    if serving_api_public_url:
        inf_payload = {
            "name": "MarketServingAPI",
            "uid": existing_inf.get("uid", "market-serving-api")
            if existing_inf
            else "market-serving-api",
            "type": "yesoreyeram-infinity-datasource",
            "access": "proxy",
            "url": serving_api_public_url.rstrip("/"),
            "jsonData": {"tlsSkipVerify": True},
        }
        if existing_inf:
            upd = client.put(f"/api/datasources/{existing_inf['id']}", json=inf_payload)
            upd.raise_for_status()
            infinity_uid = str(upd.json().get("datasource", existing_inf)["uid"])
        else:
            cre = client.post("/api/datasources", json=inf_payload)
            cre.raise_for_status()
            infinity_uid = str(cre.json()["datasource"]["uid"])
    elif existing_inf:
        infinity_uid = str(existing_inf["uid"])

    folders_resp = client.get("/api/folders")
    folders_resp.raise_for_status()
    folders: list[dict[str, Any]] = folders_resp.json()
    folder = next((f for f in folders if f.get("title") == folder_title), None)
    if folder is None:
        folder_create = client.post("/api/folders", json={"title": folder_title})
        folder_create.raise_for_status()
        folder = folder_create.json()
    folder_uid = str(folder["uid"])

    results: list[dict[str, Any]] = []
    for path in dashboard_paths:
        raw_dash = json.loads(path.read_text(encoding="utf-8"))
        cloud_dash = prepare_dashboard_for_cloud(
            raw_dash,
            prom_uid=prom_uid,
            infinity_uid=infinity_uid,
        )
        upsert_resp = client.post(
            "/api/dashboards/db",
            json={
                "dashboard": cloud_dash,
                "folderUid": folder_uid,
                "overwrite": True,
                "message": "Synced from finnhub-realtime-market-pipeline",
            },
        )
        upsert_resp.raise_for_status()
        body = upsert_resp.json()
        results.append(
            {
                "file": path.name,
                "uid": body.get("uid"),
                "url": body.get("url"),
                "status": body.get("status"),
            }
        )

    return {
        "dry_run": False,
        "folder_uid": folder_uid,
        "prometheus_uid": prom_uid,
        "infinity_uid": infinity_uid,
        "dashboards": results,
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Sync Finnhub dashboards and Prometheus remote_write with Grafana Cloud."
    )
    parser.add_argument("--dashboards-only", action="store_true", help="Only upload dashboards.")
    parser.add_argument(
        "--prometheus-only",
        action="store_true",
        help="Only generate infra/prometheus/prometheus.cloud.yml.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate dashboard transformations without making HTTP calls or writing files.",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=DEFAULT_ENV_FILE,
        help="Optional .env file to load before reading environment variables.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for Grafana Cloud synchronization."""
    args = _parse_args(argv)
    load_dotenv_file(args.env_file)

    cloud_url = os.getenv("GRAFANA_CLOUD_URL", DEFAULT_CLOUD_URL).rstrip("/")
    api_token = os.getenv("GRAFANA_CLOUD_API_TOKEN", "").strip()
    prom_uid_override = os.getenv("GRAFANA_CLOUD_PROM_UID", "").strip() or None
    serving_public_url = os.getenv("SERVING_API_PUBLIC_URL", "").strip() or None

    prom_rw_url = os.getenv("GRAFANA_CLOUD_PROM_REMOTE_WRITE_URL", "").strip()
    prom_user = os.getenv("GRAFANA_CLOUD_PROM_USERNAME", "").strip()
    prom_pass = os.getenv("GRAFANA_CLOUD_PROM_PASSWORD", "").strip()

    do_dashboards = not args.prometheus_only
    do_prometheus = not args.dashboards_only
    performed_any = False

    if do_prometheus:
        if prom_rw_url and prom_user and prom_pass:
            base_text = DEFAULT_PROM_BASE_CONFIG.read_text(encoding="utf-8")
            rendered = render_prometheus_cloud_config(
                base_text,
                remote_write_url=prom_rw_url,
                username=prom_user,
                password=prom_pass,
            )
            if args.dry_run:
                print(
                    f"[dry-run] Would write {DEFAULT_PROM_CLOUD_CONFIG} "
                    f"(remote_write={prom_rw_url}, user={prom_user})"
                )
            else:
                DEFAULT_PROM_CLOUD_CONFIG.write_text(rendered, encoding="utf-8")
                print(f"Wrote Prometheus cloud remote_write config: {DEFAULT_PROM_CLOUD_CONFIG}")
            performed_any = True
        elif args.prometheus_only:
            print(
                "Missing GRAFANA_CLOUD_PROM_REMOTE_WRITE_URL / GRAFANA_CLOUD_PROM_USERNAME / "
                "GRAFANA_CLOUD_PROM_PASSWORD environment variables.",
                file=sys.stderr,
            )
            return 2

    if do_dashboards:
        if args.dry_run:
            with httpx.Client(base_url=cloud_url, timeout=15.0) as client:
                summary = sync_dashboards_to_cloud(
                    client,
                    dashboards_dir=DEFAULT_DASHBOARDS_DIR,
                    prom_uid_override=prom_uid_override,
                    serving_api_public_url=serving_public_url,
                    dry_run=True,
                )
            print("[dry-run] Dashboard sync preview:", json.dumps(summary, indent=2))
            performed_any = True
        elif api_token:
            headers = {
                "Authorization": f"Bearer {api_token}",
                "Content-Type": "application/json",
            }
            with httpx.Client(base_url=cloud_url, headers=headers, timeout=20.0) as client:
                summary = sync_dashboards_to_cloud(
                    client,
                    dashboards_dir=DEFAULT_DASHBOARDS_DIR,
                    prom_uid_override=prom_uid_override,
                    serving_api_public_url=serving_public_url,
                    dry_run=False,
                )
            print(f"Synced dashboards to {cloud_url}:")
            print(json.dumps(summary, indent=2))
            if not summary.get("infinity_uid"):
                print(
                    "Note: SERVING_API_PUBLIC_URL is not set; Prometheus SLI panels are live, "
                    "while Infinity (MarketServingAPI) panels require a public tunnel URL.",
                    file=sys.stderr,
                )
            performed_any = True
        elif args.dashboards_only:
            print("Missing GRAFANA_CLOUD_API_TOKEN environment variable.", file=sys.stderr)
            return 2

    if not performed_any:
        print(
            "No Grafana Cloud credentials found in environment or .env.\n"
            "Set GRAFANA_CLOUD_API_TOKEN and GRAFANA_CLOUD_PROM_* (see .env.example) "
            "or run with --dry-run to preview.",
            file=sys.stderr,
        )
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
