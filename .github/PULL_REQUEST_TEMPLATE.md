## Summary

<!-- Briefly describe what this PR changes and why. -->

## Type of Change

- [ ] Bug fix / Streaming reliability (`src/ingestion`, `src/processing`)
- [ ] Quantitative ML / Feature engineering / Odysseus statistical audit (`src/features`, `src/ml`)
- [ ] Serving API / Web UI / Grafana observability (`src/serving`, `infra/grafana`)
- [ ] Infrastructure / Kubernetes / CI (`compose.yaml`, `k8s/`, `.github/`)
- [ ] Documentation / Portfolio artifacts (`README.md`, `docs/`)

## Verification Checklist

- [ ] `make lint` (`ruff check` + `ruff format --check`) passes with 0 errors
- [ ] `make typecheck` (`mypy src scripts`) passes with 0 errors
- [ ] `make test` (`pytest --cov=src`) passes with no skipped regressions
- [ ] No secrets (`.env`, API tokens, `prometheus.cloud.yml`, `secrets.yaml`) are staged
- [ ] Grafana dashboard JSONs and Kustomize overlays validate cleanly (if modified)
