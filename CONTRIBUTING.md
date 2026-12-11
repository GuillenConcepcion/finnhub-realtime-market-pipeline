# Contributing Guide

Thank you for your interest in contributing to **finnhub-realtime-market-pipeline**.

## Development Setup

```bash
git clone https://github.com/GuillenConcepcion/finnhub-realtime-market-pipeline.git
cd finnhub-realtime-market-pipeline
uv sync --all-groups
```

## Quality Gates Before Opening a PR

All pull requests must pass the automated checks defined in `.github/workflows/ci.yml`:

```bash
make lint       # ruff check + ruff format --check (line-length <= 100)
make typecheck  # mypy src scripts
make test       # pytest --cov=src --cov-report=term-missing
```

If you modify Grafana dashboards or Kubernetes manifests, also verify:

```bash
uv run python -c "import glob, json; [json.load(open(p, encoding='utf-8')) for p in glob.glob('infra/grafana/dashboards/*.json')]"
kubectl kustomize k8s/overlays/prod > /dev/null
```

## Coding & ML Standards

- **Zero Training-Serving Skew:** New quantitative features must live exclusively in `src/features/engineering.py` and remain strictly causal (backward-looking windows only).
- **Schema Evolution:** Keep Pydantic v2 contracts (`src/common/schemas.py`) synchronized with `schemas/market_trade.schema.json`.
- **Commit Messages:** Prefer Conventional Commits (`feat:`, `fix:`, `docs:`, `perf:`, `test:`, `chore:`).
