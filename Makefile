.PHONY: setup lint format typecheck test train demo up down logs k8s-validate cloud-sync

CONTAINER_CLI ?= docker

setup:
	uv sync --all-groups

lint:
	uv run ruff check src tests scripts
	uv run ruff format --check src tests scripts

format:
	uv run ruff check --fix src tests scripts
	uv run ruff format src tests scripts

typecheck:
	uv run mypy src scripts

test:
	uv run pytest --cov=src --cov-report=term-missing

train:
	uv run python -m src.ml.train

demo:
	uv run python scripts/demo.py

up:
	$(CONTAINER_CLI) compose -f compose.yaml up -d --build

down:
	$(CONTAINER_CLI) compose -f compose.yaml down -v

logs:
	$(CONTAINER_CLI) compose -f compose.yaml logs -f --tail=100

k8s-validate:
	kubectl kustomize k8s/overlays/prod > /dev/null

cloud-sync:
	uv run python scripts/sync_grafana_cloud.py
