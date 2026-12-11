# Security Policy

## Supported Versions

Only the latest `main` branch and tagged release builds are actively supported with security updates.

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities, exposed credentials, or container runtime escapes.

Instead, report security concerns privately to:
- **Email:** [guillenconcepcion@gmail.com](mailto:guillenconcepcion@gmail.com)
- **Subject:** `[SECURITY] finnhub-realtime-market-pipeline`

You will receive an acknowledgment within 48 hours. Please include reproduction steps, affected component/file paths, and potential impact.

## Repository Security Practices

- **No Secrets in VCS:** `.env`, `k8s/base/secrets.yaml`, and `infra/prometheus/prometheus.cloud.yml` are explicitly excluded via `.gitignore`. Only sanitized `.example` templates are committed.
- **Least-Privilege Containers:** Runtime images (`Dockerfile.app`, `Dockerfile.spark`) run as dedicated non-root system users (`appuser`, `sparkuser`).
- **Prometheus Cardinality Guard:** HTTP endpoint labels normalize via FastAPI route templates (`route.path`) to prevent metric cardinality exhaustion attacks.
