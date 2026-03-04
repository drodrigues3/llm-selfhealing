# LLM Proxy — Automated Incident Detection & Response

A FastAPI sidecar proxy that sits between your application and LLM providers, providing automated incident detection, circuit breaking, model fallback, and observability — all without changing your application code.

## Features

- **Incident Detection** — Latency spikes, provider outages (5xx/timeouts), rate limits (429), prompt injection, and toxic output detection
- **Circuit Breaker** — Per-(provider, model) circuit breakers with exponential backoff and probe mutex to prevent cascading failures
- **Automatic Fallback** — Ordered fallback model list with independent circuit breakers per model
- **SSE Streaming** — Transparent Server-Sent Events passthrough with TTFT-based latency measurement
- **Concurrency Control** — Semaphore-based limits with FIFO queue for primary and separate throttle for fallback path
- **Prometheus Metrics** — Request counters, latency histograms, circuit breaker state gauges, and concurrency gauges
- **Structured Logging** — JSON log lines for every request and incident, compatible with log aggregation pipelines
- **Graceful Shutdown** — SIGTERM handling with in-flight request draining for zero-downtime rolling deployments
- **Fail-Safe Bypass** — Documented escape hatch when the proxy itself is degraded

## Quickstart

### Prerequisites

- Python 3.12+
- A virtual environment

### Setup

```bash
# Clone and enter the project
git clone <repository-url>
cd llm-selfhealing

# Create and activate a virtual environment
python -m venv .venv
source .venv/bin/activate

# Install the package in editable mode
pip install -e ".[dev]"

# Copy and configure environment variables
cp .env.example .env
# Edit .env with your PRIMARY_MODEL and FALLBACK_MODELS
```

### Run with Mock Provider (no API keys needed)

```bash
USE_MOCK_PROVIDER=true PRIMARY_MODEL=openai/gpt-4o FALLBACK_MODELS=anthropic/claude-haiku-4-5-20251001 \
  uvicorn proxy.main:app --host 0.0.0.0 --port 8000
```

### Send a Request

```bash
curl -X POST http://localhost:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{
    "model": "openai/gpt-4o",
    "messages": [{"role": "user", "content": "Hello!"}]
  }'
```

### Endpoints

| Endpoint | Description |
|---|---|
| `POST /v1/chat/completions` | OpenAI-compatible chat completion (with incident detection) |
| `GET /v1/incidents` | Paginated incident log with filters |
| `GET /v1/health` | Health status with circuit breaker states and traffic shares |
| `GET /metrics` | Prometheus metrics |
| `GET /livez` | Liveness probe (always 200) |
| `GET /readyz` | Readiness probe (503 when fully saturated or shutting down) |

### Run Tests

```bash
# Activate virtual environment
source .venv/bin/activate

# Type checking
mypy src/

# Unit tests
pytest tests/ -x -q
```

## Configuration

All configuration is via environment variables. See [`.env.example`](.env.example) for the full list with defaults and descriptions.

Key settings:

| Variable | Default | Description |
|---|---|---|
| `PRIMARY_MODEL` | *(required)* | LiteLLM model identifier (e.g., `openai/gpt-4o`) |
| `FALLBACK_MODELS` | *(required)* | Comma-separated ordered fallback list |
| `BYPASS_MODE` | `false` | Emergency bypass — proxy returns 503 on all requests |
| `USE_MOCK_PROVIDER` | `false` | Use mock provider for testing without API keys |
| `BLOCK_ON_INJECTION` | `false` | Block requests with detected prompt injection |
| `BLOCK_ON_TOXIC` | `false` | Block responses with toxic content (non-streaming only) |

## Architecture

The proxy is designed as a **sidecar per-pod** deployment model with all state kept in-memory per process. For detailed architecture decisions, see [docs/ADR.md](docs/ADR.md) which covers:

- **ADR-001:** FastAPI as the proxy framework
- **ADR-002:** LiteLLM as the provider abstraction layer
- **ADR-003:** Custom circuit breaker with probe mutex
- **ADR-004:** In-memory ring buffer for incident storage
- **ADR-005:** Regex-based injection/toxic detection
- **ADR-006:** Prometheus over OpenTelemetry for Phase 1 metrics
- **ADR-007:** SSE streaming via FastAPI StreamingResponse
- **ADR-008:** Environment variables for all configuration
- **ADR-009:** Fail-safe bypass mechanism
- **ADR-010:** Sidecar per-pod vs. centralized gateway deployment

## Documentation

- [RUNBOOK.md](RUNBOOK.md) — Incident response procedures for on-call engineers
- [docs/ADR.md](docs/ADR.md) — Architecture Decision Records
- [.env.example](.env.example) — Configuration reference
