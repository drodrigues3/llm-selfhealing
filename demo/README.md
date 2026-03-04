# LLM Proxy Demo

A self-contained demo that exercises every incident type against the LLM proxy, verifying the full system end-to-end without a real LLM provider.

## Prerequisites

- Python 3.11+
- The proxy installed (`pip install -e .` from the project root)
- `httpx` installed (included in project dependencies)

## Quick Start

Start the proxy with mock provider enabled:

```bash
PRIMARY_MODEL=mock/primary \
FALLBACK_MODELS=mock/fallback-1 \
USE_MOCK_PROVIDER=true \
LATENCY_COLD_START_THRESHOLD_MS=2000 \
CIRCUIT_OPEN_DURATION_INITIAL_S=5 \
LOG_LEVEL=WARNING \
python -m uvicorn proxy.main:app --host 0.0.0.0 --port 8000
```

In a separate terminal, run the demo:

```bash
python demo/app.py
```

Or with a custom base URL:

```bash
python demo/app.py --base-url http://localhost:9000
```

## Scenarios

| # | Scenario | What it tests |
|---|----------|---------------|
| 1 | Normal request | Valid chat completion returns 200 with X-Served-By |
| 2 | Latency spike | Artificial delay triggers LATENCY_SPIKE incidents |
| 3 | Provider outage + fallback | 503 errors open circuit, next request served by fallback |
| 4 | Prompt injection | Injection pattern detected, request still forwarded (detection mode) |
| 5 | Toxic output | Mock response with toxic keyword triggers TOXIC_OUTPUT incident |

## Output

The demo prints a summary table showing each scenario's expected incident type, whether it was detected, and PASS/FAIL status. Exit code 0 means all scenarios passed.
