"""POST /v1/chat/completions — proxy endpoint for LLM requests."""

from __future__ import annotations

import asyncio
import logging
import re
import time
import uuid
from typing import Any

from fastapi import Request, Response
from fastapi.responses import JSONResponse

from proxy.latency_detector import LatencyDetector
from proxy.mock_provider import MockProviderError, MockResponse, mock_acompletion
from proxy.outage_detector import OutageDetector
from proxy.rate_limit_detector import RateLimitDetector

logger = logging.getLogger(__name__)

_UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
    re.IGNORECASE,
)


def _resolve_request_id(request: Request) -> str:
    """Use caller-supplied X-Request-ID if it's a valid UUID4, else generate one."""
    caller_id = request.headers.get("x-request-id", "")
    if caller_id and _UUID_RE.match(caller_id):
        return caller_id
    return str(uuid.uuid4())


def _extract_provider(model: str) -> str:
    """Extract provider prefix from a model string like 'openai/gpt-4o'."""
    if "/" in model:
        return model.split("/", 1)[0]
    return "unknown"


def _mock_response_to_dict(resp: MockResponse) -> dict[str, Any]:
    """Convert MockResponse dataclass to an OpenAI-compatible dict."""
    return {
        "id": resp.id,
        "object": resp.object,
        "created": resp.created,
        "model": resp.model,
        "choices": [
            {
                "index": c.index,
                "message": c.message,
                "finish_reason": c.finish_reason,
            }
            for c in resp.choices
        ],
        "usage": {
            "prompt_tokens": resp.usage.prompt_tokens,
            "completion_tokens": resp.usage.completion_tokens,
            "total_tokens": resp.usage.total_tokens,
        },
    }


async def _call_litellm(
    model: str,
    messages: list[dict[str, Any]],
    use_mock: bool,
    **kwargs: Any,
) -> dict[str, Any]:
    """Call LiteLLM or mock provider and return an OpenAI-compatible dict."""
    if use_mock:
        resp = await mock_acompletion(model=model, messages=messages, **kwargs)
        return _mock_response_to_dict(resp)
    else:
        import litellm

        resp = await litellm.acompletion(model=model, messages=messages, **kwargs)
        # litellm.ModelResponse has a .model_dump() or dict-like interface
        if hasattr(resp, "model_dump"):
            result: dict[str, Any] = resp.model_dump()
            return result
        return dict(resp)


async def chat_completions(request: Request) -> Response:
    """Handle POST /v1/chat/completions."""
    from proxy.config import Settings

    settings: Settings = request.app.state.settings
    request_id = _resolve_request_id(request)

    body: dict[str, Any] = await request.json()
    model = body.get("model") or settings.PRIMARY_MODEL
    messages: list[dict[str, Any]] = body.get("messages", [])
    stream: bool = body.get("stream", False)

    # Forward extra params (temperature, etc.)
    extra_params: dict[str, Any] = {}
    for key in ("temperature", "max_tokens", "top_p", "frequency_penalty", "presence_penalty"):
        if key in body:
            extra_params[key] = body[key]

    provider = _extract_provider(model)
    served_by = f"primary:{model}"
    incident_id: str | None = None

    latency_detector: LatencyDetector = request.app.state.latency_detector
    outage_detector: OutageDetector = request.app.state.outage_detector
    rate_limit_detector: RateLimitDetector = request.app.state.rate_limit_detector

    start_time = time.monotonic()

    try:
        result = await _call_litellm(
            model=model,
            messages=messages,
            use_mock=settings.USE_MOCK_PROVIDER,
            **extra_params,
        )
        elapsed_ms = (time.monotonic() - start_time) * 1000

        # Successful request — reset outage consecutive counter
        outage_detector.record_success(provider, model)

        # Latency spike detection
        spike_id = latency_detector.record_latency(provider, model, elapsed_ms)
        if spike_id:
            incident_id = spike_id

        # Check if circuit breaker should open (3 consecutive spikes in 60s)
        correlated = latency_detector.should_open_circuit(provider, model)
        if correlated:
            logger.warning(
                "3 consecutive latency spikes — circuit should open for %s (correlated: %s)",
                model,
                correlated,
            )

        logger.info(
            "Request completed — model=%s latency_ms=%.1f request_id=%s",
            model,
            elapsed_ms,
            request_id,
        )

        headers: dict[str, str] = {
            "X-Request-ID": request_id,
            "X-Served-By": served_by,
        }
        if incident_id:
            headers["X-Incident-ID"] = incident_id

        return JSONResponse(content=result, headers=headers)

    except MockProviderError as exc:
        elapsed_ms = (time.monotonic() - start_time) * 1000
        logger.warning(
            "Provider error — model=%s status=%d latency_ms=%.1f request_id=%s",
            model,
            exc.status_code,
            elapsed_ms,
            request_id,
        )

        # Rate limit detection for 429
        if RateLimitDetector.is_rate_limited(exc.status_code):
            retry_after: float | None = None
            retry_after_header = exc.headers.get("Retry-After", "")
            if retry_after_header:
                try:
                    retry_after = float(retry_after_header)
                except ValueError:
                    retry_after = None

            rl_incident_id, cooldown = rate_limit_detector.record_rate_limit(
                provider=provider,
                model=model,
                retry_after_seconds=retry_after,
            )
            incident_id = rl_incident_id

            # Circuit breaker opens immediately on first 429
            logger.warning(
                "Rate limited — circuit should open for %s (cooldown=%.0fs, incident=%s)",
                model,
                cooldown,
                rl_incident_id,
            )
        # Outage detection for 5xx errors
        elif OutageDetector.is_outage_status(exc.status_code):
            outage_id = outage_detector.record_outage(
                provider=provider,
                model=model,
                http_status=exc.status_code,
                error_message=exc.message,
            )
            incident_id = outage_id

            # Check if circuit breaker should open (2 consecutive outages in 30s)
            correlated = outage_detector.should_open_circuit(provider, model)
            if correlated:
                logger.warning(
                    "2 consecutive outages — circuit should open for %s (correlated: %s)",
                    model,
                    correlated,
                )

        headers = {
            "X-Request-ID": request_id,
            "X-Served-By": served_by,
        }
        if incident_id:
            headers["X-Incident-ID"] = incident_id

        return JSONResponse(
            status_code=exc.status_code,
            content={"error": exc.message},
            headers=headers,
        )

    except asyncio.TimeoutError:
        elapsed_ms = (time.monotonic() - start_time) * 1000
        logger.warning(
            "Provider timeout — model=%s latency_ms=%.1f request_id=%s",
            model,
            elapsed_ms,
            request_id,
        )

        # Timeout creates an OUTAGE incident
        outage_id = outage_detector.record_outage(
            provider=provider,
            model=model,
            http_status="TIMEOUT",
            error_message=f"Connection timeout after {settings.PRIMARY_TIMEOUT_S}s",
        )
        incident_id = outage_id

        # Check if circuit breaker should open
        correlated = outage_detector.should_open_circuit(provider, model)
        if correlated:
            logger.warning(
                "2 consecutive outages — circuit should open for %s (correlated: %s)",
                model,
                correlated,
            )

        headers = {
            "X-Request-ID": request_id,
            "X-Served-By": served_by,
        }
        if incident_id:
            headers["X-Incident-ID"] = incident_id

        return JSONResponse(
            status_code=504,
            content={"error": "timeout", "detail": f"Provider timeout after {settings.PRIMARY_TIMEOUT_S}s"},
            headers=headers,
        )

    except Exception as exc:
        elapsed_ms = (time.monotonic() - start_time) * 1000
        logger.error(
            "Unexpected error — model=%s error=%s latency_ms=%.1f request_id=%s",
            model,
            str(exc),
            elapsed_ms,
            request_id,
        )
        headers = {
            "X-Request-ID": request_id,
            "X-Served-By": served_by,
        }

        return JSONResponse(
            status_code=502,
            content={"error": "upstream_error", "detail": str(exc)},
            headers=headers,
        )
