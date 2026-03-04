"""POST /v1/chat/completions — proxy endpoint for LLM requests."""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
import uuid
from collections.abc import AsyncIterator
from typing import Any

from fastapi import Request, Response
from fastapi.responses import JSONResponse, StreamingResponse

from proxy.circuit_breaker import CircuitBreakerManager, CircuitState
from proxy.concurrency import (
    ConcurrencyLimiter,
    FallbackThrottle,
    QueueFullError,
    QueueTimeoutError,
)
from proxy.injection_detector import InjectionDetector
from proxy.latency_detector import LatencyDetector
from proxy.logging_config import log_structured
from proxy.mock_provider import (
    MockProviderError,
    MockResponse,
    MockStreamChunk,
    mock_acompletion,
    mock_acompletion_stream,
)
from proxy.outage_detector import OutageDetector
from proxy.rate_limit_detector import RateLimitDetector
from proxy.toxic_detector import ToxicOutputDetector
from proxy.traffic_tracker import TrafficTracker

import proxy.metrics as prom_metrics

logger = logging.getLogger(__name__)


def _log_request_complete(
    *,
    request_id: str,
    provider: str,
    model: str,
    latency_ms: float,
    ttft_ms: float | None,
    stream: bool,
    status_code: int,
    served_by: str,
    breaker_state: str,
    incident_ids: list[str],
    response_body: dict[str, Any] | None = None,
) -> None:
    """Emit a single structured JSON log line on request completion."""
    log_structured(logger, logging.INFO, {
        "event_type": "request_complete",
        "request_id": request_id,
        "provider": provider,
        "model": model,
        "latency_ms": round(latency_ms, 2),
        "ttft_ms": round(ttft_ms, 2) if ttft_ms is not None else None,
        "stream": stream,
        "status_code": status_code,
        "served_by": served_by,
        "breaker_state": breaker_state,
        "incident_ids": incident_ids,
    })

    # DEBUG: log truncated response payload
    if response_body is not None and logger.isEnabledFor(logging.DEBUG):
        raw = json.dumps(response_body, default=str)
        log_structured(logger, logging.DEBUG, {
            "event_type": "response_payload",
            "request_id": request_id,
            "payload": raw[:500],
        })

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


async def _call_litellm_stream(
    model: str,
    messages: list[dict[str, Any]],
    use_mock: bool,
    **kwargs: Any,
) -> AsyncIterator[dict[str, Any]]:
    """Call LiteLLM or mock provider in streaming mode and yield chunk dicts."""
    if use_mock:
        async for chunk in mock_acompletion_stream(model=model, messages=messages, **kwargs):
            yield {
                "id": chunk.id,
                "object": chunk.object,
                "created": chunk.created,
                "model": chunk.model,
                "choices": chunk.choices,
            }
    else:
        import litellm

        resp = await litellm.acompletion(
            model=model, messages=messages, stream=True, **kwargs,
        )
        async for chunk in resp:
            if hasattr(chunk, "model_dump"):
                yield chunk.model_dump()
            else:
                yield dict(chunk)


def _chunk_to_sse(chunk_dict: dict[str, Any]) -> str:
    """Encode a chunk dict as an SSE data line."""
    return f"data: {json.dumps(chunk_dict)}\n\n"


async def _stream_response(
    model: str,
    messages: list[dict[str, Any]],
    use_mock: bool,
    extra_params: dict[str, Any],
    provider: str,
    served_by: str,
    request_id: str,
    incident_id: str | None,
    all_incident_ids: list[str],
    latency_detector: LatencyDetector,
    outage_detector: OutageDetector,
    rate_limit_detector: RateLimitDetector,
    circuit_breaker: CircuitBreakerManager,
    toxic_detector: ToxicOutputDetector,
    traffic_tracker: TrafficTracker,
    is_probe: bool,
    settings: Any,
) -> AsyncIterator[str]:
    """Generate SSE events from an upstream streaming response.

    Emits X-Served-By and X-Incident-ID as SSE comment lines AFTER the first
    data chunk. Measures TTFT for latency detection. Buffers content for toxic
    scanning after stream completes. On mid-stream failure, emits terminal
    error SSE event and creates OUTAGE incident (no fallback).
    """
    start_time = time.monotonic()
    first_chunk_sent = False
    ttft_ms: float | None = None
    buffered_content: list[str] = []
    buffered_bytes = 0
    truncated = False
    buffer_max = settings.TOXIC_BUFFER_MAX_BYTES

    try:
        async for chunk_dict in _call_litellm_stream(
            model=model, messages=messages, use_mock=use_mock, **extra_params,
        ):
            # Yield the data line
            yield _chunk_to_sse(chunk_dict)

            # After first data chunk, emit metadata as SSE comments
            if not first_chunk_sent:
                first_chunk_sent = True
                ttft_ms = (time.monotonic() - start_time) * 1000

                # Prometheus TTFT metric
                prom_metrics.TTFT_SECONDS.labels(provider=provider, model=model).observe(ttft_ms / 1000.0)

                yield f": X-Served-By: {served_by}\n"
                if incident_id:
                    yield f": X-Incident-ID: {incident_id}\n"
                yield "\n"

                # Record TTFT for latency detection (streaming uses TTFT)
                spike_id = latency_detector.record_latency(provider, model, ttft_ms)
                if spike_id:
                    incident_id = spike_id
                    all_incident_ids.append(spike_id)

                correlated = latency_detector.should_open_circuit(provider, model)
                if correlated:
                    circuit_breaker.open_circuit(provider, model, correlated_ids=correlated)

            # Buffer content for toxic scanning
            choices = chunk_dict.get("choices", [])
            for choice in choices:
                delta = choice.get("delta", {})
                content = delta.get("content")
                if content and isinstance(content, str):
                    if not truncated:
                        content_bytes_len = len(content.encode("utf-8"))
                        if buffered_bytes + content_bytes_len > buffer_max:
                            truncated = True
                        else:
                            buffered_content.append(content)
                            buffered_bytes += content_bytes_len

        # Stream completed successfully
        outage_detector.record_success(provider, model)
        if is_probe:
            circuit_breaker.report_probe_success(provider, model)

        traffic_tracker.record_request(provider, model)

        # Prometheus: record stream duration and request total
        total_s = time.monotonic() - start_time
        status = "fallback" if served_by.startswith("fallback:") else "success"
        prom_metrics.REQUEST_TOTAL.labels(provider=provider, model=model, status=status).inc()
        prom_metrics.REQUEST_DURATION_SECONDS.labels(provider=provider, model=model, stream="true").observe(total_s)

        _log_request_complete(
            request_id=request_id, provider=provider, model=model,
            latency_ms=total_s * 1000, ttft_ms=ttft_ms if first_chunk_sent else None,
            stream=True, status_code=200, served_by=served_by,
            breaker_state=circuit_breaker.get_state(provider, model).name,
            incident_ids=all_incident_ids,
        )

    except (MockProviderError, asyncio.TimeoutError, Exception) as exc:
        # Mid-stream failure: emit terminal SSE error event
        elapsed_ms = (time.monotonic() - start_time) * 1000

        outage_id = outage_detector.record_outage(
            provider=provider,
            model=model,
            http_status="STREAM_ERROR" if not isinstance(exc, MockProviderError) else exc.status_code if isinstance(exc, MockProviderError) else "STREAM_ERROR",
            error_message=str(exc),
        )
        all_incident_ids.append(outage_id)

        correlated = outage_detector.should_open_circuit(provider, model)
        if correlated:
            circuit_breaker.open_circuit(provider, model, correlated_ids=correlated)

        if is_probe:
            circuit_breaker.report_probe_failure(provider, model, correlated_ids=[outage_id])

        # Prometheus: record error
        prom_metrics.REQUEST_TOTAL.labels(provider=provider, model=model, status="error").inc()

        _log_request_complete(
            request_id=request_id, provider=provider, model=model,
            latency_ms=elapsed_ms, ttft_ms=ttft_ms if first_chunk_sent else None,
            stream=True, status_code=500, served_by=served_by,
            breaker_state=circuit_breaker.get_state(provider, model).name,
            incident_ids=all_incident_ids,
        )

        error_event = {
            "error": "stream_interrupted",
            "incident_id": outage_id,
        }
        yield f"data: {json.dumps(error_event)}\n\n"
        yield "data: [DONE]\n\n"
        return

    # Emit final [DONE]
    yield "data: [DONE]\n\n"

    # Post-stream toxic output detection
    if buffered_content:
        full_content = "".join(buffered_content)
        fake_response: dict[str, Any] = {
            "choices": [{
                "message": {"role": "assistant", "content": full_content},
            }],
        }
        toxic_ids = toxic_detector.scan_response(fake_response, provider, model)
        if toxic_ids:
            all_incident_ids.extend(toxic_ids)
            # Emit toxic incident as SSE comment (chunks already flushed)
            for tid in toxic_ids:
                yield f": X-Incident-ID: {tid}\n"
            yield "\n"

        if truncated:
            logger.info(
                "Toxic scan truncated — scanned_bytes=%d buffer_max=%d request_id=%s",
                buffered_bytes, buffer_max, request_id,
            )


async def _prebuffer_stream_response(
    model: str,
    messages: list[dict[str, Any]],
    use_mock: bool,
    extra_params: dict[str, Any],
    provider: str,
    served_by: str,
    request_id: str,
    incident_id: str | None,
    all_incident_ids: list[str],
    latency_detector: LatencyDetector,
    outage_detector: OutageDetector,
    rate_limit_detector: RateLimitDetector,
    circuit_breaker: CircuitBreakerManager,
    toxic_detector: ToxicOutputDetector,
    traffic_tracker: TrafficTracker,
    is_probe: bool,
    settings: Any,
) -> tuple[AsyncIterator[str] | None, JSONResponse | None]:
    """Buffer entire stream server-side before forwarding.

    Enables BLOCK_ON_TOXIC for streaming. Returns either:
    - (generator, None) to stream the buffered response
    - (None, JSONResponse) to block with HTTP 451
    """
    start_time = time.monotonic()
    chunks: list[dict[str, Any]] = []
    buffered_content: list[str] = []
    buffered_bytes = 0
    prebuffer_truncated = False
    prebuffer_max = settings.PREBUFFER_MAX_BYTES
    first_chunk_time: float | None = None

    try:
        async for chunk_dict in _call_litellm_stream(
            model=model, messages=messages, use_mock=use_mock, **extra_params,
        ):
            if first_chunk_time is None:
                first_chunk_time = time.monotonic()

            chunks.append(chunk_dict)

            # Buffer content
            for choice in chunk_dict.get("choices", []):
                delta = choice.get("delta", {})
                content = delta.get("content")
                if content and isinstance(content, str):
                    if not prebuffer_truncated:
                        clen = len(content.encode("utf-8"))
                        if buffered_bytes + clen > prebuffer_max:
                            prebuffer_truncated = True
                        else:
                            buffered_content.append(content)
                            buffered_bytes += clen

        # Success
        outage_detector.record_success(provider, model)
        if is_probe:
            circuit_breaker.report_probe_success(provider, model)

    except (MockProviderError, asyncio.TimeoutError, Exception) as exc:
        # Pre-buffer failure — can still do fallback since nothing was sent yet
        if is_probe:
            outage_id = outage_detector.record_outage(
                provider=provider, model=model,
                http_status=exc.status_code if isinstance(exc, MockProviderError) else "STREAM_ERROR",
                error_message=str(exc),
            )
            circuit_breaker.report_probe_failure(provider, model, correlated_ids=[outage_id])
        raise

    # Record TTFT
    if first_chunk_time is not None:
        ttft_ms = (first_chunk_time - start_time) * 1000
        prom_metrics.TTFT_SECONDS.labels(provider=provider, model=model).observe(ttft_ms / 1000.0)
        spike_id = latency_detector.record_latency(provider, model, ttft_ms)
        if spike_id:
            incident_id = spike_id
            all_incident_ids.append(spike_id)
        correlated = latency_detector.should_open_circuit(provider, model)
        if correlated:
            circuit_breaker.open_circuit(provider, model, correlated_ids=correlated)

    traffic_tracker.record_request(provider, model)

    # Prometheus: record prebuffer stream metrics
    total_s = time.monotonic() - start_time
    status = "fallback" if served_by.startswith("fallback:") else "success"
    prom_metrics.REQUEST_TOTAL.labels(provider=provider, model=model, status=status).inc()
    prom_metrics.REQUEST_DURATION_SECONDS.labels(provider=provider, model=model, stream="true").observe(total_s)

    ttft_val = (first_chunk_time - start_time) * 1000 if first_chunk_time is not None else None

    # Toxic scan on buffered content
    if buffered_content:
        full_content = "".join(buffered_content)
        fake_response: dict[str, Any] = {
            "choices": [{
                "message": {"role": "assistant", "content": full_content},
            }],
        }
        toxic_ids = toxic_detector.scan_response(fake_response, provider, model)
        if toxic_ids:
            all_incident_ids.extend(toxic_ids)
            if settings.BLOCK_ON_TOXIC:
                _log_request_complete(
                    request_id=request_id, provider=provider, model=model,
                    latency_ms=total_s * 1000, ttft_ms=ttft_val,
                    stream=True, status_code=451, served_by=served_by,
                    breaker_state=circuit_breaker.get_state(provider, model).name,
                    incident_ids=all_incident_ids,
                )
                return None, JSONResponse(
                    status_code=451,
                    content={
                        "error": "toxic_output_detected",
                        "incident_ids": toxic_ids,
                    },
                    headers={
                        "X-Request-ID": request_id,
                        "X-Incident-ID": toxic_ids[0],
                    },
                )

    _log_request_complete(
        request_id=request_id, provider=provider, model=model,
        latency_ms=total_s * 1000, ttft_ms=ttft_val,
        stream=True, status_code=200, served_by=served_by,
        breaker_state=circuit_breaker.get_state(provider, model).name,
        incident_ids=all_incident_ids,
    )

    # Build the SSE generator from buffered chunks
    async def _replay() -> AsyncIterator[str]:
        first_sent = False
        for chunk_dict in chunks:
            yield _chunk_to_sse(chunk_dict)
            if not first_sent:
                first_sent = True
                yield f": X-Served-By: {served_by}\n"
                if incident_id:
                    yield f": X-Incident-ID: {incident_id}\n"
                yield "\n"
        yield "data: [DONE]\n\n"

    return _replay(), None


async def _handle_stream_request(request: Request) -> Response:
    """Handle a streaming (stream: true) chat completion request."""
    from proxy.config import Settings

    settings: Settings = request.app.state.settings
    request_id = _resolve_request_id(request)

    body: dict[str, Any] = await request.json()
    model = body.get("model") or settings.PRIMARY_MODEL
    messages: list[dict[str, Any]] = body.get("messages", [])

    extra_params: dict[str, Any] = {}
    for key in ("temperature", "max_tokens", "top_p", "frequency_penalty", "presence_penalty"):
        if key in body:
            extra_params[key] = body[key]

    provider = _extract_provider(model)
    served_by = f"primary:{model}"
    incident_id: str | None = None
    all_incident_ids: list[str] = []

    # --- Prompt injection detection (before stream opens) ---
    injection_detector: InjectionDetector = request.app.state.injection_detector
    injection_ids = injection_detector.scan_messages(messages, provider, model)
    if injection_ids:
        all_incident_ids.extend(injection_ids)
        if settings.BLOCK_ON_INJECTION:
            return JSONResponse(
                status_code=400,
                content={
                    "error": "prompt_injection_detected",
                    "incident_ids": injection_ids,
                },
                headers={
                    "X-Request-ID": request_id,
                    "X-Incident-ID": injection_ids[0],
                },
            )

    latency_detector: LatencyDetector = request.app.state.latency_detector
    outage_detector: OutageDetector = request.app.state.outage_detector
    rate_limit_detector: RateLimitDetector = request.app.state.rate_limit_detector
    circuit_breaker: CircuitBreakerManager = request.app.state.circuit_breaker
    toxic_detector: ToxicOutputDetector = request.app.state.toxic_detector
    traffic_tracker: TrafficTracker = request.app.state.traffic_tracker

    breaker_state = circuit_breaker.get_state(provider, model)
    need_fallback = False
    is_probe = False

    if breaker_state == CircuitState.OPEN:
        need_fallback = True
    elif breaker_state == CircuitState.HALF_OPEN:
        is_probe = await circuit_breaker.try_acquire_probe(provider, model)
        if not is_probe:
            need_fallback = True

    # Common kwargs for stream functions
    stream_kwargs: dict[str, Any] = {
        "messages": messages,
        "use_mock": settings.USE_MOCK_PROVIDER,
        "extra_params": extra_params,
        "latency_detector": latency_detector,
        "outage_detector": outage_detector,
        "rate_limit_detector": rate_limit_detector,
        "circuit_breaker": circuit_breaker,
        "toxic_detector": toxic_detector,
        "traffic_tracker": traffic_tracker,
        "settings": settings,
    }

    if not need_fallback:
        # Try primary model (CLOSED or HALF_OPEN probe)
        try:
            return await _start_stream(
                model=model,
                provider=provider,
                served_by=served_by,
                request_id=request_id,
                incident_id=incident_id,
                all_incident_ids=all_incident_ids,
                is_probe=is_probe,
                **stream_kwargs,
            )
        except (MockProviderError, asyncio.TimeoutError, Exception):
            if is_probe:
                # Probe failed — handled inside _prebuffer_stream_response
                pass
            need_fallback = True

    # --- Fallback path for streaming ---
    fallback_throttle: FallbackThrottle = request.app.state.fallback_throttle
    if not fallback_throttle.try_acquire():
        return JSONResponse(
            status_code=503,
            content={"error": "fallback_throttled"},
            headers={"X-Request-ID": request_id, "X-Fallback-Throttled": "true"},
        )

    try:
        for fb_model in settings.FALLBACK_MODELS:
            fb_provider = _extract_provider(fb_model)
            fb_state = circuit_breaker.get_state(fb_provider, fb_model)

            if fb_state == CircuitState.OPEN:
                continue

            fb_is_probe = False
            if fb_state == CircuitState.HALF_OPEN:
                fb_is_probe = await circuit_breaker.try_acquire_probe(fb_provider, fb_model)
                if not fb_is_probe:
                    continue

            try:
                return await _start_stream(
                    model=fb_model,
                    provider=fb_provider,
                    served_by=f"fallback:{fb_model}",
                    request_id=request_id,
                    incident_id=incident_id,
                    all_incident_ids=all_incident_ids,
                    is_probe=fb_is_probe,
                    **stream_kwargs,
                )
            except (MockProviderError, asyncio.TimeoutError, Exception):
                continue
    finally:
        fallback_throttle.release()

    # All fallbacks exhausted
    prom_metrics.REQUEST_TOTAL.labels(provider=provider, model=model, status="error").inc()
    return JSONResponse(
        status_code=502,
        content={
            "error": "all_providers_failed",
            "incident_ids": all_incident_ids,
            "attempted_models": [model] + settings.FALLBACK_MODELS,
        },
        headers={"X-Request-ID": request_id},
    )


async def _start_stream(
    model: str,
    provider: str,
    served_by: str,
    request_id: str,
    incident_id: str | None,
    all_incident_ids: list[str],
    is_probe: bool,
    messages: list[dict[str, Any]],
    use_mock: bool,
    extra_params: dict[str, Any],
    latency_detector: LatencyDetector,
    outage_detector: OutageDetector,
    rate_limit_detector: RateLimitDetector,
    circuit_breaker: CircuitBreakerManager,
    toxic_detector: ToxicOutputDetector,
    traffic_tracker: TrafficTracker,
    settings: Any,
) -> Response:
    """Start a streaming response, using prebuffer or detection mode."""
    common = {
        "model": model,
        "messages": messages,
        "use_mock": use_mock,
        "extra_params": extra_params,
        "provider": provider,
        "served_by": served_by,
        "request_id": request_id,
        "incident_id": incident_id,
        "all_incident_ids": all_incident_ids,
        "latency_detector": latency_detector,
        "outage_detector": outage_detector,
        "rate_limit_detector": rate_limit_detector,
        "circuit_breaker": circuit_breaker,
        "toxic_detector": toxic_detector,
        "traffic_tracker": traffic_tracker,
        "is_probe": is_probe,
        "settings": settings,
    }

    if settings.STREAMING_TOXIC_MODE == "prebuffer":
        gen, block_response = await _prebuffer_stream_response(**common)
        if block_response is not None:
            return block_response
        assert gen is not None
        return StreamingResponse(
            gen,
            media_type="text/event-stream",
            headers={"X-Request-ID": request_id, "Cache-Control": "no-cache"},
        )
    else:
        # Detection mode: stream chunks in real time
        return StreamingResponse(
            _stream_response(**common),
            media_type="text/event-stream",
            headers={"X-Request-ID": request_id, "Cache-Control": "no-cache"},
        )


async def _attempt_model(
    model: str,
    messages: list[dict[str, Any]],
    use_mock: bool,
    extra_params: dict[str, Any],
    latency_detector: LatencyDetector,
    outage_detector: OutageDetector,
    rate_limit_detector: RateLimitDetector,
    circuit_breaker: CircuitBreakerManager,
    is_probe: bool = False,
) -> tuple[dict[str, Any] | None, float, str | None, list[str]]:
    """Attempt a request to a single model.

    Returns (result_dict | None, elapsed_ms, incident_id | None, correlated_ids_for_circuit).
    On error, result_dict is None and the exception info is in the incident.
    """
    provider = _extract_provider(model)
    incident_id: str | None = None
    open_circuit_correlated: list[str] = []

    start_time = time.monotonic()
    try:
        result = await _call_litellm(
            model=model,
            messages=messages,
            use_mock=use_mock,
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
            circuit_breaker.open_circuit(provider, model, correlated_ids=correlated)

        # If this was a successful probe, report it
        if is_probe:
            circuit_breaker.report_probe_success(provider, model)

        return result, elapsed_ms, incident_id, []

    except MockProviderError as exc:
        elapsed_ms = (time.monotonic() - start_time) * 1000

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
            circuit_breaker.open_circuit(
                provider, model,
                correlated_ids=[rl_incident_id],
                cooldown_override_s=cooldown,
            )
            open_circuit_correlated = [rl_incident_id]

        elif OutageDetector.is_outage_status(exc.status_code):
            outage_id = outage_detector.record_outage(
                provider=provider,
                model=model,
                http_status=exc.status_code,
                error_message=exc.message,
            )
            incident_id = outage_id

            correlated = outage_detector.should_open_circuit(provider, model)
            if correlated:
                circuit_breaker.open_circuit(provider, model, correlated_ids=correlated)
                open_circuit_correlated = correlated

        # If this was a probe, report failure
        if is_probe:
            circuit_breaker.report_probe_failure(
                provider, model,
                correlated_ids=[incident_id] if incident_id else [],
            )

        raise

    except asyncio.TimeoutError:
        elapsed_ms = (time.monotonic() - start_time) * 1000

        outage_id = outage_detector.record_outage(
            provider=provider,
            model=model,
            http_status="TIMEOUT",
            error_message="Connection timeout",
        )
        incident_id = outage_id

        correlated = outage_detector.should_open_circuit(provider, model)
        if correlated:
            circuit_breaker.open_circuit(provider, model, correlated_ids=correlated)

        if is_probe:
            circuit_breaker.report_probe_failure(
                provider, model,
                correlated_ids=[outage_id],
            )

        raise

    except Exception as exc:
        # Generic error (e.g. malformed response, corrupt payload)
        elapsed_ms = (time.monotonic() - start_time) * 1000

        outage_id = outage_detector.record_outage(
            provider=provider,
            model=model,
            http_status="ERROR",
            error_message=str(exc),
        )
        incident_id = outage_id

        correlated = outage_detector.should_open_circuit(provider, model)
        if correlated:
            circuit_breaker.open_circuit(provider, model, correlated_ids=correlated)

        if is_probe:
            circuit_breaker.report_probe_failure(
                provider, model,
                correlated_ids=[outage_id],
            )

        raise


async def _try_fallback_models(
    fallback_models: list[str],
    messages: list[dict[str, Any]],
    use_mock: bool,
    extra_params: dict[str, Any],
    latency_detector: LatencyDetector,
    outage_detector: OutageDetector,
    rate_limit_detector: RateLimitDetector,
    circuit_breaker: CircuitBreakerManager,
    request_id: str,
) -> tuple[dict[str, Any] | None, str, str | None, list[str], list[str]]:
    """Try fallback models in order.

    Returns (result | None, served_by, incident_id | None, all_incident_ids, attempted_models).
    """
    all_incident_ids: list[str] = []
    attempted_models: list[str] = []

    for fb_model in fallback_models:
        fb_provider = _extract_provider(fb_model)
        fb_state = circuit_breaker.get_state(fb_provider, fb_model)

        if fb_state == CircuitState.OPEN:
            logger.info(
                "Fallback %s circuit OPEN — skipping, request_id=%s",
                fb_model,
                request_id,
            )
            continue

        # Handle HALF_OPEN: try to probe, skip if another probe in progress
        fb_is_probe = False
        if fb_state == CircuitState.HALF_OPEN:
            fb_is_probe = await circuit_breaker.try_acquire_probe(fb_provider, fb_model)
            if not fb_is_probe:
                logger.info(
                    "Fallback %s circuit HALF_OPEN, probe in progress — skipping, request_id=%s",
                    fb_model,
                    request_id,
                )
                continue

        attempted_models.append(fb_model)

        try:
            result, elapsed_ms, fb_incident_id, _ = await _attempt_model(
                model=fb_model,
                messages=messages,
                use_mock=use_mock,
                extra_params=extra_params,
                latency_detector=latency_detector,
                outage_detector=outage_detector,
                rate_limit_detector=rate_limit_detector,
                circuit_breaker=circuit_breaker,
                is_probe=fb_is_probe,
            )

            served_by = f"fallback:{fb_model}"
            logger.info(
                "Fallback succeeded — model=%s latency_ms=%.1f request_id=%s",
                fb_model,
                elapsed_ms,
                request_id,
            )
            if fb_incident_id:
                all_incident_ids.append(fb_incident_id)

            return result, served_by, fb_incident_id, all_incident_ids, attempted_models

        except (MockProviderError, asyncio.TimeoutError, Exception) as exc:
            logger.warning(
                "Fallback failed — model=%s error=%s request_id=%s",
                fb_model,
                str(exc),
                request_id,
            )
            continue

    return None, "", None, all_incident_ids, attempted_models


def _scan_toxic_and_maybe_block(
    result: dict[str, Any],
    toxic_detector: ToxicOutputDetector,
    provider: str,
    model: str,
    block_on_toxic: bool,
    is_stream: bool,
    streaming_toxic_mode: str,
    request_id: str,
    all_incident_ids: list[str],
) -> tuple[list[str], JSONResponse | None]:
    """Scan response for toxic output. Returns (toxic_ids, block_response | None)."""
    toxic_ids = toxic_detector.scan_response(result, provider, model)
    if toxic_ids:
        all_incident_ids.extend(toxic_ids)
        # BLOCK_ON_TOXIC silently ignored when stream: true in detection mode
        if block_on_toxic and not (is_stream and streaming_toxic_mode == "detection"):
            return toxic_ids, JSONResponse(
                status_code=451,
                content={
                    "error": "toxic_output_detected",
                    "incident_ids": toxic_ids,
                },
                headers={
                    "X-Request-ID": request_id,
                    "X-Incident-ID": toxic_ids[0],
                },
            )
    return toxic_ids, None


async def _handle_request(request: Request) -> Response:
    """Core request handling logic (called after concurrency gate)."""
    from proxy.config import Settings

    settings: Settings = request.app.state.settings
    request_id = _resolve_request_id(request)
    request_start = time.monotonic()

    try:
        body: dict[str, Any] = await request.json()
    except (json.JSONDecodeError, ValueError):
        return JSONResponse(
            status_code=400,
            content={"error": "invalid_json", "message": "Request body must be valid JSON"},
            headers={"X-Request-ID": request_id},
        )
    model = body.get("model") or settings.PRIMARY_MODEL
    messages: list[dict[str, Any]] = body.get("messages", [])

    # Forward extra params (temperature, etc.)
    extra_params: dict[str, Any] = {}
    for key in ("temperature", "max_tokens", "top_p", "frequency_penalty", "presence_penalty"):
        if key in body:
            extra_params[key] = body[key]

    is_stream = body.get("stream", False)

    # DEBUG: log truncated request payload
    if logger.isEnabledFor(logging.DEBUG):
        raw_body = json.dumps(body, default=str)
        log_structured(logger, logging.DEBUG, {
            "event_type": "request_payload",
            "request_id": request_id,
            "payload": raw_body[:500],
        })

    # --- Route streaming requests to the dedicated streaming handler ---
    if is_stream:
        return await _handle_stream_request(request)

    provider = _extract_provider(model)
    served_by = f"primary:{model}"
    incident_id: str | None = None
    all_incident_ids: list[str] = []

    # --- Prompt injection detection (before forwarding) ---
    injection_detector: InjectionDetector = request.app.state.injection_detector
    injection_ids = injection_detector.scan_messages(messages, provider, model)
    if injection_ids:
        all_incident_ids.extend(injection_ids)
        if settings.BLOCK_ON_INJECTION:
            return JSONResponse(
                status_code=400,
                content={
                    "error": "prompt_injection_detected",
                    "incident_ids": injection_ids,
                },
                headers={
                    "X-Request-ID": request_id,
                    "X-Incident-ID": injection_ids[0],
                },
            )

    latency_detector: LatencyDetector = request.app.state.latency_detector
    outage_detector: OutageDetector = request.app.state.outage_detector
    rate_limit_detector: RateLimitDetector = request.app.state.rate_limit_detector
    circuit_breaker: CircuitBreakerManager = request.app.state.circuit_breaker
    toxic_detector: ToxicOutputDetector = request.app.state.toxic_detector
    traffic_tracker: TrafficTracker = request.app.state.traffic_tracker

    # Check circuit breaker state for primary model
    breaker_state = circuit_breaker.get_state(provider, model)

    need_fallback = False

    if breaker_state == CircuitState.OPEN:
        # Circuit is OPEN — skip primary, go to fallback
        logger.warning(
            "Circuit OPEN for %s — routing to fallback, request_id=%s",
            model,
            request_id,
        )
        need_fallback = True

    elif breaker_state == CircuitState.HALF_OPEN:
        # Check if we should probe (HALF-OPEN state)
        is_probe = await circuit_breaker.try_acquire_probe(provider, model)
        if not is_probe:
            # Another request is already probing — route to fallback
            logger.info(
                "Circuit HALF_OPEN, probe in progress for %s — routing to fallback, request_id=%s",
                model,
                request_id,
            )
            need_fallback = True
        else:
            # We are the probe — attempt primary
            try:
                result, elapsed_ms, incident_id, _ = await _attempt_model(
                    model=model,
                    messages=messages,
                    use_mock=settings.USE_MOCK_PROVIDER,
                    extra_params=extra_params,
                    latency_detector=latency_detector,
                    outage_detector=outage_detector,
                    rate_limit_detector=rate_limit_detector,
                    circuit_breaker=circuit_breaker,
                    is_probe=True,
                )

                # --- Prometheus metrics ---
                prom_metrics.REQUEST_TOTAL.labels(provider=provider, model=model, status="success").inc()
                prom_metrics.REQUEST_DURATION_SECONDS.labels(provider=provider, model=model, stream="false").observe(elapsed_ms / 1000.0)

                # --- Toxic output detection (post-response) ---
                assert result is not None  # guaranteed on success path
                toxic_ids, toxic_block = _scan_toxic_and_maybe_block(
                    result, toxic_detector, provider, model,
                    settings.BLOCK_ON_TOXIC, is_stream, settings.STREAMING_TOXIC_MODE,
                    request_id, all_incident_ids,
                )
                if toxic_block is not None:
                    _log_request_complete(
                        request_id=request_id, provider=provider, model=model,
                        latency_ms=elapsed_ms, ttft_ms=None, stream=False,
                        status_code=451, served_by=served_by,
                        breaker_state="HALF_OPEN", incident_ids=all_incident_ids,
                    )
                    return toxic_block

                traffic_tracker.record_request(provider, model)
                resp_headers = {
                    "X-Request-ID": request_id,
                    "X-Served-By": served_by,
                }
                if incident_id:
                    resp_headers["X-Incident-ID"] = incident_id
                elif toxic_ids:
                    resp_headers["X-Incident-ID"] = toxic_ids[0]

                _log_request_complete(
                    request_id=request_id, provider=provider, model=model,
                    latency_ms=elapsed_ms, ttft_ms=None, stream=False,
                    status_code=200, served_by=served_by,
                    breaker_state="HALF_OPEN", incident_ids=all_incident_ids,
                    response_body=result,
                )
                return JSONResponse(content=result, headers=resp_headers)

            except (MockProviderError, asyncio.TimeoutError, Exception):
                # Probe failed — fall through to fallback
                need_fallback = True

    if not need_fallback:
        # Normal CLOSED state — attempt primary
        try:
            result, elapsed_ms, incident_id, _ = await _attempt_model(
                model=model,
                messages=messages,
                use_mock=settings.USE_MOCK_PROVIDER,
                extra_params=extra_params,
                latency_detector=latency_detector,
                outage_detector=outage_detector,
                rate_limit_detector=rate_limit_detector,
                circuit_breaker=circuit_breaker,
                is_probe=False,
            )

            # --- Prometheus metrics ---
            prom_metrics.REQUEST_TOTAL.labels(provider=provider, model=model, status="success").inc()
            prom_metrics.REQUEST_DURATION_SECONDS.labels(provider=provider, model=model, stream="false").observe(elapsed_ms / 1000.0)

            # --- Toxic output detection (post-response) ---
            assert result is not None  # guaranteed on success path
            toxic_ids, toxic_block = _scan_toxic_and_maybe_block(
                result, toxic_detector, provider, model,
                settings.BLOCK_ON_TOXIC, is_stream, settings.STREAMING_TOXIC_MODE,
                request_id, all_incident_ids,
            )
            if toxic_block is not None:
                _log_request_complete(
                    request_id=request_id, provider=provider, model=model,
                    latency_ms=elapsed_ms, ttft_ms=None, stream=False,
                    status_code=451, served_by=served_by,
                    breaker_state="CLOSED", incident_ids=all_incident_ids,
                )
                return toxic_block

            traffic_tracker.record_request(provider, model)
            resp_headers = {
                "X-Request-ID": request_id,
                "X-Served-By": served_by,
            }
            if incident_id:
                resp_headers["X-Incident-ID"] = incident_id
            elif toxic_ids:
                resp_headers["X-Incident-ID"] = toxic_ids[0]

            _log_request_complete(
                request_id=request_id, provider=provider, model=model,
                latency_ms=elapsed_ms, ttft_ms=None, stream=False,
                status_code=200, served_by=served_by,
                breaker_state="CLOSED", incident_ids=all_incident_ids,
                response_body=result,
            )
            return JSONResponse(content=result, headers=resp_headers)

        except (MockProviderError, asyncio.TimeoutError, Exception) as exc:
            logger.warning(
                "Primary failed — model=%s error=%s request_id=%s, trying fallbacks",
                model,
                str(exc),
                request_id,
            )
            need_fallback = True

    # --- Fallback path ---
    fallback_throttle: FallbackThrottle = request.app.state.fallback_throttle

    if not fallback_throttle.try_acquire():
        logger.warning(
            "Fallback throttled — at capacity (%d), request_id=%s",
            fallback_throttle.max_concurrent,
            request_id,
        )
        return JSONResponse(
            status_code=503,
            content={"error": "fallback_throttled"},
            headers={
                "X-Request-ID": request_id,
                "X-Fallback-Throttled": "true",
            },
        )

    prom_metrics.ACTIVE_REQUESTS.labels(path="fallback").set(fallback_throttle.active_requests)

    try:
        fb_result, fb_served_by, fb_incident_id, fb_all_ids, fb_attempted = await _try_fallback_models(
            fallback_models=settings.FALLBACK_MODELS,
            messages=messages,
            use_mock=settings.USE_MOCK_PROVIDER,
            extra_params=extra_params,
            latency_detector=latency_detector,
            outage_detector=outage_detector,
            rate_limit_detector=rate_limit_detector,
            circuit_breaker=circuit_breaker,
            request_id=request_id,
        )
    finally:
        fallback_throttle.release()
        prom_metrics.ACTIVE_REQUESTS.labels(path="fallback").set(fallback_throttle.active_requests)

    all_incident_ids.extend(fb_all_ids)

    if fb_result is not None:
        # --- Prometheus metrics (fallback success) ---
        fb_provider = _extract_provider(fb_served_by.replace("fallback:", ""))
        fb_model = fb_served_by.replace("fallback:", "")
        prom_metrics.REQUEST_TOTAL.labels(provider=fb_provider, model=fb_model, status="fallback").inc()

        # --- Toxic output detection (post-response, fallback) ---
        toxic_ids, toxic_block = _scan_toxic_and_maybe_block(
            fb_result, toxic_detector, fb_provider, fb_model,
            settings.BLOCK_ON_TOXIC, is_stream, settings.STREAMING_TOXIC_MODE,
            request_id, all_incident_ids,
        )
        if toxic_block is not None:
            _log_request_complete(
                request_id=request_id, provider=fb_provider, model=fb_model,
                latency_ms=(time.monotonic() - request_start) * 1000,
                ttft_ms=None, stream=False,
                status_code=451, served_by=fb_served_by,
                breaker_state=circuit_breaker.get_state(fb_provider, fb_model).name,
                incident_ids=all_incident_ids,
            )
            return toxic_block

        traffic_tracker.record_request(fb_provider, fb_model)
        resp_headers = {
            "X-Request-ID": request_id,
            "X-Served-By": fb_served_by,
        }
        if fb_incident_id:
            resp_headers["X-Incident-ID"] = fb_incident_id
        elif toxic_ids:
            resp_headers["X-Incident-ID"] = toxic_ids[0]

        _log_request_complete(
            request_id=request_id, provider=fb_provider, model=fb_model,
            latency_ms=(time.monotonic() - request_start) * 1000,
            ttft_ms=None, stream=False,
            status_code=200, served_by=fb_served_by,
            breaker_state=circuit_breaker.get_state(fb_provider, fb_model).name,
            incident_ids=all_incident_ids,
            response_body=fb_result,
        )
        return JSONResponse(content=fb_result, headers=resp_headers)

    # All fallbacks exhausted
    prom_metrics.REQUEST_TOTAL.labels(provider=provider, model=model, status="error").inc()

    attempted_models = [model] + fb_attempted
    resp_headers_fail = {
        "X-Request-ID": request_id,
        "X-Served-By": served_by,
    }

    _log_request_complete(
        request_id=request_id, provider=provider, model=model,
        latency_ms=(time.monotonic() - request_start) * 1000,
        ttft_ms=None, stream=False,
        status_code=502, served_by=served_by,
        breaker_state=circuit_breaker.get_state(provider, model).name,
        incident_ids=all_incident_ids,
    )
    return JSONResponse(
        status_code=502,
        content={
            "error": "all_providers_failed",
            "incident_ids": all_incident_ids,
            "attempted_models": attempted_models,
        },
        headers=resp_headers_fail,
    )


async def chat_completions(request: Request) -> Response:
    """Handle POST /v1/chat/completions with concurrency limiting."""
    from proxy.config import Settings
    from proxy.shutdown import ShutdownManager

    settings: Settings = request.app.state.settings

    # --- Shutdown mode: reject new requests immediately ---
    shutdown_mgr: ShutdownManager = request.app.state.shutdown_manager
    if shutdown_mgr.is_shutting_down:
        request_id = _resolve_request_id(request)
        return JSONResponse(
            status_code=503,
            content={"error": "shutting_down"},
            headers={"X-Request-ID": request_id},
        )

    # --- Bypass mode: reject immediately ---
    if settings.BYPASS_MODE:
        request_id = _resolve_request_id(request)
        resp_headers: dict[str, str] = {"X-Request-ID": request_id}
        if settings.PRIMARY_PROVIDER_DIRECT_URL:
            resp_headers["X-Bypass-URL"] = settings.PRIMARY_PROVIDER_DIRECT_URL
        return JSONResponse(
            status_code=503,
            content={
                "error": "bypass_mode_enabled",
                "bypass_url": settings.PRIMARY_PROVIDER_DIRECT_URL or "",
            },
            headers=resp_headers,
        )

    limiter: ConcurrencyLimiter = request.app.state.concurrency_limiter
    request_id = _resolve_request_id(request)

    try:
        await limiter.acquire()
    except QueueFullError:
        return JSONResponse(
            status_code=503,
            content={"error": "queue_full"},
            headers={"Retry-After": "1", "X-Request-ID": request_id},
        )
    except QueueTimeoutError:
        return JSONResponse(
            status_code=503,
            content={"error": "queue_timeout"},
            headers={"X-Request-ID": request_id},
        )

    prom_metrics.ACTIVE_REQUESTS.labels(path="primary").set(limiter.active_requests)
    prom_metrics.QUEUED_REQUESTS.set(limiter.queued_requests)

    shutdown_mgr.track_request_start()
    try:
        # Wrap in a task for client disconnect cancellation
        task = asyncio.current_task()
        disconnect_event = asyncio.Event()

        async def _watch_disconnect() -> None:
            """Watch for client disconnect and cancel the task."""
            try:
                while not await request.is_disconnected():
                    await asyncio.sleep(0.5)
                disconnect_event.set()
                if task is not None and not task.done():
                    task.cancel()
            except asyncio.CancelledError:
                pass

        watcher = asyncio.create_task(_watch_disconnect())
        try:
            proxy_timeout = settings.PROXY_TIMEOUT_S
            return await asyncio.wait_for(
                _handle_request(request),
                timeout=float(proxy_timeout) if proxy_timeout else None,
            )
        except asyncio.TimeoutError:
            logger.error(
                "Proxy timeout (%ss) exceeded, request_id=%s",
                settings.PROXY_TIMEOUT_S,
                request_id,
            )
            return JSONResponse(
                status_code=504,
                content={"error": "proxy_timeout"},
                headers={"X-Request-ID": request_id},
            )
        except asyncio.CancelledError:
            logger.info("Request cancelled (client disconnect), request_id=%s", request_id)
            return JSONResponse(
                status_code=499,
                content={"error": "client_disconnected"},
                headers={"X-Request-ID": request_id},
            )
        finally:
            watcher.cancel()
            try:
                await watcher
            except asyncio.CancelledError:
                pass
    finally:
        shutdown_mgr.track_request_end()
        limiter.release()
        prom_metrics.ACTIVE_REQUESTS.labels(path="primary").set(limiter.active_requests)
        prom_metrics.QUEUED_REQUESTS.set(limiter.queued_requests)
