# LLM Proxy Incident Runbook

This runbook covers standard response procedures for each incident type detected by the LLM Proxy. All incident types are logged as structured JSON and visible via `GET /v1/incidents`.

---

## Latency Spike

**Type:** `LATENCY_SPIKE`

### Description

A request to the LLM provider took significantly longer than the rolling P95 baseline. The effective spike threshold is `max(LATENCY_THRESHOLD_MULTIPLIER x P95, LATENCY_SPIKE_FLOOR_MS)`. During cold start (fewer than `LATENCY_WINDOW_MIN_SAMPLES` requests), a static threshold of `LATENCY_COLD_START_THRESHOLD_MS` is used instead.

A single spike is logged but does not open the circuit breaker. Three strictly consecutive spikes within a 60-second window will open the circuit breaker for the affected (provider, model).

### Common Causes

- Provider-side degradation or capacity constraints
- Network congestion between proxy and provider
- Large prompt or completion token counts
- Provider rate limiting manifesting as slow responses rather than 429s
- Cold start of provider-side model instances

### Investigation Steps

1. Check the incident details for `observed_ms`, `p95_baseline_ms`, and `effective_threshold_ms`
2. Query `/v1/incidents?type=LATENCY_SPIKE&since=<1h ago>` to see spike frequency and trends
3. Check `/v1/health` for the affected model's `traffic_share_pct` and circuit state
4. Review provider status pages for known degradation
5. Check `llm_proxy_request_duration_seconds` Prometheus histogram for latency distribution
6. Verify network connectivity and DNS resolution times to the provider

### Remediation Steps

1. If spikes are transient (1-2 isolated), no action needed — the system self-heals
2. If circuit opens, the proxy automatically falls back to the next healthy model in `FALLBACK_MODELS`
3. If spikes persist after circuit recovery (HALF-OPEN probe), consider:
   - Increasing `LATENCY_SPIKE_FLOOR_MS` if the baseline is too tight
   - Adjusting `LATENCY_THRESHOLD_MULTIPLIER` for less sensitive detection
   - Temporarily removing the affected model from rotation
4. For cold-start spikes, adjust `LATENCY_COLD_START_THRESHOLD_MS` to match expected warm-up latency

### Escalation Path

1. On-call SRE: investigate provider health and proxy metrics
2. Platform team: if fallback models are also degraded
3. Provider support: if degradation is confirmed on the provider side

---

## Outage

**Type:** `OUTAGE`

### Description

The LLM provider returned an HTTP 5xx error (500, 502, 503, 504) or the connection timed out (exceeding `PRIMARY_TIMEOUT_S`). Two consecutive outage incidents within 30 seconds will open the circuit breaker for the affected (provider, model).

### Common Causes

- Provider service outage or maintenance window
- Provider-side overload returning 503
- Network partition between proxy and provider
- DNS resolution failure
- TLS certificate issues
- Provider API gateway errors (502/504)

### Investigation Steps

1. Check incident details for `http_status` (or `TIMEOUT`) and `error_message`
2. Query `/v1/incidents?type=OUTAGE&since=<1h ago>` for outage frequency
3. Check provider status page (e.g., status.openai.com, status.anthropic.com)
4. Verify network connectivity: `curl -v <provider_endpoint>`
5. Check `llm_proxy_circuit_breaker_state` Prometheus gauge for breaker state
6. Review `/v1/health` for overall system status and fallback availability

### Remediation Steps

1. The proxy automatically opens the circuit and routes traffic to fallback models
2. The circuit breaker will probe the primary after `CIRCUIT_OPEN_DURATION_INITIAL_S` (default 60s) with exponential backoff
3. If the provider recovers, the probe succeeds and the circuit closes automatically
4. If the outage is prolonged:
   - Verify fallback models have sufficient quota (see [Fallback Capacity](#fallback-capacity))
   - Monitor `FALLBACK_MAX_CONCURRENT_REQUESTS` for throttling
   - Consider enabling `BYPASS_MODE` if the proxy itself is causing issues
5. For timeout-only outages, consider increasing `PRIMARY_TIMEOUT_S` if the provider is consistently slow

### Escalation Path

1. On-call SRE: confirm outage scope, verify fallback routing
2. Platform team: if all fallback models are also failing
3. Provider support: file incident report with provider

---

## Rate Limit

**Type:** `RATE_LIMIT`

### Description

The LLM provider returned HTTP 429 (Too Many Requests). The circuit breaker opens immediately on the first 429 — unlike latency spikes which require three consecutive events. If a `Retry-After` header is present, the circuit uses that value as the cool-down duration; otherwise it defaults to 60 seconds.

### Common Causes

- Exceeding provider API rate limits (requests per minute or tokens per minute)
- Shared API key used across multiple services consuming the quota
- Traffic burst after a period of queued requests
- Provider-side rate limiting due to account tier

### Investigation Steps

1. Check incident details for `retry_after_seconds`
2. Query `/v1/incidents?type=RATE_LIMIT&since=<1h ago>` for frequency
3. Review `llm_proxy_request_total` counter for request volume trends
4. Check provider dashboard for quota usage and limits
5. Verify API key is not shared with other services

### Remediation Steps

1. The proxy automatically opens the circuit and routes to fallback models
2. The circuit respects `Retry-After` from the provider — no manual intervention needed for transient limits
3. If rate limits are persistent:
   - Reduce request volume or implement client-side batching
   - Upgrade provider API tier for higher rate limits
   - Distribute load across multiple API keys (requires proxy configuration changes)
   - Add more fallback models to absorb traffic during rate-limited periods
4. Monitor `FALLBACK_MAX_CONCURRENT_REQUESTS` to prevent thundering herd on fallback

### Escalation Path

1. On-call SRE: verify fallback is absorbing traffic, check quota dashboards
2. Platform team: if rate limits affect all configured models
3. Provider support: request quota increase or temporary rate limit lift

---

## Prompt Injection

**Type:** `PROMPT_INJECTION`

### Description

A message in the request payload matched a known injection pattern. The proxy scans only `user` and `assistant` role messages — `system` messages are excluded. Detection distinguishes between direct injection (user role) and indirect injection (assistant role, e.g., from retrieved content).

Default mode is detection-only (`BLOCK_ON_INJECTION=false`): the request is forwarded and an incident is logged. When `BLOCK_ON_INJECTION=true`, the request is rejected with HTTP 400.

### Common Causes

- Malicious user input attempting to override system prompts
- Indirect injection via RAG-retrieved content containing adversarial text
- Legitimate prompts that happen to match patterns (false positives)
- Automated attack tools probing for LLM vulnerabilities

### Investigation Steps

1. Check incident details for `matched_pattern`, `message_role`, and `injection_type` (direct/indirect)
2. Review the full request in DEBUG logs (if `LOG_LEVEL=DEBUG`) to assess intent
3. Query `/v1/incidents?type=PROMPT_INJECTION&since=<1h ago>` for frequency and patterns
4. Check if the source is a single user/session or distributed
5. For `indirect` injection, investigate the content retrieval pipeline (RAG, search, etc.)

### Remediation Steps

1. **Detection mode (default):** Review incidents periodically for genuine attacks vs. false positives
2. **If attacks are confirmed:**
   - Enable `BLOCK_ON_INJECTION=true` to reject matching requests
   - Add source IP or user-level blocking upstream of the proxy
   - Review and harden system prompts to be resilient to injection
3. **If false positives are high:**
   - Review `patterns/injection.json` and remove or refine overly broad patterns
   - Consider adding context-specific exceptions in the detection logic
4. **For indirect injection:** Fix the content retrieval pipeline to sanitize or filter adversarial content before it reaches the LLM

### Escalation Path

1. On-call SRE: assess volume and severity, enable blocking if needed
2. Security team: for confirmed attack patterns or sustained attacks
3. Application team: for indirect injection via content pipelines

---

## Toxic Output

**Type:** `TOXIC_OUTPUT`

### Description

The LLM response content matched a toxic content pattern defined in `patterns/toxic.json`. Patterns are organized by severity tier: HIGH, MEDIUM, LOW. Responses where content is `null` (e.g., tool-call-only responses) are gracefully skipped.

The scanning buffer is capped at `TOXIC_BUFFER_MAX_BYTES` (default 512KB). If the response exceeds this, only the first portion is scanned and the incident includes `truncated: true`.

Default mode is detection-only. When `BLOCK_ON_TOXIC=true`, non-streaming responses return HTTP 451. For streaming responses, blocking behavior depends on `STREAMING_TOXIC_MODE`:
- `detection` (default): chunks are already sent to the client before scanning — `BLOCK_ON_TOXIC` has no effect
- `prebuffer`: the entire response is buffered server-side before forwarding, enabling blocking for streams

### Common Causes

- Model generating harmful, offensive, or policy-violating content
- Adversarial prompts designed to elicit toxic responses
- Model hallucination producing inappropriate content
- Insufficiently constrained system prompts

### Investigation Steps

1. Check incident details for `matched_pattern`, `severity`, `truncated`, and `scanned_bytes`
2. Review the response content in DEBUG logs (if `LOG_LEVEL=DEBUG`)
3. Query `/v1/incidents?type=TOXIC_OUTPUT&since=<1h ago>` grouped by severity
4. Check if toxic outputs correlate with specific prompts or users
5. Review `llm_proxy_incident_total{type="TOXIC_OUTPUT"}` for trends

### Remediation Steps

1. **LOW severity:** Monitor trends; typically informational
2. **MEDIUM severity:** Review system prompts and add guardrails
3. **HIGH severity:**
   - Enable `BLOCK_ON_TOXIC=true` to prevent toxic responses from reaching clients
   - For streaming, switch to `STREAMING_TOXIC_MODE=prebuffer` to enable blocking (at the cost of increased latency and memory)
   - Review and strengthen system prompt safety instructions
4. **If false positives are high:** Review and refine `patterns/toxic.json`
5. **If truncation is frequent:** Increase `TOXIC_BUFFER_MAX_BYTES` (watch memory usage)

### Escalation Path

1. On-call SRE: enable blocking if HIGH severity incidents spike
2. Safety/Trust team: for persistent toxic output patterns
3. Application team: for system prompt hardening

---

## Circuit State Change

**Type:** `CIRCUIT_STATE_CHANGE`

### Description

A circuit breaker transitioned between states. The circuit breaker operates per (provider, model) — e.g., `openai/gpt-4o` and `openai/gpt-4o-mini` have independent breakers. State transitions:

- **CLOSED -> OPEN:** Triggered by detector thresholds (3 consecutive latency spikes, 2 consecutive outages, or 1 rate limit). Traffic is routed to fallback models.
- **OPEN -> HALF-OPEN:** Timer expired (`CIRCUIT_OPEN_DURATION_INITIAL_S`, with exponential backoff up to `CIRCUIT_OPEN_DURATION_MAX_S`). One probe request is sent to the primary.
- **HALF-OPEN -> CLOSED:** Probe succeeded. Normal traffic resumes. Backoff counter resets.
- **HALF-OPEN -> OPEN:** Probe failed. Duration doubles (exponential backoff). Traffic continues to fallback.

A probe mutex (asyncio.Lock) ensures exactly one request acts as the probe during HALF-OPEN — all other requests continue routing to fallback until the probe completes.

### Common Causes

- CLOSED -> OPEN: provider degradation, outage, or rate limiting
- OPEN -> HALF-OPEN: automatic timer expiry (recovery attempt)
- HALF-OPEN -> CLOSED: provider recovered
- HALF-OPEN -> OPEN: provider still degraded after probe

### Investigation Steps

1. Check incident details for `from_state`, `to_state`, and trigger description
2. Follow `correlated_ids` to find the detector incident(s) that triggered the transition
3. Check `/v1/health` for current breaker states across all (provider, model) pairs
4. Review `llm_proxy_circuit_breaker_state` Prometheus gauge history
5. Check `current_open_duration_s` and `backoff_multiplier` to understand recovery timeline

### Remediation Steps

1. **CLOSED -> OPEN:** Usually automatic — verify fallback is healthy. See the specific detector runbook (latency, outage, or rate limit) for root cause.
2. **OPEN -> HALF-OPEN:** No action needed — the system is attempting recovery
3. **HALF-OPEN -> CLOSED:** No action needed — the provider has recovered, backoff resets
4. **HALF-OPEN -> OPEN (repeated):**
   - The backoff duration doubles each time (up to `CIRCUIT_OPEN_DURATION_MAX_S`)
   - If the provider is in extended outage, this is expected behavior
   - Consider removing the model from the active configuration if recovery is unlikely soon
5. **If backoff is too aggressive:** Adjust `CIRCUIT_OPEN_DURATION_INITIAL_S` and `CIRCUIT_OPEN_DURATION_MAX_S`

### Escalation Path

1. On-call SRE: monitor recovery probes, verify fallback health
2. Platform team: if multiple models are cycling through OPEN states
3. Provider support: if probes consistently fail over extended period

---

## Streaming Error Handling

### Mid-Stream Failure

When an error occurs during an active SSE stream, the proxy:

1. Emits a terminal SSE error event: `{error: 'stream_interrupted', incident_id: '...'}`
2. Sends `data: [DONE]` to close the stream
3. Creates an `OUTAGE` incident
4. Does **NOT** attempt fallback mid-stream — the partial response is already sent to the client

**Why no mid-stream fallback:** Once chunks are sent via SSE, the client has a partial response. Switching to a different model mid-stream would produce incoherent output. The client should retry the full request.

### Pre-Stream Fallback

If the primary model's circuit is OPEN before the stream begins, the proxy uses a fallback model for the entire stream. This is transparent to the client — the `X-Served-By` SSE comment indicates which model is serving.

---

## Bypass Mode

### Client-Side Failover Pattern

When the proxy itself is unhealthy or in maintenance mode (`BYPASS_MODE=true`), clients should fall back to calling the LLM provider directly:

1. Client calls `/v1/health` and checks the `bypass_url` field
2. If proxy returns HTTP 503 or 504, client redirects requests to `bypass_url`
3. `bypass_url` is configured via `PRIMARY_PROVIDER_DIRECT_URL` env var

**Implementation pattern:**

```python
try:
    response = httpx.post(f"{PROXY_URL}/v1/chat/completions", json=payload)
    if response.status_code in (503, 504):
        raise ProxyUnavailable()
except (httpx.ConnectError, ProxyUnavailable):
    # Fall back to direct provider access
    health = httpx.get(f"{PROXY_URL}/v1/health").json()
    response = httpx.post(
        f"{health['bypass_url']}/v1/chat/completions",
        json=payload,
        headers={"Authorization": f"Bearer {API_KEY}"}
    )
```

**Note:** When bypassing the proxy, clients lose all incident detection, circuit breaking, and fallback capabilities. Use bypass mode only as a last resort.

---

## Fallback Capacity

### Capacity Planning Warning

When the primary model's circuit opens, all traffic shifts to fallback models. Operators must ensure fallback models have sufficient quota to absorb the full primary traffic load:

- **Rate limits:** Fallback provider rate limits must accommodate primary traffic volume
- **Concurrency:** `FALLBACK_MAX_CONCURRENT_REQUESTS` (default 20) limits concurrent fallback requests to prevent thundering herd — adjust based on expected traffic
- **Cost:** Fallback models may have different pricing; budget for sustained fallback operation
- **Latency:** Fallback models may have different latency characteristics; adjust `FALLBACK_TIMEOUT_S` accordingly

### Monitoring

- `llm_proxy_active_requests{path="fallback"}` — current fallback concurrency
- `llm_proxy_request_total{status="fallback"}` — fallback request volume
- `X-Fallback-Throttled: true` header indicates requests rejected by fallback concurrency limit

### Recommendations

1. Provision fallback models with at least 50% of primary model capacity
2. Test failover scenarios regularly using chaos tests
3. Set up alerts on `llm_proxy_circuit_breaker_state` gauge transitions
4. Monitor fallback throttle rejections via `X-Fallback-Throttled` or 503 responses
