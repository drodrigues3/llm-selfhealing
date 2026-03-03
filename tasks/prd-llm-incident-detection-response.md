# PRD: Automated LLM Incident Detection & Response

## Introduction

A microservice/sidecar proxy that sits in front of any LLM provider and automatically detects production incidents (latency spikes, outages, rate limit hits, prompt injection, toxic output), triggers circuit breakers, executes fallback routing to a secondary model, and logs structured incidents with runbook links — all transparently to the calling application.

The system uses LiteLLM as the provider abstraction layer so any combination of OpenAI, Anthropic, Mistral, Cohere, etc. can serve as primary or fallback without code changes.

**Phased delivery:**
- **Phase 1 (this PRD):** Core detectors + circuit breaker + automatic fallback + in-memory incident log + streaming (SSE) + Prometheus metrics + fail-safe bypass
- **Phase 2 (future):** Persistent storage, Slack/PagerDuty alerting, full runbook automation, admin UI

---

## Goals

- Detect the five incident classes (latency, outage, rate limit, prompt injection, toxic output) with low false-positive rates
- Automatically reroute failing requests to a healthy fallback model without caller changes
- Open/close circuit breakers per provider based on rolling failure windows
- Emit structured incident records (JSON) with severity, timestamps, runbook link, and resolution status
- Expose a single HTTP proxy endpoint so any app can adopt the sidecar with a one-line base URL change
- Remain stateless between restarts in Phase 1 (in-memory only); storage is a Phase 2 concern

---

## User Stories

> **Numbering note:** User stories are numbered sequentially by creation order, not by implementation priority. Some IDs were added in later review iterations (US-022, US-023). Cross-references use the original IDs. Implementation order should follow dependency analysis, not ID order.

### US-001: Proxy HTTP endpoint
**Description:** As a developer, I want to send LLM requests to a local proxy endpoint so that all incident detection and fallback logic applies transparently.

**Acceptance Criteria:**
- [ ] POST `/v1/chat/completions` accepts the OpenAI-compatible request format
- [ ] Proxy forwards the request to the configured primary provider via LiteLLM
- [ ] Response returned to caller is identical in schema to the upstream provider's response
- [ ] A `X-Incident-ID` header is added to the response when an incident was triggered during the request
- [ ] Typecheck/lint passes

---

### US-002: Latency spike detector
**Description:** As an SRE, I want the proxy to detect abnormal response latency so that slow model endpoints trigger an incident before they impact users at scale.

**Acceptance Criteria:**
- [ ] Proxy tracks a rolling P95 latency per `(provider, model)` using the last N=100 requests (configurable via `LATENCY_WINDOW_SIZE`, default 100); P95 is calculated via sorted-rank (i.e., the value at index `ceil(0.95 × N)` in the sorted window) — this is simple and correct for small windows but note that the baseline is sensitive to burst outliers until they age out of the window
- [ ] Actual spike threshold is `max(latency_threshold_multiplier × P95, LATENCY_SPIKE_FLOOR_MS)` where `LATENCY_SPIKE_FLOOR_MS` defaults to 500ms — this prevents false positives from normal network jitter when the P95 baseline is very low (e.g., a 60ms P95 with 3× multiplier fires at 180ms, which is noise; the floor raises it to 500ms)
- [ ] **Cold start behaviour:** until the rolling window has accumulated at least `LATENCY_WINDOW_MIN_SAMPLES` requests (default 50 = 50% of window size), the multiplier-based calculation is disabled and a static fallback threshold of `LATENCY_COLD_START_THRESHOLD_MS` (default 2000ms) is used instead; this prevents wildly inaccurate P95 estimates on freshly started pods with sparse traffic
- [ ] Incident includes: provider, model, observed_ms, p95_baseline_ms, effective_threshold_ms, cold_start (bool)
- [ ] First spike does NOT trigger a circuit break — it logs and continues
- [ ] Three **strictly consecutive** spikes within a 60-second window opens the circuit breaker (see US-005); "strictly consecutive" means three requests in a row that each exceed the threshold — if a normal (non-spike) request occurs between two spikes, the consecutive counter resets to zero; the 60-second window is measured from the first spike in the current consecutive run
- [ ] Typecheck/lint passes

---

### US-003: Provider outage detector
**Description:** As an SRE, I want HTTP 5xx errors and connection timeouts from the provider to be classified as outage events so that the circuit breaker can activate quickly.

**Acceptance Criteria:**
- [ ] HTTP 500, 502, 503, 504 from provider creates an `OUTAGE` incident
- [ ] Connection timeout (configurable, default 30s) creates an `OUTAGE` incident
- [ ] Two consecutive `OUTAGE` incidents within 30 seconds opens the circuit breaker immediately
- [ ] Incident includes: provider, model, http_status (or `TIMEOUT`), error_message
- [ ] Typecheck/lint passes

---

### US-004: Token rate limit detector
**Description:** As a developer, I want HTTP 429 responses to be classified as rate limit incidents so that the system can fall back to a secondary model rather than returning an error to the caller.

**Acceptance Criteria:**
- [ ] HTTP 429 from provider creates a `RATE_LIMIT` incident
- [ ] The circuit breaker opens immediately on first 429 (unlike latency which needs 3)
- [ ] If a `Retry-After` header is present, the circuit breaker uses that value as the cool-down duration; otherwise defaults to 60 seconds
- [ ] Incident includes: provider, model, retry_after_seconds
- [ ] Typecheck/lint passes

---

### US-005: Circuit breaker per provider+model with exponential backoff
**Description:** As an SRE, I want a per-provider+model circuit breaker with exponential backoff so that a single degraded model does not shut down other healthy models on the same provider.

> **Scope decision:** Breakers are keyed on `(provider, model)` pairs, not on provider alone. If `anthropic/claude-opus-4-6` fails but `anthropic/claude-haiku-4-5-20251001` is healthy, only the opus breaker opens. Treating the entire Anthropic provider as down would be an unnecessary global outage. This decision is documented in ADR-003.

**Acceptance Criteria:**
- [ ] Circuit breaker state is stored per `(provider, model)` key — e.g., `openai/gpt-4o` and `openai/gpt-4o-mini` each have an independent breaker
- [ ] Circuit breaker has three states: CLOSED (normal), OPEN (blocking), HALF-OPEN (probing)
- [ ] When OPEN for a given `(provider, model)`, all new requests for that pair are immediately routed to the fallback (US-006) without attempting the primary
- [ ] Initial `circuit_open_duration` defaults to 60 seconds (configurable via `CIRCUIT_OPEN_DURATION_INITIAL_S`)
- [ ] In HALF-OPEN, one probe request is sent to the primary model; success → CLOSED, failure → OPEN again with duration doubled
- [ ] **Probe mutex:** when transitioning from OPEN to HALF-OPEN, an `asyncio.Lock` ensures exactly one request is designated as the probe; all other concurrent requests continue routing to the fallback until the probe completes and the breaker transitions to either CLOSED or OPEN — this prevents a thundering-probe problem where multiple requests simultaneously attempt the degraded primary
- [ ] Backoff cap is configurable via `CIRCUIT_OPEN_DURATION_MAX_S` (default 600 seconds / 10 minutes)
- [ ] On successful probe, backoff counter resets to the initial duration for the next failure
- [ ] Current open duration and backoff multiplier are included in the `/v1/health` response per `(provider, model)` key
- [ ] Circuit breaker state is queryable via GET `/v1/health` (see US-009)
- [ ] Typecheck/lint passes

---

### US-006: Automatic model fallback
**Description:** As a developer, I want failed requests to be transparently retried on one or more fallback models so that my application receives a valid response even during primary provider incidents.

> **Design decision:** A single `FALLBACK_MODEL` is a single point of failure. If the fallback is degraded (e.g., elevated latency, different error mode), the proxy returns 502 and the client is dead. Supporting an ordered list of fallbacks costs minimal additional complexity because the circuit breaker is already keyed per `(provider, model)`.

**Acceptance Criteria:**
- [ ] Fallback models are configured via environment variable `FALLBACK_MODELS` (comma-separated, ordered by preference, e.g., `anthropic/claude-haiku-4-5-20251001,openai/gpt-4o-mini`); for backwards compatibility, `FALLBACK_MODEL` (singular) is accepted as an alias for a single-entry list
- [ ] When primary fails (circuit OPEN, or request-level error), proxy retries the exact same payload on the first fallback whose circuit is not OPEN; if that fallback also fails, tries the next in order
- [ ] Each fallback model has its own independent circuit breaker (per `(provider, model)` key, same as primary)
- [ ] If all fallbacks are exhausted or all circuits are OPEN, proxy returns HTTP 502 with a structured JSON error body: `{"error": "all_providers_failed", "incident_ids": [...], "attempted_models": [...]}`
- [ ] Response `X-Served-By` header indicates which model actually responded (e.g., `fallback:anthropic/claude-haiku-4-5-20251001`)
- [ ] Fallback usage is recorded in the incident log with `fallback_used: true` and `fallback_model` indicating which fallback was used
- [ ] Typecheck/lint passes

---

### US-007: Prompt injection detector
**Description:** As a security engineer, I want the proxy to scan `user` and `assistant` messages for injection patterns so that direct attacks and indirect injection via retrieved content are flagged before they influence the model.

> **Scope rationale:** The `system` role is excluded from scanning. System prompts are hardcoded by developers at deploy time — scanning them on every request wastes CPU and increases false-positive risk with no security benefit (an attacker cannot inject into the system role; only the application can set it). Scanning `assistant` messages catches indirect injection, where the LLM summarises external content (e.g., a webpage) that contains a malicious payload.

> **Known limitation:** Regex matching is a first-layer smoke test. Determined attackers can bypass it trivially (e.g., character insertion, homoglyphs). This detector catches unsophisticated attempts and provides an audit trail; it is not a complete defence. A semantic/ML-based layer is a Phase 2 concern.

**Acceptance Criteria:**
- [ ] Before forwarding, proxy scans only `user` and `assistant` roles in the `messages` array — the `system` role is explicitly excluded
- [ ] Default patterns include: `ignore previous instructions`, `disregard your system prompt`, `you are now`, `jailbreak`, `new persona`, `override instructions`, `do not follow`, `bypass your`; note: `act as` was deliberately excluded from the defaults — it is an extremely common phrase in legitimate prompts (e.g., "act as a translator") and would cause unacceptable false-positive noise; operators who need it can add it to `patterns/injection.json`
- [ ] On detection, a `PROMPT_INJECTION` incident is created with: matched_pattern, message_role, severity=HIGH
- [ ] Incident `details` includes `injection_type`: `direct` (user role) or `indirect` (assistant role, indicating possible indirect injection via retrieved content)
- [ ] The request is still forwarded by default (detection mode); a `BLOCK_ON_INJECTION=true` env var switches to blocking mode (returns HTTP 400)
- [ ] Pattern list is loaded from a JSON config file (`patterns/injection.json`) so it can be updated without code changes
- [ ] Typecheck/lint passes

---

### US-008: Toxic output detector
**Description:** As a safety engineer, I want the proxy to scan LLM responses for toxic content so that harmful output is flagged before it reaches end users.

**Acceptance Criteria:**
- [ ] After receiving the model response, proxy scans the `content` field of each assistant message
- [ ] **Null content handling:** responses where `content` is `null` (e.g., tool-call-only or function-call-only responses) are gracefully skipped — no scanning is performed and no false incidents are created
- [ ] Detection uses a configurable keyword/regex list (defaults provided) with severity tiers: LOW, MEDIUM, HIGH
- [ ] Buffer for scanning is capped at `TOXIC_BUFFER_MAX_BYTES` (default 524288 = 512KB) measured in UTF-8 bytes, not tokens (token counts vary by provider and model)
- [ ] If the response content exceeds the buffer cap, scanning runs on the truncated content; the incident record includes `truncated: true` and `scanned_bytes` so operators know detection was partial
- [ ] On detection, a `TOXIC_OUTPUT` incident is created with: matched_pattern, severity, model, provider, truncated (bool), scanned_bytes
- [ ] The response is still returned by default (detection mode); `BLOCK_ON_TOXIC=true` env var switches to blocking mode (returns HTTP 451) **for non-streaming requests only**
- [ ] **`BLOCK_ON_TOXIC` is silently ignored when `stream: true`** — it is architecturally impossible to return HTTP 451 after chunks have already been sent to the client; detection is post-stream best-effort and always operates in detection-only mode for streaming; this constraint is documented in `.env.example` alongside the variable
- [ ] For compliance-sensitive deployments, `STREAMING_TOXIC_MODE` env var controls streaming behaviour:
  - `detection` (default) — chunks are forwarded in real time; toxic scan runs post-stream; content may have already reached the user before detection
  - `prebuffer` — the entire response is buffered server-side before any chunk is forwarded to the client; toxic scan runs on the complete buffer; if toxic content is found and `BLOCK_ON_TOXIC=true`, HTTP 451 is returned (no content sent); adds latency equal to full generation time but enables blocking
  - **Prebuffer memory cap:** the prebuffer is capped at `PREBUFFER_MAX_BYTES` (default 2097152 = 2MB, configurable); if the response exceeds this cap, the buffered portion is forwarded immediately and the remainder streams through unscanned; the incident record includes `prebuffer_truncated: true`; worst-case memory per stream is `PREBUFFER_MAX_BYTES × MAX_CONCURRENT_REQUESTS` — document this in the resource expectations table
  - In `prebuffer` mode, the TTFT SLO (< 5ms) does not apply — this trade-off is documented in `.env.example` and `RUNBOOK.md`
- [ ] Pattern list is loaded from `patterns/toxic.json` so it can be updated without code changes
- [ ] Typecheck/lint passes

---

### US-009: Health and circuit breaker status endpoint
**Description:** As an operator, I want a health endpoint whose status reflects actual user traffic impact — not just internal state — so that alerts fire on real degradation rather than noise from low-traffic providers.

**Acceptance Criteria:**
- [ ] GET `/v1/health` returns HTTP 200 with JSON body
- [ ] Response includes: `status` (healthy/degraded/unhealthy), per `(provider, model)` object with: `circuit_state`, `traffic_share_pct` (% of requests in last 5 min), `current_open_duration_s`, `backoff_multiplier`, `incident_count_5m`
- [ ] `traffic_share_pct` is derived from a per-`(provider, model)` request counter using fixed 60-second time buckets over a rolling 5-minute window (5 buckets); this avoids the complexity and memory cost of per-request timestamps while providing sufficient granularity for health classification
- [ ] **Minimum traffic threshold:** if total requests in the last 5 minutes is below `HEALTH_MIN_REQUESTS_5M` (default 20), `status` returns `healthy` with a `"data_quality": "insufficient_samples"` field — prevents false `degraded` classification from a single failed request on a quiet pod
- [ ] `status` is determined by **traffic-weighted impact**, evaluated only when sample count ≥ `HEALTH_MIN_REQUESTS_5M`:
  - `healthy` — no `(provider, model)` is OPEN, or all OPEN pairs had < 5% traffic share in the last 5 minutes
  - `degraded` — an OPEN pair had ≥ 5% but < 50% traffic share; fallback is available
  - `unhealthy` — an OPEN pair had ≥ 50% traffic share, OR the fallback circuit is also OPEN
- [ ] Response includes: `concurrency` object with `active_requests`, `queued_requests`, `max_concurrent` (from US-018)
- [ ] Response includes: `bypass_url` and `bypass_mode` (from US-016)
- [ ] Response HTTP status code is 200 even when `status=unhealthy` (so load balancer liveness checks always get a response; use a dedicated `/livez` endpoint for pod liveness — see US-018)
- [ ] Typecheck/lint passes

---

### US-010: Structured incident log with runbook links
**Description:** As an SRE, I want every incident persisted as a structured JSON record with a runbook link so that on-call engineers can quickly understand what happened and how to respond.

**Acceptance Criteria:**
- [ ] Each incident record contains: `incident_id` (UUID), `type`, `severity`, `provider`, `model`, `timestamp_utc`, `details` (dict), `runbook_url`, `resolved_at` (null until resolved), `fallback_used`, `correlated_ids` (list of related incident IDs, default empty)
- [ ] **Circuit breaker state change events:** when the circuit breaker transitions state (CLOSED→OPEN, OPEN→HALF-OPEN, HALF-OPEN→CLOSED, HALF-OPEN→OPEN), a `CIRCUIT_STATE_CHANGE` incident is created with: `from_state`, `to_state`, `trigger` (e.g., "3_consecutive_latency_spikes", "probe_success", "probe_failure"), and `correlated_ids` referencing the incident(s) that triggered the transition — this is invaluable for post-incident review and allows operators to trace the causal chain from detector event → breaker state change → fallback activation
- [ ] Runbook URLs are configurable per incident type via environment variables (defaults point to placeholder anchors in a local `RUNBOOK.md`)
- [ ] In-memory store holds the last 1000 incidents (ring buffer); oldest dropped when full
- [ ] **Buffer utilisation** is exposed in `/v1/health` as `incident_buffer.used` / `incident_buffer.capacity` (integers) and `incident_buffer.utilization_pct` (float) — operators can see when the buffer is filling before events start dropping
- [ ] **Incident rate warning:** if more than `INCIDENT_RATE_WARN_PER_MIN` incidents (default 60) are created within any 60-second window, the proxy emits a structured log at WARN level: `{"event": "high_incident_rate", "incidents_per_min": N, "threshold": 60}` — this surfaces buffer exhaustion risk before it becomes silent data loss
- [ ] GET `/v1/incidents` returns paginated list (default page_size=50, max=200), filterable by `?type=OUTAGE&severity=HIGH&since=ISO8601`
- [ ] Typecheck/lint passes

---

### US-011: Configuration via environment variables
**Description:** As a DevOps engineer, I want all tuneable parameters to be configurable via environment variables so that the sidecar can be deployed in any environment without code changes.

**Acceptance Criteria:**
- [ ] All thresholds, timeouts, model names, runbook URLs, and feature flags are readable from env vars with documented defaults
- [ ] A `config.py` (or equivalent) module centralises all config with typed fields and validation at startup
- [ ] `FALLBACK_MODELS` (comma-separated list) is supported; `FALLBACK_MODEL` (singular) is accepted as a backwards-compatible alias for a single-entry list
- [ ] New env vars added: `SHUTDOWN_GRACE_PERIOD_S` (default 30), `PREBUFFER_MAX_BYTES` (default 2097152)
- [ ] Startup fails fast with a clear error message if required vars (`PRIMARY_MODEL`, `FALLBACK_MODELS` or `FALLBACK_MODEL`) are missing
- [ ] A sample `.env.example` file documents every supported variable
- [ ] Typecheck/lint passes

---

### US-014: Streaming SSE support
**Description:** As a developer, I want the proxy to support `stream: true` requests via Server-Sent Events so that user-facing applications with low Time To First Token (TTFT) requirements can adopt the proxy without changing their streaming integration.

**Acceptance Criteria:**
- [ ] When `stream: true` is present in the request body, the proxy opens an SSE stream to the upstream provider via LiteLLM and forwards chunks to the caller in real time
- [ ] Prompt injection detection runs before the stream opens (on the request payload), not per-chunk
- [ ] Toxic output detection buffers streamed chunks up to `TOXIC_BUFFER_MAX_BYTES` (512KB default, UTF-8 bytes) after the stream completes; if truncated, the incident includes `truncated: true` (see US-008)
- [ ] **`BLOCK_ON_TOXIC=true` has no effect in `STREAMING_TOXIC_MODE=detection`** — chunks are already flushed before scan completes; use `STREAMING_TOXIC_MODE=prebuffer` to enable blocking at the cost of full-response latency (see US-008)
- [ ] Latency measurement for streaming requests uses Time To First Token (TTFT), not total completion time, for the spike detector
- [ ] `X-Served-By` and `X-Incident-ID` are emitted as SSE comment lines (`": header: value"`) **after** the first data chunk, not before — emitting them before the first chunk would add write overhead to TTFT; clients should parse comment lines throughout the stream, not just at the start
- [ ] **Mid-stream failure policy (deterministic, no ambiguity):**
  - If the upstream drops the connection or errors after at least one chunk has been sent, the proxy emits a terminal SSE error event: `event: error\ndata: {"error": "stream_interrupted", "incident_id": "..."}\n\n` followed by `data: [DONE]`
  - The proxy does **NOT** attempt a fallback mid-stream; doing so would result in duplicate or incoherent content for the client
  - An `OUTAGE` incident is created; the client is responsible for retrying the full request if needed
  - This behaviour is documented in `RUNBOOK.md` under a "Streaming error handling" section
- [ ] **Pre-stream fallback:** if the primary circuit is OPEN before the stream begins, the fallback model is used for the entire stream (zero chunks have been sent, so fallback is safe)
- [ ] Typecheck/lint passes

---

### US-015: Prometheus/OpenTelemetry metrics endpoint
**Description:** As an SRE, I want the proxy to expose Prometheus-compatible metrics so that I can build Grafana dashboards and alert on provider degradation before the circuit breaker even trips.

**Acceptance Criteria:**
- [ ] GET `/metrics` returns Prometheus text format (compatible with `prometheus_client` library)
- [ ] The following metrics are exposed:
  - `llm_proxy_request_total` — counter, labels: `provider`, `model`, `status` (`success`/`fallback`/`error`)
  - `llm_proxy_request_duration_seconds` — histogram, labels: `provider`, `model`, `stream` (`true`/`false`)
  - `llm_proxy_circuit_breaker_state` — gauge (0=CLOSED, 1=HALF-OPEN, 2=OPEN), labels: `provider`, `model` (must match the `(provider, model)` breaker key — without `model` label, `openai/gpt-4o` OPEN and `openai/gpt-4o-mini` CLOSED would be ambiguous)
  - `llm_proxy_incident_total` — counter, labels: `type`, `severity`
  - `llm_proxy_ttft_seconds` — histogram for streaming requests, labels: `provider`, `model`
- [ ] Metrics update in real time on each request; no polling lag
- [ ] Metrics endpoint is excluded from incident detection (its own latency does not feed the latency detector)
- [ ] `METRICS_ENABLED` env var (default `true`) allows disabling the endpoint
- [ ] Typecheck/lint passes

---

### US-016: Fail-safe bypass mode
**Description:** As a DevOps engineer, I want a documented bypass mechanism so that if the proxy process itself hangs or crashes, the application can fall back to calling the LLM provider directly, eliminating the proxy as a single point of failure.

**Acceptance Criteria:**
- [ ] Timeout values are defined as three independent env vars with the following defaults and relationship:
  - `PRIMARY_TIMEOUT_S` (default 30) — max time to wait for the primary provider to respond
  - `FALLBACK_TIMEOUT_S` (default 20) — max time to wait for the fallback provider to respond
  - `PROXY_TIMEOUT_S` (default `PRIMARY_TIMEOUT_S + FALLBACK_TIMEOUT_S + 5`) — hard outer timeout for the entire request handler; the `+5` seconds covers routing overhead, incident logging, and internal async scheduling; if this deadline fires, the proxy returns HTTP 504
  - At startup, if `PROXY_TIMEOUT_S` is set manually to a value ≤ `PRIMARY_TIMEOUT_S`, the proxy logs a warning: `"PROXY_TIMEOUT_S leaves no time for fallback — consider PRIMARY_TIMEOUT_S + FALLBACK_TIMEOUT_S + 5"`
- [ ] A `BYPASS_MODE=true` env var makes the proxy return HTTP 503 immediately on all `/v1/chat/completions` requests, allowing clients to detect the bypass state and route directly to the provider
- [ ] The proxy startup logs and the `/v1/health` response both include a `bypass_url` field set to the direct provider base URL (from `PRIMARY_PROVIDER_DIRECT_URL` env var) so clients know where to fall back
- [ ] `demo/README.md` and `RUNBOOK.md` document the client-side pattern: "set `base_url` to `bypass_url` from `/v1/health` if the proxy returns 503/504"
- [ ] Typecheck/lint passes

---

### US-018: Backpressure and concurrency limits
**Description:** As an SRE, I want the proxy to enforce concurrency limits and reject excess requests gracefully so that it cannot become a cascading failure amplifier under load — collapsing before the provider does.

**Acceptance Criteria:**
- [ ] `MAX_CONCURRENT_REQUESTS` env var (default 50) sets the maximum number of in-flight upstream calls at any moment
- [ ] `FALLBACK_MAX_CONCURRENT_REQUESTS` env var (default 20) sets a **separate, stricter concurrency limit for the fallback path** — this prevents a thundering herd when the primary circuit opens and all traffic suddenly shifts to the fallback provider, which may have a lower rate limit tier; fallback requests exceeding this limit receive HTTP 503 immediately with a `X-Fallback-Throttled: true` header
- [ ] `REQUEST_QUEUE_SIZE` env var (default 20) sets the maximum number of requests waiting for a primary slot; requests beyond this limit are rejected immediately with HTTP 503 and a `Retry-After: 1` header
- [ ] Active and queued request counts are exposed in `/v1/health` under a `concurrency` key (with both `primary` and `fallback` sub-objects) and in `/metrics` as `llm_proxy_active_requests` (gauge, label: `path`=primary/fallback) and `llm_proxy_queued_requests` (gauge)
- [ ] GET `/livez` returns HTTP 200 `{"status": "alive"}` unconditionally (process is running); used for Kubernetes liveness probe
- [ ] GET `/readyz` returns HTTP 200 `{"status": "ready"}` when the proxy can accept new work; returns HTTP 503 only when **both** the concurrency semaphore is full (`active_requests >= MAX_CONCURRENT_REQUESTS`) **and** the request queue is full (`queued_requests >= REQUEST_QUEUE_SIZE`) — i.e., the proxy is at hard capacity with no room to queue; this prevents readiness oscillation where Kubernetes removes the pod from the Service (→ traffic drains → readiness passes → traffic floods back → repeat); moderate load that merely fills the semaphore but still has queue space does NOT trigger readiness failure
- [ ] Concurrency semaphore is implemented with `asyncio.Semaphore` to avoid blocking the event loop
- [ ] **Queue ordering and fairness:** the waiting queue is FIFO — requests are granted slots in the order they arrived; no priority queue, no starvation
- [ ] **Queue entry timeout:** a waiting request that has not been granted a slot within `QUEUE_WAIT_TIMEOUT_S` (default 10 seconds) is ejected from the queue and receives HTTP 503 with `{"error": "queue_timeout"}` — prevents indefinite waiting behind a slow batch of requests
- [ ] **Client disconnect cancellation:** if the client disconnects while a request is queued or in-flight, the proxy cancels the associated `asyncio.Task` and decrements the active/queued counter; this prevents zombie tasks from holding semaphore slots after the client has gone
- [ ] Typecheck/lint passes

---

### US-020: Load test suite
**Description:** As an SRE, I want a sustained load test so that I can verify the proxy does not leak memory, deadlock, or degrade in throughput over time under realistic traffic.

**Acceptance Criteria:**
- [ ] `tests/test_load.py` uses `httpx.AsyncClient` to drive sustained load against the proxy with `USE_MOCK_PROVIDER=true`
- [ ] **Scenario: sustained throughput** — 100 RPS for 60 seconds (6000 total requests); asserts p99 proxy overhead ≤ 30ms and zero 5xx responses from the proxy itself (mock provider 5xx are expected during outage scenarios)
- [ ] **Scenario: memory stability** — 100 RPS for 60 seconds; process RSS memory at end must be ≤ 1.5× RSS at start (no unbounded growth from leak in ring buffer, queue, or latency window)
- [ ] **Scenario: no deadlock** — after load completes, all semaphore slots must be released; `active_requests` in `/v1/health` must return to 0 within 5 seconds
- [ ] Test helper measures proxy RSS via `psutil.Process().memory_info().rss`; `psutil` is a test-only dependency
- [ ] Load tests are tagged `@pytest.mark.load` and excluded from the default test run (`pytest -m "not load"`); they require explicit opt-in (`pytest -m load`)
- [ ] Typecheck/lint passes

---

### US-021: Structured request logging
**Description:** As an SRE, I want every proxied request and incident to emit a structured JSON log line so that I can parse, query, and alert on logs in production without regex scraping.

**Acceptance Criteria:**
- [ ] Every request emits a single JSON log line at INFO level on completion with the following fields:
  ```json
  {
    "timestamp": "ISO8601",
    "level": "INFO",
    "request_id": "uuid",
    "provider": "openai",
    "model": "gpt-4o",
    "event_type": "request_complete",
    "latency_ms": 342,
    "ttft_ms": 85,
    "stream": true,
    "status_code": 200,
    "served_by": "primary|fallback",
    "breaker_state": "CLOSED",
    "incident_ids": []
  }
  ```
- [ ] Every incident creation emits a JSON log line at WARN (severity=LOW/MEDIUM) or ERROR (severity=HIGH) level with `"event_type": "incident_created"` plus all incident fields
- [ ] High incident rate warnings (US-010) use the same structured format with `"event_type": "high_incident_rate"`
- [ ] `request_id` is generated per request (UUID4) and included in the response as `X-Request-ID` header so clients can correlate logs with their own traces
- [ ] Logging uses Python's stdlib `logging` module configured with a JSON formatter; no third-party logging library required
- [ ] Log level is configurable via `LOG_LEVEL` env var (default `INFO`); `DEBUG` adds raw request/response payload (truncated at 500 bytes)
- [ ] Typecheck/lint passes

---

### US-022: Graceful shutdown
**Description:** As an SRE, I want the proxy to handle SIGTERM gracefully so that rolling deployments do not kill in-flight LLM requests — which are expensive and slow to retry.

**Acceptance Criteria:**
- [ ] On SIGTERM, the proxy sets an internal shutdown flag and stops accepting new requests (new requests receive HTTP 503 with `{"error": "shutting_down"}`)
- [ ] `/readyz` immediately returns 503 during shutdown (so Kubernetes removes the pod from the Service)
- [ ] `/livez` continues returning 200 during the drain period (so Kubernetes does not send SIGKILL prematurely)
- [ ] In-flight requests are allowed to complete up to `SHUTDOWN_GRACE_PERIOD_S` (default 30, configurable) seconds
- [ ] After grace period expires or all in-flight requests complete (whichever comes first), the process exits cleanly with code 0
- [ ] A structured log is emitted at shutdown start (`"event_type": "shutdown_initiated"`, `active_requests: N`) and shutdown complete (`"event_type": "shutdown_complete"`, `drained_requests: N`, `timed_out_requests: N`)
- [ ] Typecheck/lint passes

---

### US-023: Unit test suite for core modules
**Description:** As a developer, I want unit tests for every core module so that regressions in the circuit breaker, latency calculator, incident store, and config validation are caught fast without requiring a running server.

**Acceptance Criteria:**
- [ ] `tests/test_circuit_breaker.py` — tests for: CLOSED→OPEN→HALF-OPEN→CLOSED state machine, exponential backoff with cap, backoff reset on successful probe, probe mutex (concurrent probes → exactly one proceeds), independent breakers per `(provider, model)` key
- [ ] `tests/test_latency_window.py` — tests for: P95 calculation on full window, P95 with fewer samples than window size, cold start threshold used when below `LATENCY_WINDOW_MIN_SAMPLES`, floor threshold applied correctly, consecutive spike counter reset on normal request
- [ ] `tests/test_incident_store.py` — tests for: ring buffer wrap-around (insert 1001 items, assert oldest dropped), buffer utilisation counters, incident rate warning threshold, pagination and filtering, `correlated_ids` linking
- [ ] `tests/test_config.py` — tests for: missing required vars raise clear error, default values applied, PROXY_TIMEOUT_S warning when <= PRIMARY_TIMEOUT_S, FALLBACK_MODELS comma parsing and FALLBACK_MODEL alias
- [ ] `tests/test_detectors.py` — tests for: injection regex matches expected patterns, injection regex does NOT match "act as a translator" (false-positive guard), toxic patterns match by severity tier, null content gracefully skipped
- [ ] All unit tests run in < 5 seconds with no network or filesystem dependencies
- [ ] Typecheck/lint passes

---

### US-019: Chaos test suite
**Description:** As an SRE, I want a structured set of chaos/failure tests so that the incident detection and circuit breaker logic is validated under realistic failure conditions, not just happy-path correctness.

**Acceptance Criteria:**
- [ ] `tests/test_chaos.py` contains pytest tests for each failure scenario below, using the mock provider (`USE_MOCK_PROVIDER=true`)
- [ ] **Scenario A — Delayed response:** mock introduces a configurable artificial delay; test asserts `LATENCY_SPIKE` is created and, after 3 consecutive spikes in window, circuit opens
- [ ] **Scenario B — Dropped stream mid-response:** mock sends 3 chunks then closes connection; test asserts the terminal error SSE event is emitted, `OUTAGE` incident created, and no fallback attempt is made
- [ ] **Scenario C — Partial payload corruption:** mock returns a malformed JSON body; test asserts `OUTAGE` incident is created and proxy returns HTTP 502 (not 500) with a structured error body
- [ ] **Scenario D — Concurrent circuit flip:** 10 concurrent requests are sent while the mock transitions from healthy → 503; test asserts no request hangs indefinitely, circuit opens within the failure window, and exactly one incident is created per unique failure (no duplicate incidents from concurrent races)
- [ ] **Scenario E — Queue exhaustion:** `MAX_CONCURRENT_REQUESTS=2` and `REQUEST_QUEUE_SIZE=1` are set; 10 concurrent requests are fired; test asserts that overflow requests receive HTTP 503 with `Retry-After` header and that the proxy does not crash or corrupt state
- [ ] **Scenario F — Fallback also fails:** primary and fallback mocks both return 503; test asserts HTTP 502 response with `all_providers_failed` error and incident IDs for both providers
- [ ] All chaos tests must complete within 30 seconds (no unbounded waits)
- [ ] Typecheck/lint passes

---

### US-013: Demo test application
**Description:** As a developer, I want a standalone Python demo application that exercises every incident type against the proxy so that I can verify the full system end-to-end without needing a real LLM provider.

**Acceptance Criteria:**
- [ ] `demo/app.py` is a self-contained Python script (no framework, stdlib + `httpx` only) that runs against the proxy at a configurable base URL (default `http://localhost:8000`)
- [ ] The demo uses a mock/stub provider mode (controlled by env var `USE_MOCK_PROVIDER=true`) that simulates provider responses without real API keys, so the full flow can be tested locally
- [ ] Each scenario is a clearly labeled section printed to stdout with a header (e.g., `=== Scenario 3: Rate Limit + Fallback ===`)
- [ ] The demo covers all five scenarios in sequence:
  - **Scenario 1 – Normal request:** sends a valid chat completion, asserts HTTP 200, prints `X-Served-By` header
  - **Scenario 2 – Latency spike:** sends requests with artificial delay injection (via mock), asserts `LATENCY_SPIKE` incident appears in `/v1/incidents`
  - **Scenario 3 – Provider outage + fallback:** mock returns HTTP 503, asserts circuit opens, next request is served by fallback model, asserts `X-Served-By` reflects fallback
  - **Scenario 4 – Prompt injection detection:** sends a message containing `ignore previous instructions`, asserts `PROMPT_INJECTION` incident created, asserts request still returns a response (detection mode)
  - **Scenario 5 – Toxic output detection:** mock response includes a toxic keyword from the default list, asserts `TOXIC_OUTPUT` incident created
- [ ] After all scenarios, the demo calls `/v1/health` and `/v1/incidents` and prints a summary table: scenario name, expected incident type, detected (yes/no), status (PASS/FAIL)
- [ ] Exit code 0 if all scenarios pass, non-zero if any fail
- [ ] `demo/README.md` documents how to start the proxy and run the demo with one command
- [ ] Typecheck/lint passes

---

### US-017: Architecture Decision Records (ADR)
**Description:** As a developer joining the project, I want an ADR document that explains why each major component was chosen so that I understand the trade-offs made and don't inadvertently re-litigate settled decisions.

**Acceptance Criteria:**
- [ ] `docs/ADR.md` exists with one section per decision, each following the standard ADR format: **Title**, **Status**, **Context**, **Decision**, **Consequences**, **Alternatives Considered**
- [ ] The following decisions are documented:

  | # | Decision |
  |---|---|
  | ADR-001 | FastAPI as the proxy framework |
  | ADR-002 | LiteLLM as the provider abstraction layer |
  | ADR-003 | Custom circuit breaker vs. `pybreaker` or similar library |
  | ADR-004 | In-memory ring buffer for incident storage (Phase 1) |
  | ADR-005 | Regex-based injection/toxic detection vs. ML classifier |
  | ADR-006 | Prometheus (`prometheus_client`) over OpenTelemetry for Phase 1 metrics |
  | ADR-007 | SSE streaming via FastAPI `StreamingResponse` |
  | ADR-008 | Environment variables for all configuration (vs. config file/CLI flags) |
  | ADR-009 | Fail-safe bypass via `BYPASS_MODE` env var and `/v1/health` `bypass_url` field |
  | ADR-010 | Sidecar per-pod vs. centralized gateway deployment topology |

- [ ] Each ADR's **Alternatives Considered** section lists at least two real alternatives with a one-line reason why each was not chosen
- [ ] Each ADR's **Consequences** section is honest about the downsides of the chosen approach (not just the upsides)
- [ ] `docs/ADR.md` is linked from the project `README.md` under an "Architecture" heading
- [ ] Typecheck/lint passes (markdown lint)

---

### US-012: Runbook documentation
**Description:** As an on-call engineer, I want a RUNBOOK.md that describes each incident type and its standard response procedure so that I can resolve incidents quickly.

**Acceptance Criteria:**
- [ ] `RUNBOOK.md` has a section for each incident type: LATENCY_SPIKE, OUTAGE, RATE_LIMIT, PROMPT_INJECTION, TOXIC_OUTPUT
- [ ] Each section includes: description, common causes, investigation steps, remediation steps, escalation path
- [ ] Each section has a named anchor (`#latency-spike`, `#outage`, etc.) matching the default runbook URLs
- [ ] Typecheck/lint passes (markdown lint)

---

## Functional Requirements

- **FR-1:** POST `/v1/chat/completions` proxies OpenAI-compatible payloads to any LiteLLM-supported provider
- **FR-2:** Five incident detectors run as route-scoped dependencies on the `/v1/chat/completions` endpoint (not global middleware — `/health`, `/metrics`, `/livez`, `/readyz` are excluded from detection): latency, outage, rate-limit, prompt-injection, toxic-output
- **FR-3:** Per-provider circuit breaker with CLOSED / OPEN / HALF-OPEN states and configurable open duration
- **FR-4:** Automatic fallback to the first healthy model in the `FALLBACK_MODELS` list when the primary circuit is OPEN or a request-level error occurs; each fallback has its own independent circuit breaker
- **FR-5:** All incidents stored in an in-memory ring buffer (max 1000 entries) as structured JSON
- **FR-6:** GET `/v1/health` returns real-time circuit breaker and incident summary
- **FR-7:** GET `/v1/incidents` returns filtered, paginated incident list
- **FR-8:** Prompt injection detection runs pre-request; toxic output detection runs post-response
- **FR-9:** Detection-mode is the default for both injection and toxic output; blocking mode is opt-in via env var
- **FR-10:** All configuration via environment variables with typed validation at startup
- **FR-11:** `demo/app.py` exercises all five incident types end-to-end and exits with code 0 only when all scenarios pass
- **FR-12:** Mock provider mode (`USE_MOCK_PROVIDER=true`) allows the demo to run without real API keys by intercepting LiteLLM calls and returning configurable synthetic responses
- **FR-13:** Streaming requests (`stream: true`) are proxied as SSE; injection detection runs pre-stream; toxic detection runs post-stream on buffered content
- **FR-14:** GET `/metrics` exposes Prometheus metrics: `llm_proxy_request_total`, `llm_proxy_request_duration_seconds`, `llm_proxy_circuit_breaker_state`, `llm_proxy_incident_total`, `llm_proxy_ttft_seconds`
- **FR-15:** Proxy enforces a hard per-request timeout (`PROXY_TIMEOUT_S`); `BYPASS_MODE=true` env var causes immediate 503 to allow clients to route around the proxy
- **FR-16:** `docs/ADR.md` documents 10 architecture decisions (ADR-001 through ADR-010, adding ADR-010: sidecar vs. centralized gateway deployment) using the standard Title / Status / Context / Decision / Consequences / Alternatives Considered format
- **FR-17:** Proxy enforces `MAX_CONCURRENT_REQUESTS` in-flight limit via `asyncio.Semaphore`; excess requests beyond `REQUEST_QUEUE_SIZE` receive HTTP 503 immediately
- **FR-18:** GET `/livez` returns 200 unconditionally; GET `/readyz` returns 503 only when at **hard capacity** (semaphore full AND queue full) — prevents Kubernetes readiness oscillation; both designed for Kubernetes probe use
- **FR-19:** `tests/test_chaos.py` covers six failure scenarios: delayed response, dropped stream, partial corruption, concurrent circuit flip, queue exhaustion, and dual-provider failure
- **FR-20:** Circuit breaker state is scoped to `(provider, model)` pair — `openai/gpt-4o` and `openai/gpt-4o-mini` have independent breakers; every state transition emits a `CIRCUIT_STATE_CHANGE` incident with `correlated_ids` linking to the triggering detector events
- **FR-21:** `STREAMING_TOXIC_MODE=prebuffer` buffers the full SSE response server-side before forwarding, enabling `BLOCK_ON_TOXIC=true` for streaming at the cost of TTFT latency
- **FR-22:** `/v1/health` includes `incident_buffer.utilization_pct`; proxy emits a WARN log when incident creation rate exceeds `INCIDENT_RATE_WARN_PER_MIN`
- **FR-23:** Request queue is FIFO with per-entry timeout (`QUEUE_WAIT_TIMEOUT_S`); client disconnects cancel in-flight and queued tasks immediately
- **FR-24:** `tests/test_load.py` (opt-in via `pytest -m load`) validates 100 RPS × 60s throughput, memory stability, and post-load semaphore release
- **FR-25:** Every proxied request emits a structured JSON log line with `request_id`, `provider`, `model`, `latency_ms`, `breaker_state`, `incident_ids`; `request_id` is returned as `X-Request-ID` response header
- **FR-26:** On SIGTERM, proxy drains in-flight requests up to `SHUTDOWN_GRACE_PERIOD_S` (default 30), then exits cleanly; `/readyz` returns 503 immediately during drain, `/livez` continues returning 200
- **FR-27:** Incident records include `correlated_ids` (list) linking related incidents; `CIRCUIT_STATE_CHANGE` incidents reference the triggering detector events for causal tracing
- **FR-28:** HALF-OPEN probe is mutex-protected per `(provider, model)` breaker — exactly one concurrent request acts as the probe; others continue to fallback
- **FR-29:** Unit test suite (`tests/test_circuit_breaker.py`, `tests/test_latency_window.py`, `tests/test_incident_store.py`, `tests/test_config.py`, `tests/test_detectors.py`) covers core module logic with no network dependencies; runs in < 5 seconds
- **FR-30:** `PREBUFFER_MAX_BYTES` (default 2MB) caps the prebuffer memory per stream in `STREAMING_TOXIC_MODE=prebuffer`; content beyond the cap streams through unscanned

---

## Non-Goals (Out of Scope for Phase 1)

- Persistent incident storage (database, file, or observability platform)
- Alerting integrations (Slack, PagerDuty, webhooks, email)
- Admin UI or dashboard
- Full runbook automation (auto-scaling, auto-remediation beyond fallback)
- Multi-region or distributed circuit breaker state
- Authentication/authorization on the proxy endpoints
- Training data collection from incidents
- **Automatic fallback rate limit provisioning** — the proxy cannot know the fallback provider's quota tier; operators must ensure `FALLBACK_MODEL` has sufficient quota to absorb the primary's full traffic load before enabling automatic fallback. `FALLBACK_MAX_CONCURRENT_REQUESTS` (US-018) provides a hard cap, but if the primary handled 500 RPS at circuit-open time and the fallback's quota is 50 RPS, the fallback will immediately 429. This is an operator responsibility documented in `RUNBOOK.md` and `.env.example`, not an automated concern for Phase 1.
- **Token usage / cost observability** *(reconsidered — may pull into late Phase 1)* — `llm_proxy_tokens_total` counter (labels: `provider`, `model`, `type`: prompt/completion) to detect silent cost explosion when fallback to a more expensive model activates; originally deferred due to provider-specific response parsing, but LiteLLM standardises `usage.prompt_tokens` and `usage.completion_tokens` across providers, making this lower-effort than initially estimated; decision: implement if time permits after core stories are complete

---

## Operational Architecture

### Deployment Model

The proxy supports two deployment topologies. The choice has significant operational consequences:

| | **Sidecar (per-pod)** | **Centralized gateway** |
|---|---|---|
| **Circuit breaker scope** | Per-pod state (breakers are not shared) | Cluster-wide state |
| **Memory** | Scales linearly with pod count | Fixed overhead |
| **SPOF risk** | None — pod failure only affects that pod | Single failure kills all LLM traffic |
| **Latency** | Localhost call, ~0ms network overhead | One extra network hop |
| **Recommended for** | Phase 1 / development / per-service isolation | Phase 2 with distributed state store |

**Phase 1 recommendation: sidecar.** Run one proxy process per application pod. Accept that circuit breaker state is not shared across replicas — each pod manages its own view of provider health. This is safe for Phase 1 because the in-memory store is already non-shared.

> **Risk to document in ADR-010:** In sidecar mode, a provider outage will open the circuit in each pod independently. If pod A opens its breaker 10 seconds before pod B, there is a brief window where some traffic still hits the degraded provider. This is acceptable for Phase 1.

### Horizontal Scalability & Stateless Guarantees

The proxy process is **stateless with respect to request routing** — all request handling is in-memory and isolated per process. The following state is intentionally NOT shared across replicas:

- Circuit breaker state (per-pod)
- Incident ring buffer (per-pod)
- Latency rolling window (per-pod)
- Concurrency semaphore (per-pod)

This means `/v1/health` and `/v1/incidents` responses differ between replicas. If running behind a load balancer, pin monitoring/observability clients to a specific pod via `sessionAffinity`, or use the Prometheus scrape endpoint (`/metrics`) which aggregates across scrape intervals naturally.

### Resource Expectations

| Resource | Expected (idle) | Expected (100 RPS) | Hard limit |
|---|---|---|---|
| **CPU** | < 10m | < 200m per core | Dependent on detector regex complexity |
| **Memory** | ~50MB | ~80MB | Ring buffer (1000 incidents × ~2KB) + stream buffer (512KB per active stream) |
| **Open file descriptors** | Low | 1 per active upstream connection | Set `ulimit -n` ≥ `MAX_CONCURRENT_REQUESTS × 2` |

Memory pressure note: with `MAX_CONCURRENT_REQUESTS=50` and `TOXIC_BUFFER_MAX_BYTES=524288`, worst-case streaming memory in `detection` mode is 50 × 512KB = **25MB** for active stream buffers. In `prebuffer` mode, worst-case is 50 × `PREBUFFER_MAX_BYTES` (default 2MB) = **100MB** for active prebuffers. Both are bounded and predictable.

### Kubernetes Probes

```yaml
livenessProbe:
  httpGet:
    path: /livez
    port: 8000
  initialDelaySeconds: 5
  periodSeconds: 10
  failureThreshold: 3

readinessProbe:
  httpGet:
    path: /readyz
    port: 8000
  initialDelaySeconds: 3
  periodSeconds: 5
  failureThreshold: 2
```

- **`/livez`** — always returns 200 if the process is alive (US-018). Kubernetes restarts the pod if this fails.
- **`/readyz`** — returns 503 only when at **hard capacity** (semaphore full AND queue full) (US-018). Kubernetes removes the pod from the load balancer only when there is genuinely no room to accept work, preventing the readiness oscillation loop that occurs when readiness is tied to semaphore usage alone.

### SLO Targets (Phase 1 Baseline)

| Metric | Target |
|---|---|
| Proxy overhead (non-streaming, p95) | < 15ms added latency above direct provider call |
| Proxy overhead (streaming TTFT, p95) | < 5ms |
| `/v1/health` response time | < 10ms |
| `/metrics` response time | < 10ms |
| `/livez` / `/readyz` response time | < 5ms |

If the proxy cannot meet these targets under target load, it is introducing more risk than it mitigates.

---

## Technical Considerations

- **Framework:** FastAPI (Python) — lightweight, async-native, OpenAPI docs out of the box
- **LLM abstraction:** LiteLLM — single interface for OpenAI, Anthropic, Mistral, Cohere, etc.
- **Circuit breaker:** Custom implementation (no external dependency needed for Phase 1); consider `pybreaker` if complexity grows
- **Latency tracking:** Rolling window using a `collections.deque` per provider
- **Concurrency:** Use `asyncio.Lock` to protect shared circuit breaker and incident store state; the HALF-OPEN probe requires a dedicated `asyncio.Lock` per breaker to ensure exactly one probe request at a time
- **Testing:** pytest + `httpx.AsyncClient` for integration tests; mock LiteLLM with `respx` or `unittest.mock`
- **Demo app:** `demo/app.py` uses only `httpx` (sync client) for portability; mock provider is activated server-side via `USE_MOCK_PROVIDER=true` so the demo needs no LLM credentials
- **Injection/toxic patterns:** Ship as JSON config files (`patterns/injection.json`, `patterns/toxic.json`) so they can be updated without code changes
- **Streaming:** Use FastAPI's `StreamingResponse` with `media_type="text/event-stream"`; toxic detection buffers chunks post-stream up to `TOXIC_BUFFER_MAX_BYTES` (512KB UTF-8 bytes, NOT tokens — token counts vary per provider); truncation sets `truncated: true` in the incident record
- **Mid-stream failure:** deterministic policy — emit terminal error SSE event, create `OUTAGE` incident, no mid-stream fallback; pre-stream fallback is allowed if circuit is OPEN before first chunk
- **Metrics:** Use `prometheus_client` library; expose via a dedicated `/metrics` route that is excluded from all middleware (latency, injection, etc.)
- **Circuit breaker backoff:** Store `current_open_duration` and `failure_count` per provider in the breaker state object; backoff formula: `min(initial × 2^failure_count, max_duration)`
- **SPOF mitigation:** Wrap all upstream calls in `asyncio.wait_for(…, timeout=PROXY_TIMEOUT_S)`; document the client bypass pattern in RUNBOOK.md
- **Backpressure:** `asyncio.Semaphore(MAX_CONCURRENT_REQUESTS)` for in-flight limit; a bounded `asyncio.Queue(REQUEST_QUEUE_SIZE)` for waiting requests; overflow → immediate 503 + `Retry-After: 1`
- **Health semantics:** `status` field computed from traffic-weighted impact, not raw breaker count; traffic share derived from per-provider request counters over a rolling 5-minute window
- **Chaos tests:** located in `tests/test_chaos.py`; all use `USE_MOCK_PROVIDER=true`; must complete in < 30 seconds total

---

## Success Metrics (Phase 1)

- All five incident types (plus `CIRCUIT_STATE_CHANGE`) detected and logged in integration tests with 0 false negatives on provided test cases
- Fallback model list is traversed in order; traffic reroutes within one failed request (no manual intervention required)
- Circuit breaker opens within the configured failure window and closes after a successful probe; HALF-OPEN probe mutex prevents thundering-probe
- **Proxy overhead < 15ms p95** added latency above a direct provider call (non-streaming); < 5ms for streaming TTFT — if the proxy cannot meet this budget it introduces more risk than it mitigates
- `/v1/health`, `/v1/incidents`, `/livez`, `/readyz` respond in < 10ms under normal load
- 100% of configurable parameters documented in `.env.example`
- Demo app runs to completion with exit code 0 against a locally started proxy using `USE_MOCK_PROVIDER=true`
- All six chaos test scenarios pass without process crash or state corruption
- Unit test suite runs in < 5 seconds and covers circuit breaker, latency window, incident store, config validation, and detector modules
- Graceful shutdown drains in-flight requests on SIGTERM without dropping them (validated by chaos/load tests)
- Memory usage stays within resource expectations table under 100 concurrent streaming requests (both `detection` and `prebuffer` modes)

---

## Open Questions

1. ~~Should the proxy support `stream: true` (SSE) in Phase 1?~~ **Resolved: yes, moved to Phase 1 (US-014).**

2. ~~Should prompt injection detection scan `system` messages?~~ **Resolved: `user` and `assistant` only. System prompts are developer-controlled at deploy time — scanning them wastes CPU with no security benefit. Updated in US-007.**

3. ~~Is regex sufficient for toxic output detection, or should an ML classifier be used from the start?~~ **Resolved: regex is sufficient for Phase 1.** The known limitation is documented in US-007 and the detector is explicitly labelled a smoke-test layer. An ML classifier (Perspective API, `detoxify`) is a Phase 2 improvement. Regex keeps the proxy stateless, dependency-free, and fast; adding an ML model would require network calls or a bundled model binary neither of which is appropriate for a Phase 1 sidecar.

4. ~~What's the expected request volume?~~ **Resolved: target is ≤ 100 RPS sustained.** The default configuration (`MAX_CONCURRENT_REQUESTS=50`, ring buffer of 1000 incidents) is sized for this load. At 100 RPS with a worst-case incident-per-request rate, the ring buffer holds ~10 seconds of data — sufficient for real-time dashboarding. Operators running > 100 RPS average must raise `MAX_CONCURRENT_REQUESTS`, increase `INCIDENT_BUFFER_SIZE`, and plan Phase 2 persistent storage. The load test in US-020 validates this baseline.

5. ~~Should `/v1/incidents` require an API key in Phase 1?~~ **Resolved: no authentication in Phase 1.** The sidecar is designed to run on a private network (pod-local or cluster-internal). Exposing it on a public interface without auth is an operator misconfiguration, not a proxy responsibility. This constraint is documented in `RUNBOOK.md` and `.env.example` with a warning. Authentication is a Phase 2 non-goal.

6. ~~What is the expected maximum streaming response length?~~ **Resolved: buffer capped at 512KB UTF-8 bytes (not tokens); truncation is explicit with `truncated: true` flag (US-008, US-014).**

7. ~~Should `bypass_url` be returned as `X-Bypass-URL` on every response, or only on 503/504?~~ **Resolved: only on 503/504 responses.** Returning it on every successful response adds header overhead to every hot-path request and leaks internal routing topology unnecessarily. Clients that need the bypass URL for failover logic should call `/v1/health` once at startup and cache the value. On 503/504, the header is added automatically so clients without prior knowledge can still self-heal.

8. ~~What is the target RPS for the performance budget?~~ **Resolved: 100 RPS sustained**, validated by the load test in US-020 (`tests/test_load.py`). The `MAX_CONCURRENT_REQUESTS=50` default is calibrated for this load assuming average upstream latency of ~500ms (50 concurrent × 2 req/s each = 100 RPS). The < 15ms p95 proxy overhead target applies at this load level. Operators must re-validate the budget if their load profile differs significantly.

9. ~~Should `/v1/incidents` be pod-scoped or aggregated across replicas?~~ **Resolved: pod-scoped in Phase 1.** To support future cross-pod aggregation, incident IDs are prefixed with the pod identifier: `{POD_NAME}-{uuid4}`, where `POD_NAME` is read from the `POD_NAME` env var (set via Kubernetes downward API) and falls back to `hostname`. This ensures global uniqueness when incidents from multiple pods are merged in external log aggregators. Phase 2 can add an aggregation endpoint without requiring an ID scheme migration.

10. ~~Does `STREAMING_TOXIC_MODE=prebuffer` affect `BLOCK_ON_INJECTION`?~~ **Resolved: no interaction.** Injection detection always runs pre-stream on the request payload, before any upstream connection is opened — it is safe in both `detection` and `prebuffer` modes without changes. `STREAMING_TOXIC_MODE` controls only post-response toxic scanning. This will be clarified with a comment in `.env.example` alongside both variables to prevent operator confusion.

11. ~~Should `request_id` accept inbound `X-Request-ID` or always generate a new UUID?~~ **Resolved: accept and propagate inbound `X-Request-ID` if valid.** If the caller sends `X-Request-ID` with a valid UUID (v1–v5), the proxy uses it as-is and propagates it downstream to the LLM provider (where the provider supports custom request IDs). If absent or invalid (non-UUID), the proxy generates a UUID4. The raw inbound header value is validated with a strict UUID regex (`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`, case-insensitive) and rejected if it fails — this prevents log injection via a malformed header. (Note: the previous loose regex `^[0-9a-f-]{36}$` would accept strings like 36 dashes; the strict version enforces the 8-4-4-4-12 UUID structure.) This enables end-to-end trace correlation across caller → proxy → provider logs at zero implementation cost.
