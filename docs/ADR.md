# Architecture Decision Records

## ADR-001: FastAPI as the Proxy Framework

**Status:** Accepted

**Context:**
The LLM proxy needs an async-capable HTTP framework to handle concurrent requests efficiently, support Server-Sent Events (SSE) streaming, and provide OpenAI-compatible REST endpoints. The framework must integrate well with Python's asyncio ecosystem since the proxy relies heavily on async primitives (semaphores, locks, tasks) for concurrency control, circuit breakers, and graceful shutdown.

**Decision:**
Use FastAPI as the HTTP framework for the proxy.

**Consequences:**
- *Positive:* Native async/await support makes circuit breaker locks, semaphores, and concurrent request handling straightforward.
- *Positive:* Built-in Pydantic integration simplifies request/response validation and the Settings configuration module.
- *Positive:* `StreamingResponse` provides first-class SSE support without additional libraries.
- *Positive:* Automatic OpenAPI documentation aids debugging and integration testing.
- *Negative:* FastAPI's Starlette dependency adds weight compared to a minimal ASGI framework.
- *Negative:* Uvicorn worker model means circuit breaker state is per-process, not shared across workers (acceptable for sidecar deployment but limits centralized gateway scaling).

**Alternatives Considered:**
1. **Flask + gevent** — Mature ecosystem but monkey-patching for async is fragile, no native asyncio support for locks/semaphores, and SSE streaming requires additional workarounds. Rejected because the proxy's core logic depends on asyncio primitives.
2. **aiohttp** — Fully async and lightweight, but lacks Pydantic integration, automatic OpenAPI docs, and has a steeper learning curve for dependency injection. FastAPI's developer ergonomics and ecosystem support made it the stronger choice for rapid iteration.
3. **Starlette (directly)** — FastAPI is built on Starlette, so using Starlette directly would reduce abstraction overhead. However, losing automatic request validation, dependency injection, and OpenAPI docs would increase boilerplate significantly for minimal performance gain.

---

## ADR-002: LiteLLM as the Provider Abstraction Layer

**Status:** Accepted

**Context:**
The proxy must forward requests to multiple LLM providers (OpenAI, Anthropic, etc.) with a unified interface. Each provider has different API formats, authentication mechanisms, and response schemas. The fallback system requires switching between providers transparently, so a common abstraction is essential.

**Decision:**
Use LiteLLM as the provider abstraction layer for all LLM API calls.

**Consequences:**
- *Positive:* Single `acompletion()` call works across 100+ providers with automatic format translation.
- *Positive:* Streaming support via `acompletion(stream=True)` returns async generators compatible with our SSE implementation.
- *Positive:* Provider/model identification via the `provider/model` string format (e.g., `openai/gpt-4o`) aligns naturally with our per-(provider, model) circuit breaker keying.
- *Negative:* LiteLLM is a heavy dependency (~50MB installed) with many transitive dependencies that increase attack surface and build time.
- *Negative:* LiteLLM's internal retry/fallback logic must be disabled to avoid conflicting with our circuit breaker; misconfiguration could cause double-retry storms.
- *Negative:* Version upgrades may break provider compatibility without warning, requiring pinning and careful testing.

**Alternatives Considered:**
1. **Direct provider SDKs (openai, anthropic)** — Maximum control and minimal dependencies, but requires maintaining separate code paths for each provider's request/response format, authentication, and streaming protocol. The N-provider maintenance burden grows linearly and would slow fallback feature development.
2. **Custom thin adapter layer** — Build a minimal abstraction supporting only the 2-3 providers we need. Lower dependency weight but significant upfront development cost and ongoing maintenance as providers update their APIs. LiteLLM's community maintains these adapters for us.

---

## ADR-003: Custom Circuit Breaker with Probe Mutex vs. Library

**Status:** Accepted

**Context:**
The proxy needs per-(provider, model) circuit breakers with specific behaviors: exponential backoff with configurable cap, a probe mutex ensuring exactly one HALF-OPEN probe at a time, correlated incident IDs on state transitions, and integration with three different detector types (latency, outage, rate limit) each with different triggering rules.

**Decision:**
Implement a custom circuit breaker (`CircuitBreakerManager`) rather than using an existing library like pybreaker or circuitbreaker.

**Consequences:**
- *Positive:* Full control over the state machine allows probe mutex via asyncio.Lock, which no existing library provides out of the box.
- *Positive:* State transitions directly create `CIRCUIT_STATE_CHANGE` incidents with `correlated_ids` linking back to the triggering detector incidents — deep integration that would require monkey-patching in a library.
- *Positive:* Per-(provider, model) keying with dynamic breaker creation fits naturally into our architecture without adapter patterns.
- *Positive:* Exponential backoff with cap and reset-on-success are first-class features, not bolted-on extensions.
- *Negative:* Custom implementation requires thorough testing of all state transitions and edge cases (concurrent probes, timer expiry, backoff arithmetic).
- *Negative:* No community review or battle-testing compared to established libraries; bugs are our responsibility.

**Alternatives Considered:**
1. **pybreaker** — The most popular Python circuit breaker library. However, it is synchronous (no async support), lacks probe mutex functionality, and has no concept of correlated incident IDs. Wrapping it for async use would negate its simplicity advantage and introduce subtle concurrency bugs.
2. **aiobreaker** — An async fork of pybreaker. Closer to our needs but still lacks probe mutex, per-key dynamic breaker creation, and incident correlation. Customizing it would require forking and maintaining a modified version, which has higher long-term cost than a purpose-built implementation with full test coverage.

---

## ADR-004: In-Memory Ring Buffer for Incident Storage (Phase 1)

**Status:** Accepted

**Context:**
The proxy must store incident records for the `/v1/incidents` endpoint, health status computation, and rate warning detection. Incidents need to be queryable by type, severity, and time range. The storage solution must not introduce external dependencies or add latency to the request path.

**Decision:**
Use an in-memory ring buffer (`collections.deque` with `maxlen=1000`) for incident storage in Phase 1.

**Consequences:**
- *Positive:* Zero external dependencies — no database, message queue, or file I/O on the hot path.
- *Positive:* O(1) insertion with automatic eviction of oldest records when the buffer is full.
- *Positive:* Sub-microsecond access times; incident creation adds negligible overhead to request processing.
- *Positive:* Simplifies deployment — the proxy is a single process with no external state to manage.
- *Negative:* Data is lost on process restart; no persistence across deployments or crashes.
- *Negative:* Capped at 1000 records; high-incident-rate scenarios may lose historical data before operators can investigate.
- *Negative:* No cross-replica visibility in multi-pod deployments; each sidecar has its own incident buffer.

**Alternatives Considered:**
1. **SQLite (file-based)** — Persistent storage with SQL query support. Rejected for Phase 1 because it adds file I/O latency on the hot path, requires schema migrations, and complicates container deployments (volume mounts for data persistence). Suitable for Phase 2 if persistence becomes a requirement.
2. **Redis** — External in-memory store with persistence options and pub/sub for cross-replica visibility. Rejected because it introduces an external dependency, network latency on every incident write, and operational complexity (Redis availability becomes a failure mode for the proxy). Better suited for a centralized gateway deployment (see ADR-010).
3. **Append-only log file** — Simple persistence by writing JSON lines to a file. Rejected because file I/O on the hot path risks blocking the event loop, log rotation adds complexity, and querying requires reading the entire file.

---

## ADR-005: Regex-Based Injection/Toxic Detection vs. ML Classifier

**Status:** Accepted

**Context:**
The proxy must detect prompt injection attempts in incoming messages and toxic content in model responses. Detection must run on every request with minimal latency impact. False positives must be manageable since detection-only mode (no blocking) is the default.

**Decision:**
Use regex-based pattern matching loaded from JSON configuration files (`patterns/injection.json`, `patterns/toxic.json`) for both injection and toxic content detection.

**Consequences:**
- *Positive:* Deterministic, predictable detection — operators can reason about exactly which patterns will match and tune them.
- *Positive:* Sub-millisecond execution time; pre-compiled regexes add negligible overhead per request.
- *Positive:* No model inference infrastructure required — no GPU, no model loading time, no additional memory footprint.
- *Positive:* Patterns are externalized in JSON files, allowing operators to customize detection without code changes or redeployment.
- *Positive:* False positives are manageable because each pattern is individually tunable (e.g., 'act as' deliberately excluded from injection patterns).
- *Negative:* Limited to known patterns — cannot detect novel injection techniques or context-dependent toxicity.
- *Negative:* No semantic understanding — a rephrased injection that avoids exact pattern matches will evade detection.
- *Negative:* Pattern lists require manual curation and updating as new attack vectors emerge.

**Alternatives Considered:**
1. **ML classifier (e.g., OpenAI Moderation API, Perspective API)** — Higher detection accuracy for nuanced content, can detect novel attacks and context-dependent toxicity. Rejected because it adds external API latency (50-200ms per request), creates a circular dependency (the proxy protecting LLM calls would itself depend on an LLM/ML service), and introduces a new failure mode. Suitable for Phase 2 as an optional enhancement layer.
2. **Local ML model (e.g., HuggingFace toxicity classifier)** — Avoids external API dependency but requires model loading (500MB+ memory), GPU for acceptable latency, and adds significant complexity to deployment. The proxy's design as a lightweight sidecar makes heavy ML inference impractical. Could be offered as an opt-in detector in a future phase.

---

## ADR-006: Prometheus (prometheus_client) over OpenTelemetry for Phase 1 Metrics

**Status:** Accepted

**Context:**
The proxy needs to expose operational metrics (request counts, latencies, circuit breaker states, concurrency levels) for Grafana dashboards and alerting. The metrics solution must integrate with existing Kubernetes monitoring stacks and add minimal overhead to the request path.

**Decision:**
Use the `prometheus_client` Python library to expose a `/metrics` endpoint in Prometheus text exposition format.

**Consequences:**
- *Positive:* Direct Prometheus exposition format — no collector, agent, or sidecar required between the proxy and Prometheus scraper.
- *Positive:* Lightweight library (~200KB) with zero transitive dependencies; counters and gauges are lock-free atomic operations.
- *Positive:* Ubiquitous in Kubernetes environments — most clusters already have Prometheus + Grafana, so adoption requires only a ServiceMonitor or scrape annotation.
- *Positive:* Simple mental model — define metric, increment/observe in code, scrape via HTTP.
- *Negative:* Pull-based model means metric resolution is limited by scrape interval (typically 15-30s); short-lived spikes may be missed.
- *Negative:* No built-in distributed tracing or log correlation — Prometheus is metrics-only.
- *Negative:* Migrating to OpenTelemetry later requires replacing all metric instrumentation calls.

**Alternatives Considered:**
1. **OpenTelemetry SDK (opentelemetry-api + opentelemetry-sdk)** — Industry-converging standard with metrics, traces, and logs in one SDK. Rejected for Phase 1 because the SDK is significantly heavier (~15MB installed), requires an OTel Collector sidecar for Prometheus export, and the tracing/logging features are not needed yet. The added operational complexity (collector configuration, OTLP protocol) outweighs benefits when we only need metrics. Suitable for Phase 2 when distributed tracing becomes a requirement.
2. **StatsD (datadog/statsd)** — Push-based metrics with low-latency UDP emission. Rejected because it requires a StatsD aggregator daemon, adds a UDP dependency that can silently drop metrics under load, and is less common in Kubernetes-native monitoring stacks compared to Prometheus.

---

## ADR-007: SSE Streaming via FastAPI StreamingResponse

**Status:** Accepted

**Context:**
Many LLM applications use streaming (`stream: true`) to reduce time-to-first-token (TTFT) and provide incremental output to users. The proxy must forward SSE streams transparently while still performing detection (latency, toxic output) and supporting fallback routing. The streaming implementation must handle mid-stream failures gracefully.

**Decision:**
Use FastAPI's `StreamingResponse` with `media_type='text/event-stream'` to forward SSE chunks from LiteLLM's async generator to the caller in real time.

**Consequences:**
- *Positive:* Native SSE support without additional libraries — `StreamingResponse` accepts an async generator and handles chunked transfer encoding.
- *Positive:* TTFT measurement is straightforward — capture timestamp at first yielded chunk.
- *Positive:* Two toxic detection modes (detection and prebuffer) give operators flexibility to choose between latency and safety.
- *Positive:* Mid-stream failure emits a terminal SSE error event, allowing clients to detect and handle interruptions.
- *Negative:* Once streaming begins, fallback is not possible — chunks already sent to the client cannot be retracted. Mid-stream failures result in partial responses.
- *Negative:* `BLOCK_ON_TOXIC=true` is ineffective in detection mode since chunks are already flushed before toxic scanning runs.
- *Negative:* Prebuffer mode negates the TTFT benefit of streaming by holding the entire response server-side before forwarding.

**Alternatives Considered:**
1. **WebSocket-based streaming** — Bidirectional communication would allow richer error handling and server-initiated cancellation. Rejected because the OpenAI API standard uses SSE, not WebSockets — changing the transport would break client compatibility. WebSockets also add connection management complexity (heartbeats, reconnection logic) for no benefit in a unidirectional streaming use case.
2. **HTTP/2 server push** — Multiplexed streams over a single connection. Rejected because Python ASGI servers (uvicorn, hypercorn) have limited HTTP/2 support, most LLM client libraries expect HTTP/1.1 SSE, and the proxy sits behind a Kubernetes ingress that may downgrade to HTTP/1.1 anyway.

---

## ADR-008: Environment Variables for All Configuration

**Status:** Accepted

**Context:**
The proxy has 30+ tuneable parameters covering timeouts, thresholds, feature flags, and provider configuration. These settings must be adjustable per deployment environment (dev, staging, production) without rebuilding the container image. The configuration approach must work naturally with Kubernetes ConfigMaps/Secrets and CI/CD pipelines.

**Decision:**
Use environment variables as the sole configuration mechanism, with `pydantic-settings` (`BaseSettings`) for typed validation, defaults, and startup-time error reporting.

**Consequences:**
- *Positive:* Native Kubernetes integration — env vars map directly to ConfigMap/Secret entries and pod spec `env:` blocks.
- *Positive:* 12-factor app compliance — configuration is strictly separated from code.
- *Positive:* `pydantic-settings` provides typed validation at startup, catching misconfigurations before the proxy accepts traffic.
- *Positive:* `.env` file support via `python-dotenv` for local development without exporting variables.
- *Positive:* No config file parsing, no YAML/TOML dependencies, no file mount requirements.
- *Negative:* Complex data structures (e.g., FALLBACK_MODELS list) require string encoding conventions (comma-separated) that are less ergonomic than structured config files.
- *Negative:* No config file inheritance or overlay — every environment must set all non-default values explicitly.
- *Negative:* Large numbers of env vars can be hard to audit and document; the `.env.example` file must be kept in sync manually.

**Alternatives Considered:**
1. **YAML/TOML config file** — Structured format supports nested configuration, lists, and comments naturally. Rejected because it requires file mounts in Kubernetes (ConfigMap volume), adds a file-parsing dependency, and creates a second source of truth alongside env vars that many orchestrators already inject. The 30+ settings are flat key-value pairs that map cleanly to env vars.
2. **CLI flags (argparse/click)** — Direct control over startup parameters with built-in help text. Rejected because CLI flags don't compose well with container orchestrators (Kubernetes `args:` is less ergonomic than `env:`), cannot be changed without restarting the pod, and duplicate the work already done by pydantic-settings validation.

---

## ADR-009: Fail-Safe Bypass via BYPASS_MODE and /v1/health bypass_url

**Status:** Accepted

**Context:**
The proxy is an inline dependency for all LLM requests. If the proxy itself becomes degraded (bugs, resource exhaustion, misconfiguration), it must not become a single point of failure that blocks the entire application. Operators need a documented, tested escape hatch to route traffic directly to the LLM provider.

**Decision:**
Implement a fail-safe bypass mechanism with two components: `BYPASS_MODE=true` env var that makes the proxy immediately return HTTP 503 on all chat completion requests, and `PRIMARY_PROVIDER_DIRECT_URL` exposed in the `/v1/health` response as `bypass_url` for client-side failover.

**Consequences:**
- *Positive:* Simple, testable bypass — toggling one env var (or restarting with it set) immediately drains the proxy out of the request path.
- *Positive:* Client-side failover pattern: applications can poll `/v1/health`, detect `bypass_mode: true` or persistent 503/504, and switch `base_url` to `bypass_url` without operator intervention.
- *Positive:* The bypass URL is visible in health checks, making it easy to verify the failover target is configured.
- *Negative:* Bypass mode is all-or-nothing — cannot selectively bypass for specific models or request types.
- *Negative:* Client-side failover requires application code changes to implement the polling/switching logic; it is not transparent.
- *Negative:* No automatic bypass — an operator or external system must set `BYPASS_MODE=true` or the application must implement health-check-based failover.

**Alternatives Considered:**
1. **Transparent TCP/HTTP proxy bypass (e.g., Envoy/nginx sidecar)** — An L4/L7 proxy in front of the LLM proxy could health-check it and failover transparently. Rejected because it adds another sidecar, increases deployment complexity, and creates a new failure mode (the bypass proxy itself). The simplicity of an env var toggle and documented client-side pattern is more appropriate for a Phase 1 sidecar.
2. **Circuit breaker on the proxy itself (meta-breaker)** — The proxy could detect its own degradation (high error rate, high latency) and automatically enter bypass mode. Rejected because self-diagnosis is unreliable — the failure mode that degrades the proxy may also impair its ability to detect degradation. External health checking (Kubernetes probes, application-level polling) is more reliable for detecting proxy failures.

---

## ADR-010: Sidecar Per-Pod vs. Centralized Gateway Deployment

**Status:** Accepted

**Context:**
The proxy can be deployed as a sidecar container alongside each application pod or as a centralized gateway serving multiple application instances. This decision affects state sharing (circuit breaker coordination), blast radius, scalability, and operational complexity.

**Decision:**
Design for sidecar per-pod deployment as the primary deployment model, with all state (circuit breakers, incident buffer, traffic counters) kept in-memory per process.

**Consequences:**
- *Positive:* Blast radius isolation — a misbehaving proxy affects only its co-located pod, not the entire fleet.
- *Positive:* No shared state infrastructure — no Redis, no database, no consensus protocol for circuit breaker coordination.
- *Positive:* Scales horizontally with the application — each pod gets its own proxy with independent resource allocation.
- *Positive:* Simpler failure modes — the proxy's availability is tied to its pod's lifecycle, managed by Kubernetes.
- *Negative:* Circuit breaker state is not shared across replicas — pod A may have an OPEN breaker for a provider while pod B still routes to it. This means the fleet's reaction to provider degradation is eventually consistent (each pod discovers the issue independently) rather than coordinated.
- *Negative:* Incident data is fragmented across pods — operators must aggregate incidents from multiple pod logs or `/v1/incidents` endpoints to get a fleet-wide view.
- *Negative:* Resource overhead — each pod runs a separate proxy process, consuming memory and CPU that a shared gateway would amortize.

**Alternatives Considered:**
1. **Centralized gateway (single deployment)** — One proxy instance (or replicated set) serving all application pods. Enables shared circuit breaker state, centralized incident storage, and fleet-wide traffic visibility. Rejected for Phase 1 because it introduces a single point of failure (the gateway), requires shared state infrastructure (Redis for circuit breakers), and adds network hop latency. The sidecar model's simplicity and isolation are preferred for initial deployment; gateway mode can be explored in Phase 2 with Redis-backed state sharing.
2. **Sidecar with shared state (Redis/etcd)** — Sidecar deployment but with circuit breaker state synchronized via an external store. Rejected because it combines the worst of both models — per-pod resource overhead plus external dependency complexity. The eventual consistency of independent circuit breakers is acceptable for the sidecar use case; most provider degradation affects all pods similarly, so breakers converge quickly.
