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
