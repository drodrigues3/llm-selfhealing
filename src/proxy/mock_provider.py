"""Mock LLM provider for testing without real API keys.

When USE_MOCK_PROVIDER=true, this module intercepts LiteLLM calls and returns
configurable synthetic responses. Supports configurable delay, error codes,
and response content for testing all detector scenarios.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import dataclass, field
from collections.abc import AsyncIterator
from typing import Any


@dataclass
class MockConfig:
    """Configuration for mock provider behaviour."""

    delay_ms: float = 0
    error_code: int | None = None
    error_message: str = "mock error"
    response_content: str = "This is a mock response from the LLM proxy test provider."
    model: str = "mock/default"
    response_headers: dict[str, str] = field(default_factory=dict)
    model_filter: str | None = None  # If set, error/delay only applies to this model
    stream_error_after_chunks: int | None = None  # Raise error after N chunks in streaming
    corrupt_response: bool = False  # Raise RuntimeError simulating malformed JSON


# Global mock config — mutate to change behaviour between requests.
_mock_config = MockConfig()


def get_mock_config() -> MockConfig:
    """Return the current mock configuration."""
    return _mock_config


def set_mock_config(config: MockConfig) -> None:
    """Replace the global mock configuration."""
    global _mock_config
    _mock_config = config


def reset_mock_config() -> None:
    """Reset mock configuration to defaults."""
    global _mock_config
    _mock_config = MockConfig()


class MockProviderError(Exception):
    """Raised when the mock provider is configured to return an error."""

    def __init__(
        self,
        status_code: int,
        message: str,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.status_code = status_code
        self.message = message
        self.headers: dict[str, str] = headers or {}
        super().__init__(f"MockProviderError({status_code}): {message}")


@dataclass
class MockChoice:
    index: int = 0
    message: dict[str, Any] = field(default_factory=lambda: {"role": "assistant", "content": ""})
    finish_reason: str = "stop"


@dataclass
class MockUsage:
    prompt_tokens: int = 10
    completion_tokens: int = 20
    total_tokens: int = 30


@dataclass
class MockResponse:
    """Mimics litellm.ModelResponse structure."""

    id: str = ""
    object: str = "chat.completion"
    created: int = 0
    model: str = ""
    choices: list[MockChoice] = field(default_factory=list)
    usage: MockUsage = field(default_factory=MockUsage)

    def __post_init__(self) -> None:
        if not self.id:
            self.id = f"chatcmpl-mock-{uuid.uuid4().hex[:12]}"
        if not self.created:
            self.created = int(time.time())


@dataclass
class MockStreamChunk:
    """A single SSE chunk from a streaming response."""

    id: str = ""
    object: str = "chat.completion.chunk"
    created: int = 0
    model: str = ""
    choices: list[dict[str, Any]] = field(default_factory=list)

    def __post_init__(self) -> None:
        if not self.id:
            self.id = f"chatcmpl-mock-{uuid.uuid4().hex[:12]}"
        if not self.created:
            self.created = int(time.time())


def _model_matches_filter(cfg: MockConfig, model: str) -> bool:
    """Check if model matches the config filter (or filter is unset)."""
    return cfg.model_filter is None or cfg.model_filter in model


async def mock_acompletion(
    model: str,
    messages: list[dict[str, Any]],
    **kwargs: Any,
) -> MockResponse:
    """Drop-in async replacement for litellm.acompletion when mocking."""
    cfg = get_mock_config()
    matches = _model_matches_filter(cfg, model)

    if matches and cfg.delay_ms > 0:
        await asyncio.sleep(cfg.delay_ms / 1000.0)

    if matches and cfg.error_code is not None:
        raise MockProviderError(cfg.error_code, cfg.error_message, cfg.response_headers)

    if matches and cfg.corrupt_response:
        raise RuntimeError("Malformed JSON response body: unexpected end of data")

    return MockResponse(
        model=model,
        choices=[
            MockChoice(
                message={"role": "assistant", "content": cfg.response_content},
            ),
        ],
    )


async def mock_acompletion_stream(
    model: str,
    messages: list[dict[str, Any]],
    **kwargs: Any,
) -> "AsyncIterator[MockStreamChunk]":
    """Streaming version of mock_acompletion — yields chunks."""
    cfg = get_mock_config()
    matches = _model_matches_filter(cfg, model)

    if matches and cfg.delay_ms > 0:
        await asyncio.sleep(cfg.delay_ms / 1000.0)

    if matches and cfg.error_code is not None:
        raise MockProviderError(cfg.error_code, cfg.error_message, cfg.response_headers)

    chunk_id = f"chatcmpl-mock-{uuid.uuid4().hex[:12]}"
    created = int(time.time())
    content = cfg.response_content

    # Split content into word-based chunks for realistic streaming
    words = content.split(" ") if content else [""]
    chunks_sent = 0
    for i, word in enumerate(words):
        # Mid-stream error simulation
        if (matches and cfg.stream_error_after_chunks is not None
                and chunks_sent >= cfg.stream_error_after_chunks):
            raise RuntimeError("Stream interrupted: connection reset by peer")

        token = word if i == 0 else f" {word}"
        chunks_sent += 1
        yield MockStreamChunk(
            id=chunk_id,
            created=created,
            model=model,
            choices=[{
                "index": 0,
                "delta": {"role": "assistant", "content": token} if i == 0 else {"content": token},
                "finish_reason": None,
            }],
        )

    # Final chunk with finish_reason
    yield MockStreamChunk(
        id=chunk_id,
        created=created,
        model=model,
        choices=[{
            "index": 0,
            "delta": {},
            "finish_reason": "stop",
        }],
    )
