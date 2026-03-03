"""Minimal FastAPI application entry point."""

from __future__ import annotations

import logging

import uvicorn
from fastapi import FastAPI, Request, Response

from proxy.config import Settings
from proxy.endpoint import chat_completions


def create_app() -> FastAPI:
    """Create and configure the FastAPI application."""
    settings = Settings()

    logging.basicConfig(level=getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO))
    logger = logging.getLogger(__name__)
    logger.info(
        "LLM Proxy starting — primary=%s, fallbacks=%s, bypass=%s",
        settings.PRIMARY_MODEL,
        settings.FALLBACK_MODELS,
        settings.BYPASS_MODE,
    )
    if settings.PRIMARY_PROVIDER_DIRECT_URL:
        logger.info("Bypass URL: %s", settings.PRIMARY_PROVIDER_DIRECT_URL)

    app = FastAPI(title="LLM Proxy", version="0.1.0")
    app.state.settings = settings

    @app.get("/livez")
    async def livez() -> dict[str, str]:
        return {"status": "alive"}

    @app.post("/v1/chat/completions")
    async def post_chat_completions(request: Request) -> Response:
        return await chat_completions(request)

    return app


app = create_app()

if __name__ == "__main__":
    uvicorn.run("proxy.main:app", host="0.0.0.0", port=8000, reload=True)
