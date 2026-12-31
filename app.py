"""FastAPI application, routes, auth, middleware, metrics and startup."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import secrets
import time
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional

import httpx
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.datastructures import MutableHeaders

import config
from config import *  # noqa: F401,F403
from errors import *  # noqa: F401,F403
from protocol import *  # noqa: F401,F403
from upstream import *  # noqa: F401,F403
from service import *  # noqa: F401,F403
from metrics import METRICS


# FastAPI 应用
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    config.validate_config()
    rt = Runtime()
    rt.client = httpx.AsyncClient(
        timeout=httpx.Timeout(config.UPSTREAM_TIMEOUT, connect=10.0, write=30.0, pool=10.0),
        trust_env=config.TRUST_ENV_PROXY,
        follow_redirects=True,
        limits=httpx.Limits(max_connections=config.MAX_CONCURRENCY * 2, max_keepalive_connections=config.MAX_CONCURRENCY),
    )
    rt.sem = asyncio.Semaphore(config.MAX_CONCURRENCY)
    app.state.rt = rt
    LOG.info(
        "sxw2api started: base=%s compose=%s models=%s concurrency=%s",
        config.BASE_URL,
        config.DEFAULT_COMPOSE_ID,
        ",".join(config.MODELS.keys()),
        config.MAX_CONCURRENCY,
    )
    try:
        yield
    finally:
        await rt.client.aclose()


app = FastAPI(
    title="sxw2api",
    description="石小问（assistant.cup.edu.cn）→ OpenAI 兼容 API",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=config.CORS_ORIGINS,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


class RequestIDMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        incoming = {key.lower(): value for key, value in scope.get("headers", [])}
        rid = (incoming.get(b"x-request-id") or b"").decode("latin-1").strip()
        rid = rid or f"req_{secrets.token_hex(8)}"
        token = REQUEST_ID.set(rid)
        state = scope.get("state") or {}
        scope["state"] = {**state, "request_id": rid}

        async def send_wrapper(message):
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                headers["X-Request-ID"] = rid
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            REQUEST_ID.reset(token)


app.add_middleware(RequestIDMiddleware)


def check_auth(request: Request) -> Optional[JSONResponse]:
    if not config.PROXY_API_KEY:
        return None
    auth = request.headers.get("authorization", "")
    token = ""
    if auth.lower().startswith("bearer "):
        token = auth[7:].strip()
    elif request.headers.get("x-api-key"):
        token = request.headers.get("x-api-key", "").strip()
    if token != config.PROXY_API_KEY:
        err = UpstreamError("Invalid API key.", 401, "authentication_error", code="invalid_api_key")
        return JSONResponse(err.body(), status_code=401)
    return None


@app.get("/")
async def root():
    return {
        "name": "sxw2api",
        "description": "石小问 OpenAI 兼容反向代理",
        "base": config.BASE_URL,
        "compose_id": config.DEFAULT_COMPOSE_ID,
        "endpoints": ["/v1/models", "/v1/chat/completions", "/health", "/metrics"],
    }


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "base": config.BASE_URL,
        "compose_id": config.DEFAULT_COMPOSE_ID,
        "default_model": config.DEFAULT_MODEL,
        "models": list(config.MODELS.keys()),
    }


@app.get("/metrics")
async def metrics(request: Request):
    denied = check_auth(request)
    if denied is not None:
        return denied
    return METRICS.snapshot()


@app.get("/v1/models")
async def list_models(request: Request):
    denied = check_auth(request)
    if denied is not None:
        return denied
    now = int(time.time())
    return {
        "object": "list",
        "data": [
            {
                "id": name,
                "object": "model",
                "created": now,
                "owned_by": "shixiaowen",
            }
            for name in config.MODELS
        ],
    }


@app.get("/v1/models/{model_id:path}")
async def get_model(model_id: str, request: Request):
    denied = check_auth(request)
    if denied is not None:
        return denied
    if resolve_model(model_id) is None:
        err = ClientError(f"The model '{model_id}' does not exist.", code="model_not_found")
        return JSONResponse(err.body(), status_code=404)
    return {
        "id": model_id,
        "object": "model",
        "created": 0,
        "owned_by": "shixiaowen",
    }


@app.post("/v1/chat/completions")
async def chat_completions(request: Request):
    denied = check_auth(request)
    if denied is not None:
        return denied

    try:
        body = await request.json()
    except Exception:  # noqa: BLE001
        err = ClientError("The request body must be valid JSON.")
        return JSONResponse(err.body(), status_code=400)

    try:
        return await chat_core(request.app.state.rt, body)
    except ClientError as exc:
        return JSONResponse(exc.body(), status_code=exc.status_code)
    except UpstreamError as exc:
        return JSONResponse(exc.body(), status_code=exc.status_code)
    except Exception as exc:  # noqa: BLE001
        LOG.warning("Unhandled error in chat completions: %s", type(exc).__name__)
        err = UpstreamError(
            "Internal proxy error.",
            500,
            "server_error",
            code="internal_error",
        )
        return JSONResponse(err.body(), status_code=500)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host=config.HOST,
        port=int(os.getenv("config.PORT", "8787")),
        log_level=os.getenv("config.LOG_LEVEL", "info").lower(),
    )
