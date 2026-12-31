"""Chat orchestration shared by the FastAPI routes and offline tests."""
from __future__ import annotations

import asyncio
import json
import logging
import secrets
import time
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple

from fastapi.responses import JSONResponse, StreamingResponse
from starlette.background import BackgroundTask

import config
from config import resolve_model, with_app_defaults
from errors import ClientError, UpstreamError
from metrics import RequestTrace
from protocol import (
    build_chat_response,
    build_messages,
    collect_chat,
    extract_json_answer,
    iter_openai_chunks,
    iter_sse,
    single_event,
)
from upstream import (
    Runtime,
    SessionCleaner,
    SSEHandle,
    delete_session,
    ensure_session,
    ensure_youke,
    open_upstream,
)

LOG = logging.getLogger("sxw2api")


def prepare_request(body: Any) -> Tuple[str, Dict[str, Any], Dict[str, Any], bool, bool]:
    if not isinstance(body, dict):
        raise ClientError("The request body must be a JSON object.")

    if "model" in body:
        model = body.get("model")
        if not isinstance(model, str) or not model.strip():
            raise ClientError("model must be a non-empty string.", param="model")
        model = model.strip()
    else:
        model = config.DEFAULT_MODEL
    spec = resolve_model(model)
    if spec is None:
        raise ClientError(
            f"The model '{model}' does not exist. See GET /v1/models.",
            param="model",
            code="model_not_found",
        )

    stream = body.get("stream", False)
    if not isinstance(stream, bool):
        raise ClientError("stream must be a boolean.", param="stream")

    if "n" in body:
        n = body["n"]
        if isinstance(n, bool) or not isinstance(n, int) or n != 1:
            raise ClientError("Only n=1 is supported.", param="n")

    if body.get("tools") or body.get("functions"):
        if not config.IGNORE_TOOLS:
            raise ClientError(
                "tools/functions are not supported by this upstream. "
                "Set config.IGNORE_TOOLS=true to drop them and use plain chat.",
                param="tools",
            )

    response_format = body.get("response_format")
    if isinstance(response_format, dict) and response_format.get("type") not in (None, "text"):
        raise ClientError("Only response_format=text is supported.", param="response_format")

    content, history, images = build_messages(body.get("messages"))
    if spec.get("form") and images and not config.APP8_IMAGES:
        raise ClientError(
            "Image input for the app 8 form path is not verified. "
            "Set SXW_APP8_IMAGES=true to send the image_url field.",
            param="messages",
            code="app8_images_unverified",
        )

    compose_id = int(spec["compose_id"])
    payload: Dict[str, Any] = {
        "compose_id": compose_id,
        "content": content,
        "history": history,
        "chat_only_id": f"{compose_id}{int(time.time() * 1000)}{secrets.token_hex(3)}",
        "client_type": "pc",
        "deep_search": 1 if spec.get("deep") else 2,
        "internet_search": 2,
    }
    if images:
        payload["image_url"] = images
    if spec.get("form"):
        payload["auth_tag"] = str(spec.get("auth_tag") or config.APP8_AUTH_TAG)
        payload["model_name"] = str(spec.get("model_name") or config.APP8_MODEL_NAME)
        payload["thinking_budget"] = int(spec.get("thinking_budget") or config.APP8_THINKING_BUDGET)
        payload["internet_search"] = int(spec.get("internet_search") or config.APP8_INTERNET_SEARCH)
        payload["deep_search"] = int(spec.get("deep_search") or config.APP8_DEEP_SEARCH)
        payload["execution_context"] = {"agent": str(spec.get("execution_agent") or "build")}
    elif config.UPSTREAM_MODEL_NAME:
        payload["model_name"] = config.UPSTREAM_MODEL_NAME

    if body.get("temperature") is not None:
        temperature = body["temperature"]
        if isinstance(temperature, bool) or not isinstance(temperature, (int, float)):
            raise ClientError("temperature must be a number between 0 and 2.", param="temperature")
        if temperature < 0 or temperature > 2:
            raise ClientError("temperature must be a number between 0 and 2.", param="temperature")
        payload["temperature"] = float(temperature)

    max_tokens = body.get("max_tokens")
    max_completion_tokens = body.get("max_completion_tokens")
    if (
        max_tokens is not None
        and max_completion_tokens is not None
        and max_tokens != max_completion_tokens
    ):
        raise ClientError(
            "max_tokens and max_completion_tokens must match when both are provided.",
            param="max_tokens",
        )
    if max_tokens is None:
        max_tokens = max_completion_tokens
    if max_tokens is not None:
        if isinstance(max_tokens, bool) or not isinstance(max_tokens, int) or max_tokens < 1:
            raise ClientError("max_tokens must be a positive integer.", param="max_tokens")
        payload["max_tokens"] = max_tokens

    include_usage = False
    stream_options = body.get("stream_options")
    if stream_options is not None:
        if not isinstance(stream_options, dict):
            raise ClientError("stream_options must be an object.", param="stream_options")
        if "include_usage" in stream_options:
            value = stream_options["include_usage"]
            if not isinstance(value, bool):
                raise ClientError(
                    "stream_options.include_usage must be a boolean.",
                    param="stream_options.include_usage",
                )
            include_usage = value

    return model, spec, payload, stream, include_usage


def _session_cleaner(
    rt: "Runtime", compose_id: int, session_id: Optional[str]
) -> Optional[SessionCleaner]:
    if not session_id:
        return None
    return SessionCleaner(rt, compose_id, session_id)


async def _run_session_cleanup(cleanup: Optional[SessionCleaner]) -> None:
    if cleanup is not None:
        await cleanup()


def _json_response(
    payload: Dict[str, Any],
    status_code: int,
    cleanup: Optional[SessionCleaner],
) -> JSONResponse:
    background = (
        BackgroundTask(_run_session_cleanup, cleanup) if cleanup is not None else None
    )
    return JSONResponse(payload, status_code=status_code, background=background)


def _error_response(
    exc: Any,
    cleanup: Optional[SessionCleaner],
    trace: Optional[RequestTrace] = None,
) -> JSONResponse:
    if trace is not None:
        trace.finish_error(exc.code or f"http_{exc.status_code}")
    return _json_response(exc.body(), exc.status_code, cleanup)


async def _finalize_stream(
    handle: Optional[SSEHandle],
    cleanup: Optional[SessionCleaner],
) -> None:
    if handle is not None:
        await handle.aclose()
    if cleanup is not None:
        await cleanup()


async def chat_core(rt: "Runtime", body: Any):
    started = time.perf_counter()
    raw_model = body.get("model") if isinstance(body, dict) else None
    trace = RequestTrace(str(raw_model or "unknown"), started)
    try:
        model, spec, payload, stream, include_usage = prepare_request(body)
    except ClientError as exc:
        trace.finish_error(exc.code or "invalid_request")
        raise
    except Exception:
        trace.finish_error("invalid_request")
        raise
    trace.model = model
    compose_id = int(payload.get("compose_id") or config.DEFAULT_COMPOSE_ID)

    youke = await ensure_youke(rt)
    if youke:
        payload["youke_sign"] = youke

    session_id: Optional[str] = None
    cleanup: Optional[SessionCleaner] = None
    queue_held = False
    try:
        try:
            await asyncio.wait_for(rt.sem.acquire(), timeout=config.QUEUE_TIMEOUT)
        except asyncio.TimeoutError:
            busy = UpstreamError(
                "Proxy is busy; retry later.",
                503,
                "server_error",
                code="queue_timeout",
            )
            return _error_response(busy, None, trace)
        queue_held = True
        trace.set_queue(time.perf_counter() - started)

        if spec.get("session") or compose_id == 8:
            try:
                session_id = await ensure_session(rt, compose_id, youke)
            except UpstreamError as exc:
                return _error_response(exc, None, trace)
            payload["session_id"] = session_id
            cleanup = _session_cleaner(rt, compose_id, session_id)

        chat_id = "chatcmpl-" + secrets.token_hex(12)
        created = int(time.time())
        queue_held = False
        upstream, kind = await open_upstream(rt, payload, spec, acquired=True)
    except UpstreamError as exc:
        return _error_response(exc, cleanup, trace)
    except asyncio.CancelledError:
        trace.finish_error("cancelled")
        if cleanup is not None:
            await asyncio.shield(cleanup())
        raise
    except Exception as exc:  # noqa: BLE001
        LOG.warning("upstream setup failed: %s", type(exc).__name__)
        err = UpstreamError(
            "Upstream setup failed.",
            502,
            "upstream_error",
            code="upstream_setup_error",
        )
        return _error_response(err, cleanup, trace)
    finally:
        if queue_held:
            rt.sem.release()

    if kind == "json":
        try:
            answer, usage = extract_json_answer(upstream)
        except UpstreamError as exc:
            return _error_response(exc, cleanup, trace)

        events = single_event(answer, usage)
        if not stream:
            try:
                text, reasoning, collected_usage, finish_reason = await collect_chat(
                    events, model, chat_id, created
                )
            except UpstreamError as exc:
                return _error_response(exc, cleanup, trace)
            except Exception as exc:  # noqa: BLE001
                LOG.warning("upstream processing failed: %s", type(exc).__name__)
                err = UpstreamError(
                    "Upstream processing failed.",
                    502,
                    "upstream_error",
                    code="upstream_processing_error",
                )
                return _error_response(err, cleanup, trace)
            trace.finish_success()
            return _json_response(
                build_chat_response(
                    chat_id,
                    model,
                    created,
                    text,
                    reasoning,
                    collected_usage,
                    finish_reason,
                ),
                200,
                cleanup,
            )

        chunks = iter_openai_chunks(events, model, chat_id, created, include_usage)
        return StreamingResponse(
            sse_wrap(chunks, None, cleanup, trace),
            media_type="text/event-stream",
            headers=SSE_HEADERS,
            background=BackgroundTask(_finalize_stream, None, cleanup),
        )

    handle: SSEHandle = upstream
    events = iter_sse(handle.resp, config.DONE_IS_COMPLETE)

    if stream:
        chunks = iter_openai_chunks(events, model, chat_id, created, include_usage)
        return StreamingResponse(
            sse_wrap(chunks, handle, cleanup, trace),
            media_type="text/event-stream",
            headers=SSE_HEADERS,
            background=BackgroundTask(_finalize_stream, handle, cleanup),
        )

    try:
        try:
            text, reasoning, usage, finish_reason = await collect_chat(
                events, model, chat_id, created
            )
        except UpstreamError as exc:
            return _error_response(exc, cleanup, trace)
        except Exception as exc:  # noqa: BLE001
            LOG.warning("upstream processing failed: %s", type(exc).__name__)
            err = UpstreamError(
                "Upstream processing failed.",
                502,
                "upstream_error",
                code="upstream_processing_error",
            )
            return _error_response(err, cleanup, trace)
    finally:
        await handle.aclose()

    trace.finish_success()
    return _json_response(
        build_chat_response(
            chat_id,
            model,
            created,
            text,
            reasoning,
            usage,
            finish_reason,
        ),
        200,
        cleanup,
    )


SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    "X-Accel-Buffering": "no",
}


async def sse_wrap(
    chunks: AsyncIterator[Dict[str, Any]],
    handle: Optional[SSEHandle] = None,
    cleanup: Optional[SessionCleaner] = None,
    trace: Optional[RequestTrace] = None,
) -> AsyncIterator[str]:
    completed = False
    try:
        try:
            async for chunk in chunks:
                if trace is not None:
                    trace.observe_chunk(chunk)
                yield "data: " + json.dumps(
                    chunk, ensure_ascii=False, separators=(",", ":")
                ) + "\n\n"
            completed = True
        except asyncio.CancelledError:
            if trace is not None:
                trace.finish_error("cancelled")
            raise
        except UpstreamError as exc:
            if trace is not None:
                trace.finish_error(exc.code or "upstream_error")
            yield "data: " + json.dumps(
                exc.body(), ensure_ascii=False, separators=(",", ":")
            ) + "\n\n"
        except Exception as exc:  # noqa: BLE001
            LOG.warning("streaming failed: %s", type(exc).__name__)
            if trace is not None:
                trace.finish_error("proxy_stream_error")
            err = UpstreamError(
                "Proxy streaming failed.",
                502,
                "server_error",
                code="proxy_stream_error",
            )
            yield "data: " + json.dumps(
                err.body(), ensure_ascii=False, separators=(",", ":")
            ) + "\n\n"
        finally:
            if handle is not None:
                await handle.aclose()
        yield "data: [DONE]\n\n"
        if completed and trace is not None:
            trace.finish_success()
    finally:
        if cleanup is not None:
            try:
                await asyncio.shield(cleanup())
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                LOG.warning("stream cleanup failed: %s", type(exc).__name__)


# ---------------------------------------------------------------------------
