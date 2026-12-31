"""Upstream HTTP, guest session, app-session and streaming handle management."""
from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, Dict, List, Optional, Tuple

import httpx

import config
from errors import UpstreamError, _upstream_code_error

LOG = logging.getLogger("sxw2api")


class SSEHandle:
    def __init__(self, resp: httpx.Response, sem: asyncio.Semaphore) -> None:
        self.resp = resp
        self.sem = sem
        self.closed = False

    async def aclose(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            await self.resp.aclose()
        except Exception as exc:  # noqa: BLE001
            LOG.debug("failed to close upstream stream: %s", type(exc).__name__)
        finally:
            self.sem.release()


def upstream_headers(compose_id: int) -> Dict[str, str]:
    headers = {
        "Accept": "text/event-stream, application/json, */*",
        "Content-Type": "application/json; charset=utf-8",
        "Origin": config.BASE_URL,
        "Referer": f"{config.BASE_URL}/page/front/Mnewdesign/chat?app={compose_id}",
        "User-Agent": config.USER_AGENT,
        "Accept-Language": "zh-CN,zh;q=0.9",
    }
    if config.UPSTREAM_COOKIE and compose_id in config.COOKIE_COMPOSE_IDS:
        headers["Cookie"] = config.UPSTREAM_COOKIE
    return headers


def build_form_fields(payload: Dict[str, Any]) -> Dict[str, str]:
    fields: Dict[str, str] = {}
    for key in (
        "content",
        "auth_tag",
        "model_name",
        "thinking_budget",
        "internet_search",
        "deep_search",
        "temperature",
        "max_tokens",
        "session_id",
        "chat_only_id",
    ):
        value = payload.get(key)
        if value is None or value == "":
            continue
        fields[key] = str(value)
    fields["compose_id"] = str(payload.get("compose_id") or config.APP8_SPEC["compose_id"])
    images = payload.get("image_url")
    if images:
        fields["image_url"] = json.dumps(images, ensure_ascii=False)
    execution = payload.get("execution_context")
    agent = execution.get("agent") if isinstance(execution, dict) else None
    fields["execution_context[agent]"] = str(agent or "build")
    history = payload.get("history")
    if isinstance(history, list):
        for index, message in enumerate(history):
            if not isinstance(message, dict):
                continue
            role = message.get("role")
            content = message.get("content")
            if role is None or content is None:
                continue
            fields[f"history[{index}][role]"] = str(role)
            fields[f"history[{index}][content]"] = str(content)
    return fields


async def ensure_youke(rt: "Runtime") -> str:
    if not config.USE_YOUKE:
        return ""
    if rt.youke and (time.time() - rt.youke_ts) < 1800:
        return rt.youke
    async with rt.youke_lock:
        if rt.youke and (time.time() - rt.youke_ts) < 1800:
            return rt.youke
        try:
            resp = await rt.client.get(config.YOUKE_URL, headers=upstream_headers(config.DEFAULT_COMPOSE_ID), timeout=10.0)
            obj = resp.json()
            value = obj.get("d") if isinstance(obj, dict) else None
            if isinstance(value, str) and value:
                rt.youke = value
                rt.youke_ts = time.time()
                LOG.info("guest id acquired")
        except Exception as exc:  # noqa: BLE001
            LOG.warning(
                "guest id fetch failed, continuing without youke_sign: %s",
                type(exc).__name__,
            )
    return rt.youke


async def ensure_session(rt: "Runtime", compose_id: int, youke: str) -> str:
    params: Dict[str, Any] = {"compose_id": compose_id}
    if youke:
        params["youke_sign"] = youke
    try:
        resp = await rt.client.get(
            config.SESSION_URL,
            params=params,
            headers=upstream_headers(compose_id),
            timeout=15.0,
        )
        try:
            obj = resp.json()
        except Exception:  # noqa: BLE001
            obj = None
    except httpx.TimeoutException:
        raise UpstreamError(
            "Session creation timed out.",
            504,
            "session_error",
            code="upstream_session_timeout",
        ) from None
    except httpx.HTTPError:
        raise UpstreamError(
            "Session creation failed.",
            502,
            "session_error",
            code="upstream_session_error",
        ) from None
    except Exception:  # noqa: BLE001
        raise UpstreamError(
            "Session creation failed.",
            502,
            "session_error",
            code="upstream_session_error",
        ) from None

    if resp.status_code != 200:
        if isinstance(obj, dict) and str(obj.get("e")) == "10042":
            raise _upstream_code_error(obj.get("e"), obj.get("m"))
        raise UpstreamError(
            "Session creation failed.",
            502,
            "session_error",
            code="upstream_session_error",
        )
    if not isinstance(obj, dict):
        raise UpstreamError(
            "Session creation failed.",
            502,
            "session_error",
            code="upstream_session_error",
        )
    if str(obj.get("e")) != "0":
        if str(obj.get("e")) == "10042" or "暂无权限" in str(obj.get("m") or ""):
            raise _upstream_code_error(obj.get("e"), obj.get("m"))
        raise UpstreamError(
            "Session creation failed.",
            502,
            "session_error",
            code="upstream_session_error",
        )
    session_id = obj.get("d")
    if not isinstance(session_id, str) or not session_id:
        raise UpstreamError(
            "Session creation failed.",
            502,
            "session_error",
            code="upstream_session_error",
        )
    return session_id


async def _session_response_ok(resp: httpx.Response) -> bool:
    try:
        obj = resp.json()
    except Exception:  # noqa: BLE001
        return False
    return (
        resp.status_code == 200
        and isinstance(obj, dict)
        and str(obj.get("e")) == "0"
    )


async def delete_session(rt: "Runtime", compose_id: int, session_id: str) -> bool:
    headers = upstream_headers(compose_id)
    headers.pop("Content-Type", None)
    confirmed = False
    try:
        resp = await rt.client.post(
            config.SESSION_UPDATE_URL,
            files={
                "session_id": (None, session_id),
                "is_delete": (None, "1"),
                "last_content": (None, ""),
            },
            headers=headers,
            timeout=10.0,
        )
        confirmed = await _session_response_ok(resp)
    except Exception as exc:  # noqa: BLE001
        LOG.warning("session cleanup update failed: %s", type(exc).__name__)
    if confirmed:
        return True

    try:
        resp = await rt.client.post(
            config.SESSION_DELETE_URL,
            files={"session_id": (None, session_id)},
            headers=headers,
            timeout=10.0,
        )
        confirmed = await _session_response_ok(resp)
    except Exception as exc:  # noqa: BLE001
        LOG.warning("session cleanup fallback failed: %s", type(exc).__name__)
    if not confirmed:
        LOG.warning("session cleanup unconfirmed")
    return confirmed


class SessionCleaner:
    """会话清理只执行一次；清理超时或失败都不覆盖已生成的回答。"""

    def __init__(self, rt: "Runtime", compose_id: int, session_id: str) -> None:
        self.rt = rt
        self.compose_id = compose_id
        self.session_id = session_id
        self.done = False

    async def __call__(self) -> None:
        if self.done:
            return
        self.done = True
        try:
            await asyncio.wait_for(
                delete_session(self.rt, self.compose_id, self.session_id),
                timeout=config.SESSION_CLEANUP_TIMEOUT,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            LOG.warning("session cleanup timed out or failed: %s", type(exc).__name__)


async def _safe_close_response(resp: Optional[httpx.Response]) -> None:
    if resp is None:
        return
    try:
        await resp.aclose()
    except Exception as exc:  # noqa: BLE001
        LOG.debug("failed to close upstream response: %s", type(exc).__name__)


async def open_upstream(
    rt: "Runtime",
    payload: Dict[str, Any],
    spec: Optional[Dict[str, Any]] = None,
    acquired: bool = False,
) -> Tuple[Any, str]:
    if not acquired:
        await rt.sem.acquire()
    released = False

    def release() -> None:
        nonlocal released
        if not released:
            released = True
            rt.sem.release()

    compose_id = int(payload.get("compose_id") or config.DEFAULT_COMPOSE_ID)
    try:
        headers = upstream_headers(compose_id)
        if spec and spec.get("form"):
            fields = build_form_fields(payload)
            files = {key: (None, value) for key, value in fields.items()}
            headers.pop("Content-Type", None)
            request = rt.client.build_request("POST", config.CHAT_URL, files=files, headers=headers)
        else:
            request = rt.client.build_request("POST", config.CHAT_URL, json=payload, headers=headers)
        resp = await rt.client.send(request, stream=True)
    except httpx.TimeoutException:
        release()
        raise UpstreamError(
            "Upstream request timed out.",
            504,
            "upstream_timeout",
            code="upstream_timeout",
        ) from None
    except httpx.HTTPError:
        release()
        raise UpstreamError(
            "Upstream connection failed.",
            502,
            "upstream_error",
            code="upstream_connection_error",
        ) from None
    except BaseException:
        release()
        raise

    try:
        if resp.status_code != 200:
            LOG.warning("upstream returned HTTP %s", resp.status_code)
            try:
                await resp.aread()
            except httpx.TimeoutException:
                raise UpstreamError(
                    "Upstream error response timed out.",
                    504,
                    "upstream_timeout",
                    code="upstream_timeout",
                ) from None
            except httpx.HTTPError:
                raise UpstreamError(
                    "Upstream error response could not be read.",
                    502,
                    "upstream_error",
                    code="upstream_connection_error",
                ) from None
            raise UpstreamError(
                f"Upstream returned HTTP {resp.status_code}.",
                502,
                "upstream_error",
                code="upstream_http_error",
            )

        content_type = (resp.headers.get("content-type") or "").lower()
        if "text/event-stream" in content_type:
            handle = SSEHandle(resp, rt.sem)
            released = True
            return handle, "sse"

        try:
            raw = await resp.aread()
        except httpx.TimeoutException:
            raise UpstreamError(
                "Upstream response body timed out.",
                504,
                "upstream_timeout",
                code="upstream_timeout",
            ) from None
        except httpx.HTTPError:
            raise UpstreamError(
                "Upstream response body could not be read.",
                502,
                "upstream_error",
                code="upstream_connection_error",
            ) from None
        await _safe_close_response(resp)
        release()
        try:
            obj = json.loads(raw)
        except Exception:  # noqa: BLE001
            raise UpstreamError(
                "Upstream returned invalid JSON.",
                502,
                "upstream_error",
                code="upstream_invalid_json",
            ) from None
        return obj, "json"
    except BaseException:
        if not released:
            await _safe_close_response(resp)
            release()
        raise


# ---------------------------------------------------------------------------



class Runtime:
    def __init__(self) -> None:
        self.client: Optional[httpx.AsyncClient] = None
        self.sem: Optional[asyncio.Semaphore] = None
        self.youke_lock = asyncio.Lock()
        self.youke = ""
        self.youke_ts = 0.0


