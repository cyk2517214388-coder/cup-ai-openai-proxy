#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
sxw2api —— 石小问（中国石油大学（北京）校园智能助手）反向代理为 OpenAI 兼容 API。

上游事实（2026-12 抓包/前端 chunk 分析）：
  POST https://assistant.cup.edu.cn/site/ai/compose_chat
  body: {compose_id, content, history, chat_only_id, client_type, deep_search, internet_search, ...}
  响应：text/event-stream，每行 `data: {...}`；或 application/json（部分安全/短答路径）。

本文件只依赖 fastapi + uvicorn + httpx。
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import secrets
import time
from contextlib import asynccontextmanager
from contextvars import ContextVar
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple

import httpx
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.background import BackgroundTask
from starlette.datastructures import MutableHeaders

LOG = logging.getLogger("sxw2api")


def _load_dotenv() -> None:
    """读取脚本同目录的 .env；python-dotenv 缺失时用最小解析器兜底。"""
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if not os.path.exists(path):
        return
    try:
        from dotenv import load_dotenv  # type: ignore

        load_dotenv(path, override=False)
        return
    except Exception:  # noqa: BLE001
        pass
    try:
        with open(path, "r", encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                key = key.strip()
                value = value.strip().strip('"').strip("'")
                if key and key not in os.environ:
                    os.environ[key] = value
    except Exception:  # noqa: BLE001
        LOG.warning("Failed to parse .env; using process environment only")


_load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)


# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------

def env_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


BASE_URL = os.getenv("SXW_BASE_URL", "https://assistant.cup.edu.cn").rstrip("/")
DEFAULT_COMPOSE_ID = int(os.getenv("SXW_COMPOSE_ID", "3"))
CHAT_URL = f"{BASE_URL}/site/ai/compose_chat"
YOUKE_URL = f"{BASE_URL}/site/voom/youke_id"
SESSION_URL = f"{BASE_URL}/site/voom/get_new_session_id"
SESSION_UPDATE_URL = f"{BASE_URL}/site/voom/session_update"
SESSION_DELETE_URL = f"{BASE_URL}/site/voom/session_delete"

APP8_AUTH_TAG = os.getenv("SXW_APP8_AUTH_TAG", "本科生").strip() or "本科生"
APP8_MODEL_NAME = os.getenv("SXW_APP8_MODEL_NAME", "DeepSeek-V4").strip() or "DeepSeek-V4"
APP8_THINKING_BUDGET = max(0, int(os.getenv("SXW_APP8_THINKING_BUDGET", "1000")))
APP8_INTERNET_SEARCH = int(os.getenv("SXW_APP8_INTERNET_SEARCH", "2"))
APP8_DEEP_SEARCH = int(os.getenv("SXW_APP8_DEEP_SEARCH", "2"))

HOST = os.getenv("HOST", "127.0.0.1").strip() or "127.0.0.1"
PROXY_API_KEY = os.getenv("PROXY_API_KEY", "").strip()
HISTORY_LIMIT = max(0, int(os.getenv("HISTORY_LIMIT", "20")))
UPSTREAM_TIMEOUT = float(os.getenv("UPSTREAM_TIMEOUT", "240"))
MAX_CONCURRENCY = max(1, int(os.getenv("MAX_CONCURRENCY", "4")))
QUEUE_TIMEOUT = float(os.getenv("QUEUE_TIMEOUT", "30"))
TRUST_ENV_PROXY = env_bool("TRUST_ENV_PROXY", False)
USE_YOUKE = env_bool("USE_YOUKE", True)
UPSTREAM_COOKIE = os.getenv("SXW_COOKIE", "").strip()
UPSTREAM_MODEL_NAME = os.getenv("UPSTREAM_MODEL_NAME", "").strip()
DEFAULT_MODEL = os.getenv("DEFAULT_MODEL", "shixiaowen")
SYSTEM_MODE = os.getenv("SYSTEM_MODE", "prepend").strip().lower()
IGNORE_TOOLS = env_bool("IGNORE_TOOLS", False)
APP8_IMAGES = env_bool("SXW_APP8_IMAGES", False)
DONE_IS_COMPLETE = env_bool("SXW_DONE_IS_COMPLETE", False)
SESSION_CLEANUP_TIMEOUT = float(os.getenv("SESSION_CLEANUP_TIMEOUT", "5"))
CORS_ORIGINS = [
    item.strip()
    for item in os.getenv(
        "CORS_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173"
    ).split(",")
    if item.strip()
]
COOKIE_COMPOSE_IDS = {8}
LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}
REQUEST_ID: ContextVar[str] = ContextVar("sxw2api_request_id", default="")

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/126.0.0.0 Safari/537.36"
)
UNANSWERABLE_MESSAGE = (
    "根据已知信息无法回答该问题。"
    "您可以尝试以不同的方式描述您的问题，以便我能够更好地理解和帮助您。"
)


# ---------------------------------------------------------------------------
# 模型注册表
# ---------------------------------------------------------------------------

# app 8：DeepSeek 内网，通用问答。需要登录 Cookie（cookie_vjuid_login）和一次会话 ID。
APP8_SPEC: Dict[str, Any] = {
    "compose_id": 8,
    "deep": False,
    "form": True,
    "session": True,
    "model_name": APP8_MODEL_NAME,
    "auth_tag": APP8_AUTH_TAG,
    "thinking_budget": APP8_THINKING_BUDGET,
    "internet_search": APP8_INTERNET_SEARCH,
    "deep_search": APP8_DEEP_SEARCH,
    "execution_agent": "build",
    "desc": "DeepSeek 内网（app 8，通用问答，需登录 Cookie）",
}

def with_app_defaults(spec: Dict[str, Any]) -> Dict[str, Any]:
    """按 compose_id 继承内置应用的默认字段，再合并显式覆盖项。"""
    compose_id = spec.get("compose_id")
    if compose_id == 8:
        merged = dict(APP8_SPEC)
    else:
        merged = {"deep": False}
    merged.update(spec)
    if compose_id is not None:
        merged["compose_id"] = compose_id
    return merged


MODELS: Dict[str, Dict[str, Any]] = {
    # 石小问（本尊）
    "shixiaowen": {
        "compose_id": DEFAULT_COMPOSE_ID,
        "deep": False,
        "desc": "石小问，中国石油大学（北京）校园智能助手",
    },
    "石小问": {
        "compose_id": DEFAULT_COMPOSE_ID,
        "deep": False,
        "desc": "shixiaowen 的中文模型名",
    },
    "shixiaowen-deep": {
        "compose_id": DEFAULT_COMPOSE_ID,
        "deep": True,
        "desc": "石小问，开启深度搜索/思考参数",
    },
    "sxw": {
        "compose_id": DEFAULT_COMPOSE_ID,
        "deep": False,
        "desc": "shixiaowen 的短别名",
    },
    # 上游当前实际使用的模型名，做个兼容别名
    "deepseek-v3": {
        "compose_id": DEFAULT_COMPOSE_ID,
        "deep": False,
        "desc": "兼容别名，实际仍由石小问上游路由",
    },
    "gpt-4o-mini": {
        "compose_id": DEFAULT_COMPOSE_ID,
        "deep": False,
        "desc": "兼容别名，实际仍由石小问上游路由",
    },
    # compose_list 里同站可见的其它应用
    "xiaotu": {
        "compose_id": 60,
        "deep": False,
        "desc": "小图（id=60，图书馆智能问答）",
    },
    # app 8 通用 DeepSeek（需要登录 Cookie）
    "deepseek-inner": dict(APP8_SPEC),
    "deepseek": dict(APP8_SPEC),
    "deepseek-v4": dict(APP8_SPEC),
    "ds-inner": dict(APP8_SPEC),
}

# 允许通过环境变量追加模型：SXW_MODELS='{"my-model":{"compose_id":3,"deep":false}}'
try:
    _extra = json.loads(os.getenv("SXW_MODELS", "{}") or "{}")
    if isinstance(_extra, dict):
        for _k, _v in _extra.items():
            if isinstance(_v, dict) and isinstance(_v.get("compose_id"), int):
                MODELS[str(_k)] = with_app_defaults(dict(_v))
except Exception:  # noqa: BLE001
    LOG.warning("SXW_MODELS 不是合法 JSON，已忽略")


def resolve_model(name: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(name, str):
        return None
    name = name.strip()
    if name in MODELS:
        return with_app_defaults(dict(MODELS[name]))
    # app:<id> 或纯数字，直接指向 compose_id
    match = re.fullmatch(r"(?:app:)?(\d+)", name)
    if match:
        compose_id = int(match.group(1))
        return with_app_defaults({"compose_id": compose_id})
    return None


# ---------------------------------------------------------------------------
# 异常
# ---------------------------------------------------------------------------

class ClientError(Exception):
    def __init__(
        self,
        message: str,
        status_code: int = 400,
        err_type: str = "invalid_request_error",
        param: Optional[str] = None,
        code: Optional[str] = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.err_type = err_type
        self.param = param
        self.code = code

    def body(self) -> Dict[str, Any]:
        error: Dict[str, Any] = {
            "message": self.message,
            "type": self.err_type,
            "param": self.param,
            "code": self.code,
        }
        request_id = REQUEST_ID.get()
        if request_id:
            error["request_id"] = request_id
        return {"error": error}


class UpstreamError(Exception):
    def __init__(
        self,
        message: str,
        status_code: int = 502,
        err_type: str = "upstream_error",
        param: Optional[str] = None,
        code: Optional[str] = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.err_type = err_type
        self.param = param
        self.code = code

    def body(self) -> Dict[str, Any]:
        error: Dict[str, Any] = {
            "message": self.message,
            "type": self.err_type,
            "param": self.param,
            "code": self.code,
        }
        request_id = REQUEST_ID.get()
        if request_id:
            error["request_id"] = request_id
        return {"error": error}


# ---------------------------------------------------------------------------
# 文本 / content 处理
# ---------------------------------------------------------------------------

def content_to_text(content: Any) -> Tuple[str, List[str]]:
    """把 OpenAI message.content 拆成纯文本 + 图片 URL 列表。"""
    if isinstance(content, str):
        return content, []
    if not isinstance(content, list):
        return "", []

    texts: List[str] = []
    images: List[str] = []
    for part in content:
        if isinstance(part, str):
            texts.append(part)
            continue
        if not isinstance(part, dict):
            continue
        ptype = part.get("type")
        if ptype in ("text", "input_text"):
            text = part.get("text")
            if isinstance(text, str):
                texts.append(text)
        elif ptype in ("image_url", "input_image"):
            info = part.get("image_url")
            if isinstance(info, dict):
                info = info.get("url")
            if isinstance(info, str) and info:
                images.append(info)
    return "\n".join(texts), images


def build_messages(messages: Any) -> Tuple[str, List[Dict[str, str]], List[str]]:
    if not isinstance(messages, list) or not messages:
        raise ClientError("messages must be a non-empty array.", param="messages")

    system_texts: List[str] = []
    turns: List[Dict[str, Any]] = []

    for index, message in enumerate(messages):
        if not isinstance(message, dict):
            raise ClientError(f"messages[{index}] must be an object.", param=f"messages[{index}]")
        role = message.get("role")
        if role in ("system", "developer"):
            text, _ = content_to_text(message.get("content"))
            if text.strip():
                system_texts.append(text.strip())
            continue
        if role not in ("user", "assistant", "tool"):
            raise ClientError(
                f"Unsupported role: {role!r}.",
                param=f"messages[{index}].role",
            )
        if role == "tool":
            # 上游没有工具调用协议；把工具结果降级为上下文文本。
            text, _ = content_to_text(message.get("content"))
            if text.strip():
                turns.append({
                    "role": "assistant",
                    "content": f"[工具结果]\n{text}",
                    "is_tool": True,
                    "source_index": index,
                })
            continue

        text, images = content_to_text(message.get("content"))
        has_tool_calls = bool(message.get("tool_calls"))
        if role == "assistant" and not text and has_tool_calls:
            text = json.dumps(message["tool_calls"], ensure_ascii=False)
        turns.append({
            "role": role,
            "content": text,
            "images": images,
            "is_tool_call": has_tool_calls,
            "source_index": index,
        })

    last_user_index: Optional[int] = None
    for i in range(len(turns) - 1, -1, -1):
        if turns[i]["role"] == "user":
            last_user_index = i
            break
    if last_user_index is None:
        raise ClientError("messages must contain at least one user message.", param="messages")

    last = turns[last_user_index]
    content: str = last["content"]
    images: List[str] = last.get("images") or []
    if not content.strip():
        if images:
            content = "请描述这张图片。"
        else:
            raise ClientError("The last user message is empty.", param="messages")

    history = [
        {"role": turn["role"], "content": turn["content"]}
        for turn in turns[:last_user_index]
        if (turn["content"] or "").strip()
    ]
    if HISTORY_LIMIT and len(history) > HISTORY_LIMIT:
        history = history[-HISTORY_LIMIT:]

    trailing = turns[last_user_index + 1:]
    trailing_tools = [
        turn for turn in trailing if turn.get("is_tool") or turn.get("is_tool_call")
    ]
    if trailing_tools and not IGNORE_TOOLS:
        offending = next(
            (turn for turn in trailing_tools if turn.get("is_tool")),
            trailing_tools[0],
        )
        raise ClientError(
            "Trailing tool calls/results are not supported by this upstream. "
            "Set IGNORE_TOOLS=true to send them as plain-text context.",
            param=f"messages[{offending.get('source_index', 0)}]",
            code="tools_not_supported",
        )
    if trailing_tools and IGNORE_TOOLS:
        blocks: List[str] = []
        for turn in trailing_tools:
            label = "[工具结果]" if turn.get("is_tool") else "[工具调用]"
            text = (turn.get("content") or "").strip()
            if text:
                blocks.append(
                    f"{label}（messages[{turn.get('source_index', 0)}]）\n{text}"
                )
        if blocks:
            content = content + "\n\n" + "\n\n".join(blocks)

    if system_texts:
        system_text = "\n\n".join(system_texts)
        if SYSTEM_MODE == "prepend":
            content = f"{system_text}\n\n{content}"
        elif SYSTEM_MODE == "history":
            history = [
                {"role": "user", "content": system_text},
                {"role": "assistant", "content": "收到。"},
            ] + history
        # SYSTEM_MODE == "drop"：忽略 system/developer

    return content, history, images


# ---------------------------------------------------------------------------
# Think 过滤
# ---------------------------------------------------------------------------

_OPEN_RE = re.compile(r"<think>|&lt;think&gt;", re.IGNORECASE)
_CLOSE_RE = re.compile(r"</think>|&lt;/think&gt;", re.IGNORECASE)
_TAG_TEXTS = ("<think>", "</think>", "&lt;think&gt;", "&lt;/think&gt;")


def _partial_tag_len(text: str) -> int:
    """返回末尾仍可能拼成 think 标签的最长后缀长度。"""
    lower = text.lower()
    best = 0
    for tag in _TAG_TEXTS:
        limit = min(len(lower), len(tag) - 1)
        for length in range(limit, 0, -1):
            if lower.endswith(tag[:length]):
                if length > best:
                    best = length
                break
    return best


class ThinkFilter:
    """把上游泄漏的 <think>...</think>（含转义形态）拆成正文与推理。"""

    def __init__(self) -> None:
        self.pending = ""
        self.inside = False

    def feed(self, chunk: str) -> Tuple[str, str]:
        self.pending += chunk
        text_parts: List[str] = []
        reason_parts: List[str] = []

        while True:
            if self.inside:
                match = _CLOSE_RE.search(self.pending)
                if not match:
                    keep = _partial_tag_len(self.pending)
                    cut = len(self.pending) - keep
                    if cut > 0:
                        reason_parts.append(self.pending[:cut])
                        self.pending = self.pending[cut:]
                    break
                reason_parts.append(self.pending[: match.start()])
                self.pending = self.pending[match.end():]
                self.inside = False
            else:
                match = _OPEN_RE.search(self.pending)
                if not match:
                    keep = _partial_tag_len(self.pending)
                    cut = len(self.pending) - keep
                    if cut > 0:
                        text_parts.append(self.pending[:cut])
                        self.pending = self.pending[cut:]
                    break
                text_parts.append(self.pending[: match.start()])
                self.pending = self.pending[match.end():]
                self.inside = True

        return "".join(text_parts), "".join(reason_parts)

    def flush(self) -> Tuple[str, str]:
        if not self.pending:
            return "", ""
        if self.inside:
            reason, self.pending = self.pending, ""
            return "", reason
        text, self.pending = self.pending, ""
        return text, ""


# ---------------------------------------------------------------------------
# 上游响应解析
# ---------------------------------------------------------------------------

def _original_stream(d: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    ext = d.get("ext")
    if not isinstance(ext, dict):
        return None
    raw = ext.get("original_stream")
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            obj = json.loads(raw)
            return obj if isinstance(obj, dict) else None
        except Exception:  # noqa: BLE001
            return None
    return None


def normalize_usage(usage: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(usage, dict):
        return None
    try:
        prompt = int(usage.get("prompt_tokens") or 0)
        completion = int(usage.get("completion_tokens") or 0)
        total = int(usage.get("total_tokens") or (prompt + completion))
    except (TypeError, ValueError):
        return None
    out: Dict[str, Any] = {
        "prompt_tokens": prompt,
        "completion_tokens": completion,
        "total_tokens": total,
    }
    details = usage.get("completion_tokens_details")
    if isinstance(details, dict):
        reasoning = details.get("reasoning_tokens")
        if isinstance(reasoning, int):
            out["completion_tokens_details"] = {"reasoning_tokens": reasoning}
    return out


def usage_from_d(d: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    ext = d.get("ext")
    if isinstance(ext, dict):
        direct = ext.get("usage")
        normalized = normalize_usage(direct)
        if normalized:
            return normalized
    original = _original_stream(d)
    if original:
        return normalize_usage(original.get("usage"))
    return None


def delta_from_d(d: Dict[str, Any]) -> str:
    answer = d.get("answer")
    if isinstance(answer, str) and answer:
        return answer
    original = _original_stream(d)
    if original:
        choices = original.get("choices")
        if isinstance(choices, list) and choices:
            delta = choices[0].get("delta") if isinstance(choices[0], dict) else None
            if isinstance(delta, dict):
                content = delta.get("content")
                if isinstance(content, str) and content:
                    return content
    return ""


def _upstream_code_error(code: Any) -> UpstreamError:
    if str(code) == "10042":
        return UpstreamError(
            "Upstream login expired; refresh SXW_COOKIE.",
            401,
            "authentication_error",
            code="upstream_login_expired",
        )
    return UpstreamError(
        "Upstream request failed.",
        502,
        "upstream_error",
        code="upstream_error",
    )


async def iter_sse(
    resp: httpx.Response, done_is_complete: bool = False
) -> AsyncIterator[Dict[str, Any]]:
    async for line in resp.aiter_lines():
        if not line:
            continue
        if line.startswith(":"):
            continue
        if not line.startswith("data:"):
            continue
        payload = line[5:].strip()
        if not payload:
            continue
        if payload in ("[DONE]", "DONE"):
            if done_is_complete:
                yield {"e": 1, "d": {}}
            break
        if payload.lower() in ("ping", "heartbeat", "keepalive"):
            continue
        try:
            obj = json.loads(payload)
        except json.JSONDecodeError:
            raise UpstreamError(
                "Upstream sent a malformed SSE event.",
                502,
                "upstream_error",
                code="upstream_bad_event",
            ) from None
        if not isinstance(obj, dict):
            raise UpstreamError(
                "Upstream sent a malformed SSE event.",
                502,
                "upstream_error",
                code="upstream_bad_event",
            )
        yield obj


def extract_json_answer(obj: Any) -> Tuple[str, Optional[Dict[str, Any]]]:
    if not isinstance(obj, dict):
        raise UpstreamError(
            "Upstream returned an invalid response.",
            502,
            "upstream_error",
            code="upstream_invalid_response",
        )
    code = obj.get("e")
    if code not in (0, None):
        raise _upstream_code_error(code)

    data = obj.get("d")
    if not isinstance(data, dict):
        raise UpstreamError(
            "Upstream returned no data.",
            502,
            "upstream_error",
            code="upstream_no_data",
        )

    usage = usage_from_d(data)
    answer = data.get("answer")
    if isinstance(answer, str) and answer.strip():
        return answer, usage

    ext = data.get("ext")
    if isinstance(ext, dict):
        nodes = ext.get("runtime_node_output")
        if isinstance(nodes, list):
            # 25 号节点在 JSON 短答路径里经常是最终模型回答。
            for node in nodes:
                if not isinstance(node, dict) or str(node.get("node_key")) != "25":
                    continue
                output = node.get("output")
                if isinstance(output, dict):
                    candidate = output.get("answer")
                    if isinstance(candidate, str) and candidate.strip() and candidate.strip() not in {"合规", "违规"}:
                        return candidate, usage
            # 其它节点兜底：跳过合规标签和纯数字（有些节点是评分/计数）。
            for node in nodes:
                if not isinstance(node, dict):
                    continue
                output = node.get("output")
                if not isinstance(output, dict):
                    continue
                candidate = output.get("answer")
                if not isinstance(candidate, str):
                    continue
                candidate = candidate.strip()
                if not candidate or candidate in {"合规", "违规"} or candidate.isdigit():
                    continue
                return candidate, usage

    original = _original_stream(data)
    if original:
        choices = original.get("choices")
        if isinstance(choices, list) and choices:
            message = choices[0].get("message") if isinstance(choices[0], dict) else None
            if isinstance(message, dict):
                content = message.get("content")
                if isinstance(content, str) and content.strip():
                    return content, usage

    return UNANSWERABLE_MESSAGE, usage


async def single_event(answer: str, usage: Optional[Dict[str, Any]]) -> AsyncIterator[Dict[str, Any]]:
    data: Dict[str, Any] = {"answer": answer, "ext": {}}
    if usage:
        data["ext"]["usage"] = usage
    yield {"e": 1, "d": data}


# ---------------------------------------------------------------------------
# OpenAI 协议转换
# ---------------------------------------------------------------------------

def make_chunk(
    chat_id: str,
    model: str,
    created: int,
    delta: Dict[str, Any],
    finish_reason: Optional[str] = None,
) -> Dict[str, Any]:
    return {
        "id": chat_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [
            {
                "index": 0,
                "delta": delta,
                "finish_reason": finish_reason,
            }
        ],
    }


def _finish_reason_from(event: Dict[str, Any], data: Dict[str, Any]) -> str:
    candidates: List[Any] = [event.get("finish_reason"), data.get("finish_reason")]
    ext = data.get("ext")
    if isinstance(ext, dict):
        candidates.append(ext.get("finish_reason"))
    original = _original_stream(data)
    if original:
        choices = original.get("choices")
        if isinstance(choices, list) and choices and isinstance(choices[0], dict):
            candidates.append(choices[0].get("finish_reason"))
    for value in candidates:
        if isinstance(value, str) and value in {
            "stop", "length", "content_filter", "tool_calls"
        }:
            return value
    return "stop"


async def iter_openai_chunks(
    events: AsyncIterator[Dict[str, Any]],
    model: str,
    chat_id: str,
    created: int,
    include_usage: bool,
) -> AsyncIterator[Dict[str, Any]]:
    state: Dict[str, Any] = {
        "raw": [],
        "usage": None,
        "completed": False,
        "finish_reason": "stop",
    }
    think = ThinkFilter()

    # OpenAI 流式首包先给 role。
    yield make_chunk(chat_id, model, created, {"role": "assistant", "content": ""})

    async for event in events:
        if not isinstance(event, dict):
            continue
        code = event.get("e")
        data = event.get("d")

        if isinstance(data, dict):
            usage = usage_from_d(data)
            if usage:
                state["usage"] = usage

        if code not in (0, 1):
            raise _upstream_code_error(code)

        if not isinstance(data, dict):
            if code == 1:
                raise UpstreamError(
                    "Upstream sent an invalid completion event.",
                    502,
                    "upstream_error",
                    code="upstream_bad_completion",
                )
            message = event.get("m")
            if message and message != "操作成功":
                raise UpstreamError(
                    "Upstream reported an error.",
                    502,
                    "upstream_error",
                    code="upstream_error",
                )
            continue

        if state["completed"]:
            # 结束事件之后通常只剩 usage（有的版本单独一包），上面已经采集。
            continue

        delta = ""
        if code == 1:
            full = data.get("answer")
            raw = "".join(state["raw"])
            if isinstance(full, str) and full:
                if full.startswith(raw):
                    delta = full[len(raw):]
                    state["raw"] = [full]
                elif full == raw:
                    delta = ""
                else:
                    delta = full
                    state["raw"].append(full)
            state["completed"] = True
            state["finish_reason"] = _finish_reason_from(event, data)
        else:
            delta = delta_from_d(data)
            if delta:
                state["raw"].append(delta)

        if not delta:
            continue

        text, reasoning = think.feed(delta)
        if text:
            yield make_chunk(chat_id, model, created, {"content": text})
        if reasoning:
            yield make_chunk(chat_id, model, created, {"reasoning_content": reasoning})

    text, reasoning = think.flush()
    if text:
        yield make_chunk(chat_id, model, created, {"content": text})
    if reasoning:
        yield make_chunk(chat_id, model, created, {"reasoning_content": reasoning})

    if not state["completed"]:
        raise UpstreamError(
            "Upstream stream ended without a completion event.",
            502,
            "upstream_error",
            code="upstream_incomplete_stream",
        )

    yield make_chunk(chat_id, model, created, {}, state["finish_reason"])

    if include_usage and state["usage"]:
        yield {
            "id": chat_id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": model,
            "choices": [],
            "usage": state["usage"],
        }


async def collect_chat(
    events: AsyncIterator[Dict[str, Any]],
    model: str,
    chat_id: str,
    created: int,
) -> Tuple[str, str, Optional[Dict[str, Any]], str]:
    text_parts: List[str] = []
    reasoning_parts: List[str] = []
    usage: Optional[Dict[str, Any]] = None
    finish_reason = "stop"

    async for chunk in iter_openai_chunks(events, model, chat_id, created, True):
        choices = chunk.get("choices")
        if isinstance(choices, list) and choices and isinstance(choices[0], dict):
            choice = choices[0]
            delta = choice.get("delta")
            if isinstance(delta, dict):
                content = delta.get("content")
                if isinstance(content, str) and content:
                    text_parts.append(content)
                reasoning = delta.get("reasoning_content")
                if isinstance(reasoning, str) and reasoning:
                    reasoning_parts.append(reasoning)
            reason = choice.get("finish_reason")
            if isinstance(reason, str) and reason:
                finish_reason = reason
        if isinstance(chunk.get("usage"), dict):
            usage = chunk["usage"]

    return "".join(text_parts), "".join(reasoning_parts), usage, finish_reason


def build_chat_response(
    chat_id: str,
    model: str,
    created: int,
    text: str,
    reasoning: str,
    usage: Optional[Dict[str, Any]],
    finish_reason: str = "stop",
) -> Dict[str, Any]:
    message: Dict[str, Any] = {"role": "assistant", "content": text}
    if reasoning:
        message["reasoning_content"] = reasoning
    response: Dict[str, Any] = {
        "id": chat_id,
        "object": "chat.completion",
        "created": created,
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": message,
                "finish_reason": finish_reason,
            }
        ],
    }
    if usage:
        response["usage"] = usage
    return response


# ---------------------------------------------------------------------------
# 上游请求
# ---------------------------------------------------------------------------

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
        "Origin": BASE_URL,
        "Referer": f"{BASE_URL}/page/front/Mnewdesign/chat?app={compose_id}",
        "User-Agent": USER_AGENT,
        "Accept-Language": "zh-CN,zh;q=0.9",
    }
    if UPSTREAM_COOKIE and compose_id in COOKIE_COMPOSE_IDS:
        headers["Cookie"] = UPSTREAM_COOKIE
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
    fields["compose_id"] = str(payload.get("compose_id") or APP8_SPEC["compose_id"])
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
    if not USE_YOUKE:
        return ""
    if rt.youke and (time.time() - rt.youke_ts) < 1800:
        return rt.youke
    async with rt.youke_lock:
        if rt.youke and (time.time() - rt.youke_ts) < 1800:
            return rt.youke
        try:
            resp = await rt.client.get(YOUKE_URL, headers=upstream_headers(DEFAULT_COMPOSE_ID), timeout=10.0)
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
            SESSION_URL,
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
            raise _upstream_code_error(obj.get("e"))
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
        if str(obj.get("e")) == "10042":
            raise _upstream_code_error(obj.get("e"))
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
            SESSION_UPDATE_URL,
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
            SESSION_DELETE_URL,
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
                timeout=SESSION_CLEANUP_TIMEOUT,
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

    compose_id = int(payload.get("compose_id") or DEFAULT_COMPOSE_ID)
    try:
        headers = upstream_headers(compose_id)
        if spec and spec.get("form"):
            fields = build_form_fields(payload)
            files = {key: (None, value) for key, value in fields.items()}
            headers.pop("Content-Type", None)
            request = rt.client.build_request("POST", CHAT_URL, files=files, headers=headers)
        else:
            request = rt.client.build_request("POST", CHAT_URL, json=payload, headers=headers)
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
# Chat 核心
# ---------------------------------------------------------------------------

def prepare_request(body: Any) -> Tuple[str, Dict[str, Any], Dict[str, Any], bool, bool]:
    if not isinstance(body, dict):
        raise ClientError("The request body must be a JSON object.")

    if "model" in body:
        model = body.get("model")
        if not isinstance(model, str) or not model.strip():
            raise ClientError("model must be a non-empty string.", param="model")
        model = model.strip()
    else:
        model = DEFAULT_MODEL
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
        if not IGNORE_TOOLS:
            raise ClientError(
                "tools/functions are not supported by this upstream. "
                "Set IGNORE_TOOLS=true to drop them and use plain chat.",
                param="tools",
            )

    response_format = body.get("response_format")
    if isinstance(response_format, dict) and response_format.get("type") not in (None, "text"):
        raise ClientError("Only response_format=text is supported.", param="response_format")

    content, history, images = build_messages(body.get("messages"))
    if spec.get("form") and images and not APP8_IMAGES:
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
        payload["auth_tag"] = str(spec.get("auth_tag") or APP8_AUTH_TAG)
        payload["model_name"] = str(spec.get("model_name") or APP8_MODEL_NAME)
        payload["thinking_budget"] = int(spec.get("thinking_budget") or APP8_THINKING_BUDGET)
        payload["internet_search"] = int(spec.get("internet_search") or APP8_INTERNET_SEARCH)
        payload["deep_search"] = int(spec.get("deep_search") or APP8_DEEP_SEARCH)
        payload["execution_context"] = {"agent": str(spec.get("execution_agent") or "build")}
    elif UPSTREAM_MODEL_NAME:
        payload["model_name"] = UPSTREAM_MODEL_NAME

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
) -> JSONResponse:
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
    model, spec, payload, stream, include_usage = prepare_request(body)
    compose_id = int(payload.get("compose_id") or DEFAULT_COMPOSE_ID)

    youke = await ensure_youke(rt)
    if youke:
        payload["youke_sign"] = youke

    session_id: Optional[str] = None
    cleanup: Optional[SessionCleaner] = None
    queue_held = False
    try:
        try:
            await asyncio.wait_for(rt.sem.acquire(), timeout=QUEUE_TIMEOUT)
        except asyncio.TimeoutError:
            busy = UpstreamError(
                "Proxy is busy; retry later.",
                503,
                "server_error",
                code="queue_timeout",
            )
            return _error_response(busy, None)
        queue_held = True

        if spec.get("session") or compose_id == 8:
            try:
                session_id = await ensure_session(rt, compose_id, youke)
            except UpstreamError as exc:
                return _error_response(exc, None)
            payload["session_id"] = session_id
            cleanup = _session_cleaner(rt, compose_id, session_id)

        chat_id = "chatcmpl-" + secrets.token_hex(12)
        created = int(time.time())
        queue_held = False
        upstream, kind = await open_upstream(rt, payload, spec, acquired=True)
    except UpstreamError as exc:
        return _error_response(exc, cleanup)
    except asyncio.CancelledError:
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
        return _error_response(err, cleanup)
    finally:
        if queue_held:
            rt.sem.release()

    if kind == "json":
        try:
            answer, usage = extract_json_answer(upstream)
        except UpstreamError as exc:
            return _error_response(exc, cleanup)

        events = single_event(answer, usage)
        if not stream:
            try:
                text, reasoning, collected_usage, finish_reason = await collect_chat(
                    events, model, chat_id, created
                )
            except UpstreamError as exc:
                return _error_response(exc, cleanup)
            except Exception as exc:  # noqa: BLE001
                LOG.warning("upstream processing failed: %s", type(exc).__name__)
                err = UpstreamError(
                    "Upstream processing failed.",
                    502,
                    "upstream_error",
                    code="upstream_processing_error",
                )
                return _error_response(err, cleanup)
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
            sse_wrap(chunks, None, cleanup),
            media_type="text/event-stream",
            headers=SSE_HEADERS,
            background=BackgroundTask(_finalize_stream, None, cleanup),
        )

    handle: SSEHandle = upstream
    events = iter_sse(handle.resp, DONE_IS_COMPLETE)

    if stream:
        chunks = iter_openai_chunks(events, model, chat_id, created, include_usage)
        return StreamingResponse(
            sse_wrap(chunks, handle, cleanup),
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
            return _error_response(exc, cleanup)
        except Exception as exc:  # noqa: BLE001
            LOG.warning("upstream processing failed: %s", type(exc).__name__)
            err = UpstreamError(
                "Upstream processing failed.",
                502,
                "upstream_error",
                code="upstream_processing_error",
            )
            return _error_response(err, cleanup)
    finally:
        await handle.aclose()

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
) -> AsyncIterator[str]:
    try:
        try:
            async for chunk in chunks:
                yield "data: " + json.dumps(
                    chunk, ensure_ascii=False, separators=(",", ":")
                ) + "\n\n"
        except UpstreamError as exc:
            yield "data: " + json.dumps(
                exc.body(), ensure_ascii=False, separators=(",", ":")
            ) + "\n\n"
        except Exception as exc:  # noqa: BLE001
            LOG.warning("streaming failed: %s", type(exc).__name__)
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
    finally:
        if cleanup is not None:
            try:
                await asyncio.shield(cleanup())
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                LOG.warning("stream cleanup failed: %s", type(exc).__name__)


# ---------------------------------------------------------------------------
# FastAPI 应用
# ---------------------------------------------------------------------------

class Runtime:
    def __init__(self) -> None:
        self.client: Optional[httpx.AsyncClient] = None
        self.sem: Optional[asyncio.Semaphore] = None
        self.youke_lock = asyncio.Lock()
        self.youke = ""
        self.youke_ts = 0.0


def validate_config() -> None:
    if (UPSTREAM_COOKIE or HOST not in LOOPBACK_HOSTS) and not PROXY_API_KEY:
        raise RuntimeError(
            "PROXY_API_KEY is required when SXW_COOKIE is set or HOST is non-loopback."
        )


@asynccontextmanager
async def lifespan(app: FastAPI):
    validate_config()
    rt = Runtime()
    rt.client = httpx.AsyncClient(
        timeout=httpx.Timeout(UPSTREAM_TIMEOUT, connect=10.0, write=30.0, pool=10.0),
        trust_env=TRUST_ENV_PROXY,
        follow_redirects=True,
        limits=httpx.Limits(max_connections=MAX_CONCURRENCY * 2, max_keepalive_connections=MAX_CONCURRENCY),
    )
    rt.sem = asyncio.Semaphore(MAX_CONCURRENCY)
    app.state.rt = rt
    LOG.info(
        "sxw2api started: base=%s compose=%s models=%s concurrency=%s",
        BASE_URL,
        DEFAULT_COMPOSE_ID,
        ",".join(MODELS.keys()),
        MAX_CONCURRENCY,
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
    allow_origins=CORS_ORIGINS,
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
    if not PROXY_API_KEY:
        return None
    auth = request.headers.get("authorization", "")
    token = ""
    if auth.lower().startswith("bearer "):
        token = auth[7:].strip()
    elif request.headers.get("x-api-key"):
        token = request.headers.get("x-api-key", "").strip()
    if token != PROXY_API_KEY:
        err = UpstreamError("Invalid API key.", 401, "authentication_error", code="invalid_api_key")
        return JSONResponse(err.body(), status_code=401)
    return None


@app.get("/")
async def root():
    return {
        "name": "sxw2api",
        "description": "石小问 OpenAI 兼容反向代理",
        "base": BASE_URL,
        "compose_id": DEFAULT_COMPOSE_ID,
        "endpoints": ["/v1/models", "/v1/chat/completions", "/health"],
    }


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "base": BASE_URL,
        "compose_id": DEFAULT_COMPOSE_ID,
        "default_model": DEFAULT_MODEL,
        "models": list(MODELS.keys()),
    }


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
            for name in MODELS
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
        host=HOST,
        port=int(os.getenv("PORT", "8787")),
        log_level=os.getenv("LOG_LEVEL", "info").lower(),
    )
