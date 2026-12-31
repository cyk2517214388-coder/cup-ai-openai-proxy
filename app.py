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
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple

import httpx
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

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

PROXY_API_KEY = os.getenv("PROXY_API_KEY", "").strip()
HISTORY_LIMIT = max(0, int(os.getenv("HISTORY_LIMIT", "20")))
UPSTREAM_TIMEOUT = float(os.getenv("UPSTREAM_TIMEOUT", "240"))
MAX_CONCURRENCY = max(1, int(os.getenv("MAX_CONCURRENCY", "4")))
TRUST_ENV_PROXY = env_bool("TRUST_ENV_PROXY", False)
USE_YOUKE = env_bool("USE_YOUKE", True)
UPSTREAM_COOKIE = os.getenv("SXW_COOKIE", "").strip()
UPSTREAM_MODEL_NAME = os.getenv("UPSTREAM_MODEL_NAME", "").strip()
DEFAULT_MODEL = os.getenv("DEFAULT_MODEL", "shixiaowen")
SYSTEM_MODE = os.getenv("SYSTEM_MODE", "prepend").strip().lower()
IGNORE_TOOLS = env_bool("IGNORE_TOOLS", False)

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
                MODELS[str(_k)] = _v
except Exception:  # noqa: BLE001
    LOG.warning("SXW_MODELS 不是合法 JSON，已忽略")


def resolve_model(name: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(name, str):
        return None
    name = name.strip()
    if name in MODELS:
        return dict(MODELS[name])
    # app:<id> 或纯数字，直接指向 compose_id
    match = re.fullmatch(r"(?:app:)?(\d+)", name)
    if match:
        compose_id = int(match.group(1))
        if compose_id == 8:
            return dict(APP8_SPEC)
        return {"compose_id": compose_id, "deep": False}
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
        return {
            "error": {
                "message": self.message,
                "type": self.err_type,
                "param": self.param,
                "code": self.code,
            }
        }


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
        return {
            "error": {
                "message": self.message,
                "type": self.err_type,
                "param": self.param,
                "code": self.code,
            }
        }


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
                turns.append({"role": "assistant", "content": f"[工具结果]\n{text}"})
            continue

        text, images = content_to_text(message.get("content"))
        if role == "assistant" and not text and message.get("tool_calls"):
            text = json.dumps(message["tool_calls"], ensure_ascii=False)
        turns.append({"role": role, "content": text, "images": images})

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
_MAX_TAG = 16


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
                    if len(self.pending) > _MAX_TAG:
                        reason_parts.append(self.pending[:-_MAX_TAG])
                        self.pending = self.pending[-_MAX_TAG:]
                    break
                reason_parts.append(self.pending[: match.start()])
                self.pending = self.pending[match.end():]
                self.inside = False
            else:
                match = _OPEN_RE.search(self.pending)
                if not match:
                    if len(self.pending) > _MAX_TAG:
                        text_parts.append(self.pending[:-_MAX_TAG])
                        self.pending = self.pending[-_MAX_TAG:]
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


async def iter_sse(resp: httpx.Response) -> AsyncIterator[Dict[str, Any]]:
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
            break
        try:
            obj = json.loads(payload)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict):
            yield obj


def extract_json_answer(obj: Any) -> Tuple[str, Optional[Dict[str, Any]]]:
    if not isinstance(obj, dict):
        raise UpstreamError("Upstream returned an invalid response.")
    code = obj.get("e")
    if code not in (0, None):
        if str(code) == "10042":
            raise UpstreamError(str(obj.get("m") or "请登录"), 401, "authentication_error")
        raise UpstreamError(str(obj.get("m") or "Upstream request failed."), 502)

    data = obj.get("d")
    if not isinstance(data, dict):
        raise UpstreamError(str(obj.get("m") or "Upstream returned no data."), 502)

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


async def iter_openai_chunks(
    events: AsyncIterator[Dict[str, Any]],
    model: str,
    chat_id: str,
    created: int,
    include_usage: bool,
) -> AsyncIterator[Dict[str, Any]]:
    state: Dict[str, Any] = {"raw": [], "usage": None, "finished": False}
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
            if str(code) == "10042":
                raise UpstreamError(str(event.get("m") or "请登录"), 401, "authentication_error")
            raise UpstreamError(str(event.get("m") or "Upstream error."), 502)

        if not isinstance(data, dict):
            if code == 1:
                raise UpstreamError(str(event.get("m") or "Upstream error."), 502)
            message = event.get("m")
            if message and message != "操作成功":
                raise UpstreamError(str(message), 502)
            continue

        if state["finished"]:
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
            state["finished"] = True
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

    yield make_chunk(chat_id, model, created, {}, "stop")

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
) -> Tuple[str, str, Optional[Dict[str, Any]]]:
    text_parts: List[str] = []
    reasoning_parts: List[str] = []
    usage: Optional[Dict[str, Any]] = None

    async for chunk in iter_openai_chunks(events, model, chat_id, created, True):
        choices = chunk.get("choices")
        if isinstance(choices, list) and choices:
            delta = choices[0].get("delta") if isinstance(choices[0], dict) else None
            if isinstance(delta, dict):
                content = delta.get("content")
                if isinstance(content, str) and content:
                    text_parts.append(content)
                reasoning = delta.get("reasoning_content")
                if isinstance(reasoning, str) and reasoning:
                    reasoning_parts.append(reasoning)
        if isinstance(chunk.get("usage"), dict):
            usage = chunk["usage"]

    return "".join(text_parts), "".join(reasoning_parts), usage


def build_chat_response(
    chat_id: str,
    model: str,
    created: int,
    text: str,
    reasoning: str,
    usage: Optional[Dict[str, Any]],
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
                "finish_reason": "stop",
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
    if UPSTREAM_COOKIE:
        headers["Cookie"] = UPSTREAM_COOKIE
    return headers


def clean_app8_text(text: str) -> str:
    original = text
    cleaned = text.strip().lstrip("。，、,. \n\t")
    for prefix in ("一句。", "一句，", "简洁。", "简洁，", "好的。", "好的，"):
        if cleaned.startswith(prefix):
            cleaned = cleaned[len(prefix):]
            cleaned = cleaned.lstrip("。，、,. \n\t")
            if cleaned.startswith("的"):
                cleaned = cleaned[1:]
            break
    cleaned = cleaned.lstrip("。，、,. \n\t")
    return cleaned or original


def build_form_fields(payload: Dict[str, Any]) -> Dict[str, str]:
    fields: Dict[str, str] = {}
    for key in (
        "content",
        "auth_tag",
        "model_name",
        "thinking_budget",
        "internet_search",
        "deep_search",
        "session_id",
        "chat_only_id",
    ):
        value = payload.get(key)
        if value is None or value == "":
            continue
        fields[key] = str(value)
    fields["compose_id"] = str(payload.get("compose_id") or APP8_SPEC["compose_id"])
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
                LOG.info("guest id acquired: %s...", value[:16])
        except Exception as exc:  # noqa: BLE001
            LOG.warning("guest id fetch failed, continuing without youke_sign: %s", exc)
    return rt.youke


async def ensure_session(rt: "Runtime", compose_id: int, youke: str) -> str:
    params: Dict[str, Any] = {"compose_id": compose_id}
    if youke:
        params["youke_sign"] = youke
    try:
        resp = await rt.client.get(SESSION_URL, params=params, headers=upstream_headers(compose_id), timeout=15.0)
        obj = resp.json()
    except Exception as exc:  # noqa: BLE001
        raise UpstreamError(f"Session creation failed: {exc}", 502, "session_error") from None
    if not isinstance(obj, dict) or str(obj.get("e")) != "0" or not isinstance(obj.get("d"), str):
        message = obj.get("m") if isinstance(obj, dict) else "Session creation failed"
        raise UpstreamError(str(message or "Session creation failed"), 502, "session_error")
    return obj["d"]


async def delete_session(rt: "Runtime", compose_id: int, session_id: str) -> None:
    try:
        headers = upstream_headers(compose_id)
        headers.pop("Content-Type", None)
        await rt.client.post(
            SESSION_UPDATE_URL,
            files={
                "session_id": (None, session_id),
                "is_delete": (None, "1"),
                "last_content": (None, ""),
            },
            headers=headers,
            timeout=10.0,
        )
    except Exception as exc:  # noqa: BLE001
        LOG.debug("session delete failed: %s", exc)
        try:
            headers = upstream_headers(compose_id)
            headers.pop("Content-Type", None)
            await rt.client.post(
                SESSION_DELETE_URL,
                files={"session_id": (None, session_id)},
                headers=headers,
                timeout=10.0,
            )
        except Exception as fallback_exc:  # noqa: BLE001
            LOG.debug("session delete fallback failed: %s", fallback_exc)


async def open_upstream(rt: "Runtime", payload: Dict[str, Any], spec: Optional[Dict[str, Any]] = None) -> Tuple[Any, str]:
    await rt.sem.acquire()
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
        rt.sem.release()
        raise UpstreamError("Upstream request timed out.", 504, "upstream_timeout") from None
    except httpx.HTTPError as exc:
        rt.sem.release()
        raise UpstreamError(f"Upstream connection failed: {exc}", 502) from None

    if resp.status_code != 200:
        raw = await resp.aread()
        await resp.aclose()
        rt.sem.release()
        snippet = raw[:200].decode("utf-8", "replace")
        raise UpstreamError(f"Upstream HTTP {resp.status_code}: {snippet}", 502)

    content_type = (resp.headers.get("content-type") or "").lower()
    if "text/event-stream" in content_type:
        return SSEHandle(resp, rt.sem), "sse"

    raw = await resp.aread()
    await resp.aclose()
    rt.sem.release()
    try:
        obj = json.loads(raw)
    except Exception:  # noqa: BLE001
        raise UpstreamError("Upstream returned invalid JSON.", 502) from None
    return obj, "json"


# ---------------------------------------------------------------------------
# Chat 核心
# ---------------------------------------------------------------------------

def prepare_request(body: Any) -> Tuple[str, Dict[str, Any], Dict[str, Any], bool, bool]:
    if not isinstance(body, dict):
        raise ClientError("The request body must be a JSON object.")

    model = body.get("model") or DEFAULT_MODEL
    if not isinstance(model, str) or not model.strip():
        raise ClientError("model must be a non-empty string.", param="model")
    model = model.strip()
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

    if "n" in body and body["n"] not in (None, 1):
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
    if max_tokens is None:
        max_tokens = body.get("max_completion_tokens")
    if max_tokens is not None:
        if isinstance(max_tokens, bool) or not isinstance(max_tokens, int) or max_tokens < 1:
            raise ClientError("max_tokens must be a positive integer.", param="max_tokens")
        payload["max_tokens"] = max_tokens

    include_usage = False
    stream_options = body.get("stream_options")
    if isinstance(stream_options, dict):
        include_usage = bool(stream_options.get("include_usage"))

    return model, spec, payload, stream, include_usage


async def with_session_cleanup(
    chunks: AsyncIterator[Dict[str, Any]],
    rt: "Runtime",
    compose_id: int,
    session_id: str,
) -> AsyncIterator[Dict[str, Any]]:
    try:
        async for chunk in chunks:
            yield chunk
    finally:
        await delete_session(rt, compose_id, session_id)


async def chat_core(rt: "Runtime", body: Any):
    model, spec, payload, stream, include_usage = prepare_request(body)
    compose_id = int(payload.get("compose_id") or DEFAULT_COMPOSE_ID)

    youke = await ensure_youke(rt)
    if youke:
        payload["youke_sign"] = youke

    session_id: Optional[str] = None
    if spec.get("session") or compose_id == 8:
        try:
            session_id = await ensure_session(rt, compose_id, youke)
        except UpstreamError as exc:
            return JSONResponse(exc.body(), status_code=exc.status_code)
        payload["session_id"] = session_id

    chat_id = "chatcmpl-" + secrets.token_hex(12)
    created = int(time.time())

    try:
        upstream, kind = await open_upstream(rt, payload, spec)
    except UpstreamError as exc:
        if session_id:
            await delete_session(rt, compose_id, session_id)
        return JSONResponse(exc.body(), status_code=exc.status_code)

    if kind == "json":
        try:
            answer, usage = extract_json_answer(upstream)
        except UpstreamError as exc:
            if session_id:
                await delete_session(rt, compose_id, session_id)
            return JSONResponse(exc.body(), status_code=exc.status_code)

        events = single_event(answer, usage)
        if not stream:
            text, reasoning, collected_usage = await collect_chat(events, model, chat_id, created)
            if spec.get("form"):
                text = clean_app8_text(text)
            if session_id:
                await delete_session(rt, compose_id, session_id)
            return JSONResponse(
                build_chat_response(chat_id, model, created, text, reasoning, collected_usage)
            )

        chunks = iter_openai_chunks(events, model, chat_id, created, include_usage)
        if session_id:
            chunks = with_session_cleanup(chunks, rt, compose_id, session_id)
        return StreamingResponse(
            sse_wrap(chunks),
            media_type="text/event-stream",
            headers=SSE_HEADERS,
        )

    handle: SSEHandle = upstream
    events = iter_sse(handle.resp)

    if stream:
        chunks = iter_openai_chunks(events, model, chat_id, created, include_usage)
        if session_id:
            chunks = with_session_cleanup(chunks, rt, compose_id, session_id)
        return StreamingResponse(
            sse_wrap(chunks, handle),
            media_type="text/event-stream",
            headers=SSE_HEADERS,
        )

    try:
        try:
            text, reasoning, usage = await collect_chat(events, model, chat_id, created)
            if spec.get("form"):
                text = clean_app8_text(text)
        except UpstreamError as exc:
            return JSONResponse(exc.body(), status_code=exc.status_code)
        except Exception as exc:  # noqa: BLE001
            LOG.exception("Unhandled upstream error")
            err = UpstreamError(f"Upstream processing failed: {exc}", 502)
            return JSONResponse(err.body(), status_code=err.status_code)
    finally:
        await handle.aclose()
        if session_id:
            await delete_session(rt, compose_id, session_id)

    return JSONResponse(build_chat_response(chat_id, model, created, text, reasoning, usage))


SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    "X-Accel-Buffering": "no",
}


async def sse_wrap(
    chunks: AsyncIterator[Dict[str, Any]],
    handle: Optional[SSEHandle] = None,
) -> AsyncIterator[str]:
    try:
        async for chunk in chunks:
            yield "data: " + json.dumps(chunk, ensure_ascii=False, separators=(",", ":")) + "\n\n"
    except UpstreamError as exc:
        yield "data: " + json.dumps(exc.body(), ensure_ascii=False, separators=(",", ":")) + "\n\n"
    except Exception as exc:  # noqa: BLE001
        LOG.exception("Streaming failed")
        err = UpstreamError(f"Proxy streaming failed: {exc}", 502)
        yield "data: " + json.dumps(err.body(), ensure_ascii=False, separators=(",", ":")) + "\n\n"
    finally:
        if handle is not None:
            try:
                await handle.aclose()
            except Exception:  # noqa: BLE001
                LOG.exception("Failed to close upstream stream")
    yield "data: [DONE]\n\n"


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


@asynccontextmanager
async def lifespan(app: FastAPI):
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
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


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
        LOG.exception("Unhandled error in /v1/chat/completions")
        err = UpstreamError(f"Internal proxy error: {exc}", 500, "server_error")
        return JSONResponse(err.body(), status_code=500)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host=os.getenv("HOST", "127.0.0.1"),
        port=int(os.getenv("PORT", "8787")),
        log_level=os.getenv("LOG_LEVEL", "info").lower(),
    )
