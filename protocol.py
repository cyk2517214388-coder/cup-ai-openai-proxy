"""Message conversion, think-tag filtering, SSE parsing and OpenAI chunks."""
from __future__ import annotations

import json
import re
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple

import httpx

import config
from errors import ClientError, UpstreamError, _upstream_code_error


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
    if config.HISTORY_LIMIT and len(history) > config.HISTORY_LIMIT:
        history = history[-config.HISTORY_LIMIT:]

    trailing = turns[last_user_index + 1:]
    trailing_tools = [
        turn for turn in trailing if turn.get("is_tool") or turn.get("is_tool_call")
    ]
    if trailing_tools and not config.IGNORE_TOOLS:
        offending = next(
            (turn for turn in trailing_tools if turn.get("is_tool")),
            trailing_tools[0],
        )
        raise ClientError(
            "Trailing tool calls/results are not supported by this upstream. "
            "Set config.IGNORE_TOOLS=true to send them as plain-text context.",
            param=f"messages[{offending.get('source_index', 0)}]",
            code="tools_not_supported",
        )
    if trailing_tools and config.IGNORE_TOOLS:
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
        if config.SYSTEM_MODE == "prepend":
            content = f"{system_text}\n\n{content}"
        elif config.SYSTEM_MODE == "history":
            history = [
                {"role": "user", "content": system_text},
                {"role": "assistant", "content": "收到。"},
            ] + history
        # config.SYSTEM_MODE == "drop"：忽略 system/developer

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
        raise _upstream_code_error(code, obj.get("m"))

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

    return config.UNANSWERABLE_MESSAGE, usage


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
            raise _upstream_code_error(code, event.get("m"))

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
