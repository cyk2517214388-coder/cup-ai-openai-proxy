"""Configuration, model registry and startup validation for sxw2api."""
from __future__ import annotations

import json
import logging
import os
import re
from typing import Any, Dict, List, Optional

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

PORT = int(os.getenv("PORT", "8787"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "info").lower()


def validate_config() -> None:
    if (UPSTREAM_COOKIE or HOST not in LOOPBACK_HOSTS) and not PROXY_API_KEY:
        raise RuntimeError(
            "PROXY_API_KEY is required when SXW_COOKIE is set or HOST is non-loopback."
        )


