"""Error envelopes shared by the HTTP layer and upstream adapters."""
from __future__ import annotations

from contextvars import ContextVar
from typing import Any, Dict, Optional

REQUEST_ID: ContextVar[str] = ContextVar("sxw2api_request_id", default="")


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



def _upstream_code_error(code: Any, message: Any = None) -> UpstreamError:
    text = str(message or "")
    login_markers = ("暂无权限", "请重新登录", "请重新登陆", "登录失效", "登陆失效")
    if str(code) == "10042" or any(marker in text for marker in login_markers):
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


