"""Small in-process metrics: per-model success, errors, queue and first-token latency."""
from __future__ import annotations

import threading
import time
from collections import Counter, deque
from dataclasses import dataclass, field
from statistics import median
from typing import Any, Deque, Dict, Optional

_WINDOW = 512


def _percentile(values, quantile: float) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * quantile
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    value = ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)
    return round(value, 4)


def _summary(values) -> Dict[str, Any]:
    if not values:
        return {"count": 0, "median": None, "p95": None}
    return {
        "count": len(values),
        "median": round(median(values), 4),
        "p95": _percentile(values, 0.95),
    }


@dataclass
class ModelStats:
    requests: int = 0
    successes: int = 0
    errors: int = 0
    error_types: Counter = field(default_factory=Counter)
    queue_seconds: Deque[float] = field(default_factory=lambda: deque(maxlen=_WINDOW))
    first_token_seconds: Deque[float] = field(default_factory=lambda: deque(maxlen=_WINDOW))
    total_seconds: Deque[float] = field(default_factory=lambda: deque(maxlen=_WINDOW))

    def snapshot(self) -> Dict[str, Any]:
        return {
            "requests": self.requests,
            "successes": self.successes,
            "errors": self.errors,
            "success_rate": round(self.successes / self.requests, 4) if self.requests else None,
            "error_types": dict(self.error_types),
            "queue_seconds": _summary(self.queue_seconds),
            "first_token_seconds": _summary(self.first_token_seconds),
            "total_seconds": _summary(self.total_seconds),
        }


class Metrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._models: Dict[str, ModelStats] = {}

    def record(
        self,
        model: str,
        success: bool,
        error_code: Optional[str] = None,
        queue_seconds: Optional[float] = None,
        first_token_seconds: Optional[float] = None,
        total_seconds: Optional[float] = None,
    ) -> None:
        with self._lock:
            stats = self._models.setdefault(model, ModelStats())
            stats.requests += 1
            if success:
                stats.successes += 1
            else:
                stats.errors += 1
                stats.error_types[error_code or "unknown"] += 1
            if queue_seconds is not None:
                stats.queue_seconds.append(queue_seconds)
            if first_token_seconds is not None:
                stats.first_token_seconds.append(first_token_seconds)
            if total_seconds is not None:
                stats.total_seconds.append(total_seconds)

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {"models": {name: stats.snapshot() for name, stats in self._models.items()}}

    def reset(self) -> None:
        with self._lock:
            self._models.clear()


METRICS = Metrics()


class RequestTrace:
    """One request's counters; finish exactly once."""

    def __init__(self, model: str, started: Optional[float] = None) -> None:
        self.model = model
        self.started = time.perf_counter() if started is None else started
        self.queue_seconds: Optional[float] = None
        self.first_token_seconds: Optional[float] = None
        self.finished = False

    def set_queue(self, seconds: float) -> None:
        self.queue_seconds = seconds

    def mark_first_token(self) -> None:
        if self.first_token_seconds is None:
            self.first_token_seconds = time.perf_counter() - self.started

    def observe_chunk(self, chunk: Dict[str, Any]) -> None:
        choices = chunk.get("choices")
        if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
            return
        delta = choices[0].get("delta")
        if not isinstance(delta, dict):
            return
        if delta.get("content") or delta.get("reasoning_content"):
            self.mark_first_token()

    def finish_success(self) -> None:
        if self.finished:
            return
        self.finished = True
        METRICS.record(
            self.model,
            True,
            queue_seconds=self.queue_seconds,
            first_token_seconds=self.first_token_seconds,
            total_seconds=time.perf_counter() - self.started,
        )

    def finish_error(self, code: Optional[str] = None) -> None:
        if self.finished:
            return
        self.finished = True
        METRICS.record(
            self.model,
            False,
            error_code=code or "unknown",
            queue_seconds=self.queue_seconds,
            first_token_seconds=self.first_token_seconds,
            total_seconds=time.perf_counter() - self.started,
        )
