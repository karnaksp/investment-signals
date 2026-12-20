"""Prometheus metrics for the detector hot path (optional, port from env)."""

from __future__ import annotations

from dataclasses import dataclass
import logging
import threading
import time
from typing import Any

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class _MetricsState:
    started: bool = False
    messages_processed: Any = None
    signals_emitted: Any = None
    process_seconds: Any = None
    unary_cycles: Any = None
    unary_published: Any = None
    unary_errors: Any = None
    unary_cycle_seconds: Any = None


_lock = threading.Lock()
_STATE = _MetricsState()


def _ensure_metrics() -> None:
    if _STATE.messages_processed is not None:
        return
    try:
        from prometheus_client import Counter, Histogram
    except ImportError:
        return
    _STATE.messages_processed = Counter(
        "detector_messages_processed_total",
        "Raw Kafka messages processed by the detector",
        ["event_type", "outcome"],
    )
    _STATE.signals_emitted = Counter(
        "detector_signals_emitted_total",
        "Trigger signals emitted to sinks",
        ["signal_type"],
    )
    _STATE.process_seconds = Histogram(
        "detector_process_event_seconds",
        "Wall time to validate, detect, and sink one normalized event",
        buckets=(0.0005, 0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0),
    )


def start_metrics_server(port: int, *, addr: str = "0.0.0.0") -> None:
    """Idempotent: starts ``prometheus_client`` HTTP listener once."""
    if port <= 0:
        return
    _ensure_metrics()
    try:
        from prometheus_client import start_http_server
    except ImportError:
        logger.warning(
            "METRICS_LISTEN_PORT=%s but prometheus_client is not installed",
            port,
        )
        return
    with _lock:
        if _STATE.started:
            return
        start_http_server(port, addr=addr)
        _STATE.started = True
    logger.info("Prometheus metrics listening on %s:%s", addr, port)


def observe_message(*, event_type: str, outcome: str) -> None:
    _ensure_metrics()
    if _STATE.messages_processed is not None:
        _STATE.messages_processed.labels(event_type, outcome).inc()


def observe_signals(signal_types: list[str]) -> None:
    _ensure_metrics()
    if _STATE.signals_emitted is None:
        return
    for signal_type in signal_types:
        _STATE.signals_emitted.labels(signal_type).inc()


def timed_process_block() -> Any:
    """Context manager returning a timer that records ``detector_process_event_seconds``."""
    _ensure_metrics()
    if _STATE.process_seconds is None:
        return _NoopTimer()
    return _STATE.process_seconds.time()


class _NoopTimer:
    def __enter__(self) -> None:
        self._t0 = time.perf_counter()

    def __exit__(self, exc_type, exc, tb) -> None:
        del self._t0


def _ensure_unary_metrics() -> None:
    if _STATE.unary_cycles is not None:
        return
    try:
        from prometheus_client import Counter, Histogram
    except ImportError:
        return
    _STATE.unary_cycles = Counter(
        "market_unary_cycles_total",
        "Unary emitter completed poll cycles",
    )
    _STATE.unary_published = Counter(
        "market_unary_events_published_total",
        "Normalized events published by unary emitter",
        ["event_type"],
    )
    _STATE.unary_errors = Counter(
        "market_unary_errors_total",
        "Unary emitter failures",
        ["phase"],
    )
    _STATE.unary_cycle_seconds = Histogram(
        "market_unary_cycle_wall_seconds",
        "Wall time of one unary emitter poll cycle",
        buckets=(0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300),
    )


def observe_unary_cycle_completed() -> None:
    _ensure_unary_metrics()
    if _STATE.unary_cycles is not None:
        _STATE.unary_cycles.inc()


def observe_unary_publish(*, event_type: str, count: int = 1) -> None:
    _ensure_unary_metrics()
    if _STATE.unary_published is not None and count > 0:
        _STATE.unary_published.labels(event_type).inc(count)


def observe_unary_error(*, phase: str) -> None:
    _ensure_unary_metrics()
    if _STATE.unary_errors is not None:
        _STATE.unary_errors.labels(phase).inc()


def unary_cycle_timer() -> Any:
    _ensure_unary_metrics()
    if _STATE.unary_cycle_seconds is None:
        return _NoopTimer()
    return _STATE.unary_cycle_seconds.time()
