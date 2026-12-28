"""Regression tests for full-stack stability audit fixes."""

from __future__ import annotations

import json
import threading
import time
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from tinvest_signal_engine.adapters.channel_performance_card import (
    TelegramChannelPerformancePublisher,
    render_channel_performance_caption,
)
from tinvest_signal_engine.domain.channel_performance import (
    ChannelPerformanceReport,
    SignalOutcomeObservation,
)
from tinvest_signal_engine.services import ingestor, visual_card_service
from tinvest_signal_engine.sinks import TelegramAlertSink


def test_prewarm_channel_perf_caches_fetches_once_and_slices_windows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime.now(tz=UTC)
    obs_5d = SignalOutcomeObservation(
        signal_id="s-5d",
        ticker="SBER",
        instrument_id="SBER_TQBR",
        signal_type="price_jump",
        direction="long",
        detected_at=now - timedelta(days=5),
        entry_price=270.0,
        best_return_pct=1.0,
        best_horizon_seconds=300,
    )
    obs_10d = SignalOutcomeObservation(
        signal_id="s-10d",
        ticker="GAZP",
        instrument_id="GAZP_TQBR",
        signal_type="price_jump",
        direction="short",
        detected_at=now - timedelta(days=10),
        entry_price=120.0,
        best_return_pct=0.5,
        best_horizon_seconds=300,
    )
    obs_20d = SignalOutcomeObservation(
        signal_id="s-20d",
        ticker="LKOH",
        instrument_id="LKOH_TQBR",
        signal_type="price_jump",
        direction="long",
        detected_at=now - timedelta(days=20),
        entry_price=5100.0,
        best_return_pct=2.0,
        best_horizon_seconds=900,
    )

    class _FakeRedis:
        def __init__(self) -> None:
            self.data: dict[str, tuple[int, str]] = {}

        def setex(self, key: str, ttl: int, val: str) -> None:
            self.data[key] = (ttl, val)

    fake_rc = _FakeRedis()
    calls: list[int] = []

    def _fake_fetch(*, win_days: int, rc: Any = None) -> list[Any]:
        calls.append(win_days)
        return [obs_5d, obs_10d, obs_20d]

    monkeypatch.setattr(visual_card_service, "build_redis_client", lambda: fake_rc)
    monkeypatch.setattr(
        visual_card_service,
        "_fetch_and_cache_channel_perf_observations",
        _fake_fetch,
    )

    counts = visual_card_service.prewarm_channel_perf_caches(windows=(30, 14, 7))
    assert calls == [30]
    assert counts == {30: 3, 14: 2, 7: 1}
    assert set(fake_rc.data) == {"stats:channel_perf:obs:14d", "stats:channel_perf:obs:7d"}
    ttl14, raw14 = fake_rc.data["stats:channel_perf:obs:14d"]
    assert ttl14 == visual_card_service._OBS_REDIS_TTL_SECONDS
    assert [x["signal_id"] for x in json.loads(raw14)["obs"]] == ["s-5d", "s-10d"]
    ttl7, raw7 = fake_rc.data["stats:channel_perf:obs:7d"]
    assert ttl7 == visual_card_service._OBS_REDIS_TTL_SECONDS
    assert [x["signal_id"] for x in json.loads(raw7)["obs"]] == ["s-5d"]


def test_telegram_alert_sink_send_message_retries_plain_on_400_not_429() -> None:
    payloads: list[dict[str, Any]] = []
    responses = [
        httpx.Response(400, json={"ok": False, "description": "Bad Request: can't parse entities"}),
        httpx.Response(200, json={"ok": True, "result": {"message_id": 1}}),
    ]

    def _handler(request: httpx.Request) -> httpx.Response:
        payloads.append(json.loads(request.content.decode("utf-8")))
        return responses.pop(0)

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    sink = TelegramAlertSink(bot_token="123:tok", chat_id="-100", client=client)
    try:
        sink.send_message("<b>Привет</b> &amp; тест")
    finally:
        client.close()

    assert len(payloads) == 2
    assert payloads[0]["parse_mode"] == "HTML"
    assert "parse_mode" not in payloads[1]
    assert payloads[1]["text"] == "Привет & тест"

    # HTTP 429 must NOT retry plain text
    calls_429: list[int] = []

    def _handler_429(_request: httpx.Request) -> httpx.Response:
        calls_429.append(1)
        return httpx.Response(429, json={"ok": False, "description": "Too Many Requests"})

    client_429 = httpx.Client(transport=httpx.MockTransport(_handler_429))
    sink_429 = TelegramAlertSink(bot_token="123:tok", chat_id="-100", client=client_429)
    try:
        with pytest.raises(httpx.HTTPStatusError):
            sink_429.send_message("<b>Привет</b>")
    finally:
        client_429.close()
    assert len(calls_429) == 1


def test_channel_performance_publisher_retries_plain_caption_on_400(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    obs = SignalOutcomeObservation(
        signal_id="s1",
        ticker="SBER",
        instrument_id="SBER_TQBR",
        signal_type="price_jump",
        direction="long",
        detected_at=datetime(2026, 12, 28, 10, 0, tzinfo=UTC),
        entry_price=273.0,
        best_return_pct=1.2,
        best_horizon_seconds=300,
    )
    report = ChannelPerformanceReport(
        period_start=date(2026, 12, 28),
        period_end=date(2026, 12, 28),
        total_evaluated=1,
        positive_count=1,
        negative_count=0,
        total_return_pct=1.2,
        avg_positive_return_pct=1.2,
        avg_negative_return_pct=0.0,
        median_realization_minutes=5.0,
        equity_curve=(0.0, 1.2),
        by_horizon=(),
        best_signal=obs,
        top_signals=(obs,),
        by_type=(),
        observations=(obs,),
    )
    cap = render_channel_performance_caption(report)
    assert "<b>Статистика сигналов за день</b>" in cap

    seen_bodies: list[bytes] = []
    responses = [
        httpx.Response(400, json={"ok": False, "description": "Bad Request: can't parse entities"}),
        httpx.Response(200, json={"ok": True, "result": {"message_id": 42}}),
    ]

    def _handler(request: httpx.Request) -> httpx.Response:
        seen_bodies.append(request.content)
        return responses.pop(0)

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.channel_performance_card.render_channel_performance_png",
        lambda _r: b"\x89PNG\r\n\x1a\nfake",
    )
    client = httpx.Client(transport=httpx.MockTransport(_handler))
    pub = TelegramChannelPerformancePublisher(bot_token="123:tok", chat_id="-100", client=client)
    try:
        pub.publish(report)
    finally:
        client.close()

    assert len(seen_bodies) == 2
    assert b"parse_mode" in seen_bodies[0]
    assert b"parse_mode" not in seen_bodies[1]
    assert b"<b>" not in seen_bodies[1]


def test_ingestor_keepalive_options_and_single_flight_candle_recovery() -> None:
    opts = dict(ingestor._GRPC_KEEPALIVE_OPTIONS)
    assert opts["grpc.keepalive_time_ms"] >= 30_000
    assert opts["grpc.keepalive_timeout_ms"] >= 10_000
    assert opts["grpc.keepalive_permit_without_calls"] == 0

    started = threading.Event()
    release = threading.Event()
    calls: list[int] = []

    class _FakeClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            assert kwargs.get("options") == ingestor._GRPC_KEEPALIVE_OPTIONS

        def __enter__(self) -> _FakeClient:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

    def _slow_recover(**_kwargs: Any) -> int:
        calls.append(1)
        started.set()
        release.wait(timeout=3.0)
        return 0

    settings = SimpleNamespace(
        tinvest_token="tok",
        tinvest_app_name="app",
        ingestor_candle_recovery_overlap_minutes=15,
    )
    t1 = ingestor._spawn_background_candle_recovery(
        existing_thread=None,
        settings=settings,  # type: ignore[arg-type]
        target=None,
        producer=None,  # type: ignore[arg-type]
        schedule=None,  # type: ignore[arg-type]
        registry=(),
        instrument_configs=(),
        client_cls=_FakeClient,
        recover_fn=_slow_recover,
    )
    assert started.wait(timeout=2.0)
    # Second call while first is still running must return the SAME thread (single-flight).
    t2 = ingestor._spawn_background_candle_recovery(
        existing_thread=t1,
        settings=settings,  # type: ignore[arg-type]
        target=None,
        producer=None,  # type: ignore[arg-type]
        schedule=None,  # type: ignore[arg-type]
        registry=(),
        instrument_configs=(),
        client_cls=_FakeClient,
        recover_fn=_slow_recover,
    )
    assert t2 is t1
    release.set()
    t1.join(timeout=2.0)
    assert not t1.is_alive()
    assert calls == [1]
    assert time.monotonic() > 0
