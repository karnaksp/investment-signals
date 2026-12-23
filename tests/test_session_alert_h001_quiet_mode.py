"""Unit and integration tests for H-001 configurable session alert quiet/filter modes."""

from __future__ import annotations

import json
import logging
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from tinvest_signal_engine.adapters.delivery_senders import ConfiguredDeliverySender
from tinvest_signal_engine.adapters.postgres_reliability import signal_record_to_dict
from tinvest_signal_engine.adapters.session_calendar import ExchangeSessionCalendar
from tinvest_signal_engine.adapters.session_open_publisher import (
    PostgresSessionBoundaryPublisher,
)
from tinvest_signal_engine.application.session_open import AnnounceSessionBoundaries
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.domain.reliable_processing import (
    DeliveryTarget,
    DeliveryTask,
)
from tinvest_signal_engine.domain.session_open import (
    DEFAULT_KEY_SESSION_IDS,
    SessionBoundary,
    filter_session_boundaries_for_mode,
    is_key_session_event,
    normalize_session_alert_mode,
    parse_key_session_ids,
    should_silence_session_payload,
)
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.sinks import TelegramAlertSink

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def _stub_redis_and_topic_tracker(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.redis_audience_analytics.track_published_topic_post",
        lambda *_args, **_kwargs: None,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        lambda: None,
    )


def _boundary(
    session_id: str,
    event_kind: str = "open",
    at: str = "2026-12-21T06:00:00+00:00",
) -> SessionBoundary:
    return SessionBoundary(
        session_id=session_id,
        title=f"Title {session_id}",
        instruments=f"Inst {session_id}",
        event_at=datetime.fromisoformat(at),
        timezone_name="UTC",
        source_url="https://example.com/session",
        kind="exchange",
        event_kind=event_kind,
    )


def _routed_settings(monkeypatch: pytest.MonkeyPatch, **overrides: Any) -> RuntimeSettings:
    for prefix in ("", "SESSION_ALERT_"):
        for suffix in ("BOT_TOKEN", "CHAT_ID", "MESSAGE_THREAD_ID"):
            name = f"{prefix}TELEGRAM_{suffix}"
            monkeypatch.delenv(name, raising=False)
            monkeypatch.delenv(f"{name}_FILE", raising=False)
    monkeypatch.delenv("SESSION_ALERT_MODE", raising=False)
    monkeypatch.delenv("SESSION_ALERT_KEY_SESSIONS", raising=False)
    base = replace(
        RuntimeSettings.from_env(service_name="delivery_worker"),
        telegram_bot_token="signals-token",
        telegram_chat_id="-100100",
        telegram_message_thread_id=3476,
        session_alert_telegram_enabled=True,
        session_alert_telegram_bot_token="macro-token",
        session_alert_telegram_chat_id="-100200",
        session_alert_telegram_message_thread_id=3477,
    )
    return replace(base, **overrides)


def _published_alert(
    events: tuple[SessionBoundary, ...],
    *,
    disable_notification: bool = False,
) -> dict[str, Any]:
    saved: list[Any] = []
    store = SimpleNamespace(
        persist_session_notification_once=lambda _event, alert: (
            saved.append(alert) or SimpleNamespace(replayed=False)
        )
    )
    publisher = PostgresSessionBoundaryPublisher(
        store=store,
        target=DeliveryTarget("telegram", "-100200:3477"),
        display_timezone="Europe/Moscow",
    )
    assert publisher.publish(
        events,
        generated_at=events[0].event_at,
        disable_notification=disable_notification,
    )
    return signal_record_to_dict(saved[0].signal)


def test_normalize_mode_and_parse_key_sessions() -> None:
    assert normalize_session_alert_mode(None) == "all"
    assert normalize_session_alert_mode("") == "all"
    assert normalize_session_alert_mode("  SILENT_SECONDARY ") == "silent_secondary"
    assert normalize_session_alert_mode("key_only") == "key_only"
    assert normalize_session_alert_mode("unknown_typo") == "all"

    assert parse_key_session_ids(None) == DEFAULT_KEY_SESSION_IDS
    assert parse_key_session_ids(" , , ") == DEFAULT_KEY_SESSION_IDS
    assert parse_key_session_ids(" MOEX , us_stocks, ICE_BRENT ") == frozenset(
        {"moex", "us_stocks", "ice_brent"}
    )


def test_is_key_session_event_protects_only_main_open_and_close() -> None:
    for sid in ("moex", "moex_futures", "us_stocks"):
        assert is_key_session_event(session_id=sid, event_kind="open") is True
        assert is_key_session_event(session_id=sid, event_kind="close") is True
        assert is_key_session_event(session_id=sid, event_kind="break_start") is False
        assert is_key_session_event(session_id=sid, event_kind="break_end") is False

    for sid in ("frankfurt", "london", "tokyo", "moex_morning", "moex_evening", "dubai"):
        assert is_key_session_event(session_id=sid, event_kind="open") is False
        assert is_key_session_event(session_id=sid, event_kind="close") is False


def test_filter_session_boundaries_for_mode_all_silent_and_key_only() -> None:
    assert filter_session_boundaries_for_mode((), mode="key_only") == ((), False)

    mixed = (_boundary("abu_dhabi"), _boundary("moex"), _boundary("moex_futures"))
    secondary = (_boundary("frankfurt"), _boundary("london"))
    brk = (_boundary("moex", event_kind="break_start"),)

    assert filter_session_boundaries_for_mode(mixed, mode="all") == (mixed, False)
    assert filter_session_boundaries_for_mode(secondary, mode="all") == (secondary, False)

    assert filter_session_boundaries_for_mode(mixed, mode="silent_secondary") == (mixed, False)
    assert filter_session_boundaries_for_mode(secondary, mode="silent_secondary") == (
        secondary,
        True,
    )
    assert filter_session_boundaries_for_mode(brk, mode="silent_secondary") == (brk, True)

    selected_mixed, silent_mixed = filter_session_boundaries_for_mode(mixed, mode="key_only")
    assert tuple(e.session_id for e in selected_mixed) == ("moex", "moex_futures")
    assert silent_mixed is False
    assert filter_session_boundaries_for_mode(secondary, mode="key_only") == ((), False)
    assert filter_session_boundaries_for_mode(brk, mode="key_only") == ((), False)


def test_should_silence_session_payload_edge_cases() -> None:
    assert (
        should_silence_session_payload(
            "price_jump",
            {"disable_notification": True},
            mode="silent_secondary",
        )
        is False
    )
    assert (
        should_silence_session_payload(
            "market_session_open",
            {"events": [{"session_id": "tokyo"}], "disable_notification": True},
            mode="all",
        )
        is True
    )
    assert (
        should_silence_session_payload(
            "market_session_open",
            {"events": [{"session_id": "moex"}], "disable_notification": "false"},
            mode="silent_secondary",
        )
        is False
    )
    assert (
        should_silence_session_payload(
            "market_session_open",
            {"events": [{"session_id": "moex"}, {"session_id": "dubai"}]},
            mode="silent_secondary",
        )
        is False
    )
    assert (
        should_silence_session_payload(
            "market_session_close",
            {"events": [{"session_id": "frankfurt"}, "bad-row"]},
            mode="silent_secondary",
        )
        is True
    )
    assert (
        should_silence_session_payload(
            "market_session_open",
            {"events": []},
            mode="silent_secondary",
        )
        is True
    )
    assert (
        should_silence_session_payload(
            "market_session_open",
            {"session_id": "us_stocks"},
            mode="silent_secondary",
        )
        is False
    )
    assert (
        should_silence_session_payload(
            "market_session_open",
            {"session_id": "china_stocks"},
            mode="key_only",
        )
        is True
    )
    assert (
        should_silence_session_payload(
            "market_session_break_start",
            {"session_id": "moex"},
            mode="silent_secondary",
        )
        is True
    )


def test_full_weekday_key_only_reduces_volume_over_60_pct_and_keeps_moex_us() -> None:
    calendar = ExchangeSessionCalendar(json.loads((ROOT / "conf/market-sessions.json").read_text()))
    start = datetime(2026, 12, 21, 0, 0, tzinfo=UTC)
    moments = sorted(
        {
            e.event_at
            for day in (start, start + timedelta(days=1))
            for e in calendar.boundaries(now=day)
            if start <= e.event_at < start + timedelta(days=1)
        }
    )

    def collect(mode: str) -> list[tuple[tuple[SessionBoundary, ...], bool]]:
        out: list[tuple[tuple[SessionBoundary, ...], bool]] = []
        publisher = SimpleNamespace(
            publish=lambda events, *, disable_notification=False, **_kwargs: (
                out.append((events, disable_notification)) or True
            )
        )
        use_case = AnnounceSessionBoundaries(
            calendar=calendar,
            publisher=publisher,
            alert_mode=mode,
        )
        for ts in moments:
            use_case.execute(now=ts)
        return out

    baseline = collect("all")
    silent_mode = collect("silent_secondary")
    key_only = collect("key_only")

    assert len(baseline) >= 50
    assert len(silent_mode) == len(baseline)
    assert sum(1 for _, is_silent in silent_mode if not is_silent) == 4
    assert sum(1 for _, is_silent in silent_mode if is_silent) == len(baseline) - 4

    assert len(key_only) == 4
    reduction = 1.0 - (len(key_only) / len(baseline))
    assert reduction >= 0.60
    summary = [
        (events[0].event_kind, tuple(e.session_id for e in events), is_silent)
        for events, is_silent in key_only
    ]
    assert summary == [
        ("open", ("moex", "moex_futures"), False),
        ("open", ("us_stocks",), False),
        ("close", ("moex", "moex_futures"), False),
        ("close", ("us_stocks",), False),
    ]


def test_runtime_settings_parses_session_alert_mode_and_warns_on_invalid(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setenv("SESSION_ALERT_MODE", "key_only")
    monkeypatch.setenv("SESSION_ALERT_KEY_SESSIONS", "moex,us_stocks")
    parsed = RuntimeSettings.from_env(service_name="session_open_worker")
    assert parsed.session_alert_mode == "key_only"
    assert parsed.session_alert_key_sessions == frozenset({"moex", "us_stocks"})

    monkeypatch.setenv("SESSION_ALERT_MODE", "bogus_value")
    with caplog.at_level(logging.WARNING):
        fallback = RuntimeSettings.from_env(service_name="delivery_worker")
    assert fallback.session_alert_mode == "all"
    assert "Unknown SESSION_ALERT_MODE" in caplog.text


def test_publisher_sets_disable_notification_only_when_requested() -> None:
    loud = _published_alert((_boundary("moex"),), disable_notification=False)
    silent = _published_alert((_boundary("tokyo"),), disable_notification=True)
    assert "disable_notification" not in loud["payload"]
    assert silent["payload"]["disable_notification"] is True


@pytest.mark.parametrize(
    ("mode", "events", "event_kind", "expect_silent"),
    [
        ("all", (_boundary("tokyo"),), "open", False),
        ("silent_secondary", (_boundary("moex"), _boundary("dubai")), "open", False),
        ("silent_secondary", (_boundary("us_stocks"),), "close", False),
        ("silent_secondary", (_boundary("frankfurt"), _boundary("london")), "open", True),
        ("silent_secondary", (_boundary("tokyo", event_kind="break_start"),), "break_start", True),
        ("key_only", (_boundary("tokyo"),), "open", True),
        ("key_only", (_boundary("us_stocks"),), "open", False),
    ],
)
def test_delivery_sender_forwards_disable_notification_to_telegram_api(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    events: tuple[SessionBoundary, ...],
    event_kind: str,
    *,
    expect_silent: bool,
) -> None:
    bodies: list[dict[str, Any]] = []

    def respond(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 99}})

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        lambda: httpx.Client(transport=httpx.MockTransport(respond)),
    )
    adjusted = tuple(replace(ev, event_kind=event_kind) for ev in events)
    payload = _published_alert(adjusted, disable_notification=False)
    settings = _routed_settings(monkeypatch, session_alert_mode=mode)
    sender = ConfiguredDeliverySender(settings)
    try:
        sender.send(DeliveryTask("outbox-1", payload["signal_id"], "telegram", payload, 1))
    finally:
        sender.close()

    assert len(bodies) == 1
    assert bodies[0]["chat_id"] == "-100200"
    assert bodies[0]["message_thread_id"] == 3477
    assert "reply_markup" not in bodies[0]
    if expect_silent:
        assert bodies[0].get("disable_notification") is True
    else:
        assert "disable_notification" not in bodies[0]


def test_telegram_sink_preserves_disable_notification_on_plain_fallback() -> None:
    bodies: list[dict[str, Any]] = []

    def respond(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content))
        if len(bodies) == 1:
            return httpx.Response(400, json={"ok": False, "description": "bad html"})
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 7}})

    signal = TriggerSignal(
        signal_id="sig-fallback",
        detected_at=datetime(2026, 12, 21, 7, 0, tzinfo=UTC),
        instrument_id="SESSION_OPEN",
        ticker="SESSIONS",
        class_code="SESSION",
        alias="global_sessions",
        source_event_type="market_session_open",
        signal_type="market_session_open",
        severity=1,
        metric_value=0.0,
        baseline_value=0.0,
        z_score=0.0,
        window_seconds=60,
        summary="Opening",
        payload={
            "events": [{"session_id": "tokyo", "title": "Tokyo", "instruments": "Equities"}],
            "event_kind": "open",
            "disable_notification": True,
        },
    )
    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        sink = TelegramAlertSink(bot_token="tok", chat_id="-100200", client=client)
        sink.send(signal)

    assert len(bodies) == 2
    assert bodies[0].get("disable_notification") is True
    assert bodies[1].get("disable_notification") is True


def test_telegram_sink_ignores_non_bool_disable_notification() -> None:
    bodies: list[dict[str, Any]] = []

    def respond(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 8}})

    signal = TriggerSignal(
        signal_id="sig-nonbool",
        detected_at=datetime(2026, 12, 21, 6, 0, tzinfo=UTC),
        instrument_id="SESSION_OPEN",
        ticker="SESSIONS",
        class_code="SESSION",
        alias="global_sessions",
        source_event_type="market_session_open",
        signal_type="market_session_open",
        severity=1,
        metric_value=0.0,
        baseline_value=0.0,
        z_score=0.0,
        window_seconds=60,
        summary="Opening",
        payload={
            "events": [{"session_id": "moex", "title": "MOEX", "instruments": "Equities"}],
            "event_kind": "open",
            "disable_notification": "true",
        },
    )
    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        sink = TelegramAlertSink(bot_token="tok", chat_id="-100200", client=client)
        sink.send(signal)

    assert len(bodies) == 1
    assert "disable_notification" not in bodies[0]
