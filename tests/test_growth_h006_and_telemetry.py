"""Unit tests for H-003 delivery guard, H-006 digest mode, and telemetry hygiene."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Self
from unittest.mock import MagicMock

import pytest
from test_commodity_positions import _comparison, _context

if TYPE_CHECKING:
    from pathlib import Path

from tinvest_signal_engine.adapters import delivery_senders as ds_module
from tinvest_signal_engine.adapters.asset_position_publisher import (
    PostgresAssetPositionPublisher,
)
from tinvest_signal_engine.adapters.daily_positions_report import (
    PostgresDailyPositionPublisher,
    comparison_payload,
)
from tinvest_signal_engine.adapters.delivery_senders import ConfiguredDeliverySender
from tinvest_signal_engine.adapters.postgres_reliability import (
    PostgresDeliveryQueue,
)
from tinvest_signal_engine.application.delivery import DeliveryFailure
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.domain.audience_analytics import (
    AudienceEvent,
    AudiencePresencePoint,
    aggregate_audience_dashboard,
)
from tinvest_signal_engine.domain.commodity_positions import DIGEST_VERSION
from tinvest_signal_engine.domain.daily_positions import (
    REPORT_SIGNAL_TYPE,
    normalize_daily_position_report_mode,
)
from tinvest_signal_engine.domain.reliable_processing import DeliveryTask
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.services import daily_positions as daily_positions_service
from tinvest_signal_engine.signal_enrichment import enrich_signal_for_delivery


class _FakeTelegramSink:
    def __init__(self, *, enabled: bool = True, chat_id: str = "-100123", thread_id: int | None = 3476) -> None:
        self.enabled = enabled
        self.chat_id = chat_id
        self.message_thread_id = thread_id
        self.bot_token = "redacted-test-token"
        self.client = MagicMock()
        self.sent: list[tuple[TriggerSignal, bool]] = []
        self.closed = False

    def send(self, signal: TriggerSignal, *, disable_notification: bool = False) -> None:
        self.sent.append((signal, disable_notification))

    def close(self) -> None:
        self.closed = True


def _make_settings(
    *,
    force_shadow_types: frozenset[str] = frozenset(),
    session_alert_mode: str = "all",
    quiet_hours_enabled: bool = False,
) -> RuntimeSettings:
    base = RuntimeSettings.from_env(service_name="delivery_worker")
    return replace(
        base,
        telegram_bot_token="redacted-test-token",
        telegram_chat_id="-100123",
        telegram_message_thread_id=3476,
        session_alert_telegram_enabled=False,
        session_alert_mode=session_alert_mode,
        session_alert_key_sessions=frozenset({"moex", "moex_futures", "us_stocks"}),
        signal_delivery_force_shadow_types=force_shadow_types,
        signal_delivery_default_min_notional_rub=0.0,
        quiet_hours_enabled=quiet_hours_enabled,
        quiet_hours_start_msk=0,
        quiet_hours_end_msk=8,
    )


def _make_task(
    *,
    signal_type: str,
    ticker: str = "ROSN",
    class_code: str = "TQBR",
    payload_extra: dict | None = None,
    detected_at: datetime | None = None,
) -> DeliveryTask:
    ts = detected_at or datetime(2026, 12, 24, 13, 14, tzinfo=UTC)
    payload = {
        "quality_score": 90,
        "window_notional": 250_000_000.0,
        "turnover_rub": 250_000_000.0,
        "notional_rub": 250_000_000.0,
        **(payload_extra or {}),
    }
    sig = TriggerSignal(
        signal_id=f"sig-{signal_type}",
        detected_at=ts,
        instrument_id=f"{ticker}_{class_code}",
        ticker=ticker,
        class_code=class_code,
        alias=ticker.lower(),
        source_event_type="trade",
        signal_type=signal_type,
        severity=2,
        metric_value=30.0,
        baseline_value=10.0,
        z_score=4.5,
        window_seconds=300,
        summary=f"{signal_type} test",
        payload=payload,
    )
    return DeliveryTask(
        outbox_id="out-1",
        signal_id=sig.signal_id,
        destination_type="telegram",
        payload=sig.to_dict(),
        attempt_count=1,
    )


def _wire_sender(
    monkeypatch: pytest.MonkeyPatch,
    sender: ConfiguredDeliverySender,
    *,
    sink: _FakeTelegramSink,
    override: str | None = None,
) -> None:
    monkeypatch.setattr(sender, "_current_telegram_sink", lambda **_kw: sink)
    monkeypatch.setattr(sender, "_resolve_cockpit_manual_override", lambda _st: override)
    monkeypatch.setattr(sender, "_check_pre_entry_alignment", lambda _sig: None)
    monkeypatch.setattr(sender, "_attach_trader_and_sizing_context", lambda _sig: None)
    monkeypatch.setattr(sender, "_try_consolidate_into_active_cluster", lambda _sig, _tg: False)
    monkeypatch.setattr(sender, "_register_cluster_leader", lambda _sig, _tg: None)
    monkeypatch.setattr(sender, "_register_signal_lifecycle", lambda _sig, _tg: None)
    monkeypatch.setattr(
        ds_module,
        "is_thin_session_blocked_signal",
        lambda _st, _dt: False,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        lambda: None,
    )


def test_delivery_sender_enforces_force_shadow_types(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _make_settings(force_shadow_types=frozenset({"confirmed_impulse_short"}))
    sender = ConfiguredDeliverySender(settings, clock=lambda: datetime(2026, 12, 24, 13, 14, tzinfo=UTC))
    sink = _FakeTelegramSink()
    _wire_sender(monkeypatch, sender, sink=sink, override=None)

    task = _make_task(signal_type="confirmed_impulse_short", ticker="ROSN")
    with pytest.raises(DeliveryFailure) as exc_info:
        sender.send(task)
    assert exc_info.value.reason_code == "config_shadow_override"
    assert sink.sent == []


def test_delivery_sender_allows_explicit_cockpit_live_override(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _make_settings(force_shadow_types=frozenset({"confirmed_impulse_short"}))
    sender = ConfiguredDeliverySender(settings, clock=lambda: datetime(2026, 12, 24, 13, 14, tzinfo=UTC))
    sink = _FakeTelegramSink()
    _wire_sender(monkeypatch, sender, sink=sink, override="LIVE")

    task = _make_task(signal_type="confirmed_impulse_short", ticker="ROSN")
    sender.send(task)
    assert len(sink.sent) == 1
    assert sink.sent[0][1] is False
    assert task.payload["disable_notification"] is False


def test_delivery_sender_does_not_block_session_or_report_types(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _make_settings(
        force_shadow_types=frozenset({"market_session_open", REPORT_SIGNAL_TYPE}),
        session_alert_mode="silent_secondary",
    )
    sender = ConfiguredDeliverySender(settings, clock=lambda: datetime(2026, 12, 24, 13, 0, tzinfo=UTC))
    sink = _FakeTelegramSink()
    _wire_sender(monkeypatch, sender, sink=sink, override=None)

    session_task = _make_task(
        signal_type="market_session_open",
        ticker="SESSIONS",
        class_code="CALENDAR",
        payload_extra={"events": [{"session_id": "shfe_night", "event_kind": "open"}]},
    )
    sender.send(session_task)
    assert len(sink.sent) == 1
    assert sink.sent[0][1] is True
    assert session_task.payload["disable_notification"] is True

    digest_task = _make_task(
        signal_type=REPORT_SIGNAL_TYPE,
        ticker="COMMODITIES",
        class_code="REPORT",
        payload_extra={"daily_report_version": DIGEST_VERSION, "telegram_html": "<b>Сырьё</b>"},
    )
    sender.send(digest_task)
    assert len(sink.sent) == 2
    assert sink.sent[1][1] is False
    assert digest_task.payload["disable_notification"] is False


def test_delivery_sender_marks_quiet_hours_disable_notification(monkeypatch: pytest.MonkeyPatch) -> None:
    # 01:30 UTC == 04:30 MSK (inside 00:00-08:00 MSK quiet hours)
    night_utc = datetime(2026, 12, 24, 1, 30, tzinfo=UTC)
    settings = _make_settings(quiet_hours_enabled=True)
    sender = ConfiguredDeliverySender(settings, clock=lambda: night_utc)
    sink = _FakeTelegramSink()
    _wire_sender(monkeypatch, sender, sink=sink, override=None)

    task = _make_task(signal_type="confirmed_impulse_long", ticker="SBER", detected_at=night_utc)
    sender.send(task)
    assert len(sink.sent) == 1
    assert sink.sent[0][1] is True
    assert task.payload["disable_notification"] is True


def test_delivery_sender_skips_trading_hooks_for_digest_report(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _make_settings()
    sender = ConfiguredDeliverySender(settings, clock=lambda: datetime(2026, 12, 24, 10, 0, tzinfo=UTC))
    sink = _FakeTelegramSink()
    hooks_called: list[str] = []

    monkeypatch.setattr(sender, "_current_telegram_sink", lambda **_kw: sink)
    monkeypatch.setattr(sender, "_resolve_cockpit_manual_override", lambda _st: None)
    monkeypatch.setattr(sender, "_check_pre_entry_alignment", lambda _sig: None)
    monkeypatch.setattr(sender, "_attach_trader_and_sizing_context", lambda _sig: hooks_called.append("sizing"))
    monkeypatch.setattr(
        sender,
        "_try_consolidate_into_active_cluster",
        lambda _sig, _tg: hooks_called.append("cluster_try") or False,
    )
    monkeypatch.setattr(sender, "_register_cluster_leader", lambda _sig, _tg: hooks_called.append("cluster_reg"))
    monkeypatch.setattr(sender, "_register_signal_lifecycle", lambda _sig, _tg: hooks_called.append("lifecycle"))
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.telegram_position_cards.send_position_card",
        lambda **_kw: hooks_called.append("send_card"),
    )

    digest_task = _make_task(
        signal_type=REPORT_SIGNAL_TYPE,
        ticker="COMMODITIES",
        class_code="REPORT",
        payload_extra={"daily_report_version": DIGEST_VERSION, "telegram_html": "<b>Сырьё</b>"},
    )
    sender.send(digest_task)
    assert hooks_called == []
    assert len(sink.sent) == 1


class _FakeCursor:
    def __init__(self) -> None:
        self.executed: list[tuple[str, tuple]] = []
        self.rowcount = 1

    def execute(self, sql: str, params: tuple = ()) -> None:
        self.executed.append((sql, params))

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_args) -> None:
        return None


class _FakeConnection:
    def __init__(self) -> None:
        self.cur = _FakeCursor()

    def cursor(self) -> _FakeCursor:
        return self.cur


def test_mark_delivered_persists_disable_notification_when_bool() -> None:
    conn = _FakeConnection()
    store = PostgresDeliveryQueue(conn)  # type: ignore[arg-type]
    delivered_at = datetime(2026, 12, 24, 13, 0, tzinfo=UTC)

    silent_task = DeliveryTask(
        outbox_id="out-silent",
        signal_id="sig-1",
        destination_type="telegram",
        payload={"disable_notification": True},
        attempt_count=1,
    )
    store.mark_delivered(silent_task, delivered_at=delivered_at)
    sql_silent, params_silent = conn.cur.executed[-1]
    assert "jsonb_set" in sql_silent
    assert "disable_notification" in sql_silent
    assert params_silent == (delivered_at, True, "out-silent", 1)

    plain_task = DeliveryTask(
        outbox_id="out-plain",
        signal_id="sig-2",
        destination_type="telegram",
        payload={},
        attempt_count=2,
    )
    store.mark_delivered(plain_task, delivered_at=delivered_at)
    sql_plain, params_plain = conn.cur.executed[-1]
    assert "jsonb_set" not in sql_plain
    assert params_plain == (delivered_at, "out-plain", 2)


def test_normalize_daily_position_report_mode() -> None:
    assert normalize_daily_position_report_mode(None) == "cards"
    assert normalize_daily_position_report_mode("") == "cards"
    assert normalize_daily_position_report_mode("cards") == "cards"
    assert normalize_daily_position_report_mode("digest") == "digest"
    assert normalize_daily_position_report_mode("  DIGEST ") == "digest"
    assert normalize_daily_position_report_mode("unknown") == "cards"


def test_daily_positions_run_once_selects_publisher_by_mode(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    policy = tmp_path / "policy.json"
    policy.write_text(json.dumps({"version": 1, "enabled": True}), encoding="utf-8")
    monkeypatch.setenv("SHFE_DAILY_POSITION_POLICY_FILE", str(policy))
    monkeypatch.setenv("SHFE_DAILY_POSITION_CACHE_DIR", str(tmp_path / "shfe"))
    monkeypatch.setenv("COMMODITY_POSITION_CONTEXT_CACHE_DIR", str(tmp_path / "ctx"))

    fake_store = MagicMock()
    monkeypatch.setattr(daily_positions_service, "connect_reliable_processing_store", lambda _s: fake_store)

    class _DummySource:
        def __init__(self, **_kw) -> None:
            pass

        def close(self) -> None:
            pass

    monkeypatch.setattr(daily_positions_service, "ShfePositionSource", _DummySource)
    monkeypatch.setattr(daily_positions_service, "WeeklyPositionSource", lambda *_a, **_kw: _DummySource())

    chosen_publishers: list[object] = []

    class _FakeCollector:
        def __init__(self, *, source, publisher, context_sources) -> None:
            del source, context_sources
            chosen_publishers.append(publisher)

        def execute(self, *, as_of):
            del as_of
            return daily_positions_service.DailyPositionReceipt("queued")

    monkeypatch.setattr(daily_positions_service, "CollectDailyPositions", _FakeCollector)
    settings = _make_settings()

    monkeypatch.setenv("DAILY_POSITIONS_REPORT_MODE", "digest")
    daily_positions_service.run_once(settings=settings, as_of=datetime(2026, 12, 24, 10, 0, tzinfo=UTC))
    assert isinstance(chosen_publishers[-1], PostgresDailyPositionPublisher)

    monkeypatch.setenv("DAILY_POSITIONS_REPORT_MODE", "cards")
    daily_positions_service.run_once(settings=settings, as_of=datetime(2026, 12, 24, 10, 0, tzinfo=UTC))
    assert isinstance(chosen_publishers[-1], PostgresAssetPositionPublisher)

    monkeypatch.delenv("DAILY_POSITIONS_REPORT_MODE", raising=False)
    daily_positions_service.run_once(settings=settings, as_of=datetime(2026, 12, 24, 10, 0, tzinfo=UTC))
    assert isinstance(chosen_publishers[-1], PostgresAssetPositionPublisher)


def test_signal_enrichment_skips_llm_for_digest_report() -> None:
    payload = comparison_payload(_comparison(), _context())
    assert payload["daily_report_version"] == DIGEST_VERSION
    sig = TriggerSignal(
        signal_id="pos-digest-1",
        detected_at=datetime(2026, 12, 24, 10, 0, tzinfo=UTC),
        instrument_id="COMMODITY_POSITIONS",
        ticker="COMMODITIES",
        class_code="REPORT",
        alias="commodity_positions",
        source_event_type="daily_position_report",
        signal_type=REPORT_SIGNAL_TYPE,
        severity=1,
        metric_value=0.0,
        baseline_value=0.0,
        z_score=0.0,
        window_seconds=86400,
        summary="Сырьё: позиции игроков",
        payload=payload,
    )
    llm_stub = MagicMock()
    enriched = enrich_signal_for_delivery(sig, llm_service=llm_stub)
    llm_stub.analyze_asset_positions.assert_not_called()
    assert "position_analysis" not in enriched.payload
    assert "Сырьё · позиции игроков" in enriched.payload["telegram_html"]


def test_audience_dashboard_exposes_feedback_buttons_outside_top_10() -> None:
    now = 1_798_131_600.0
    points = [AudiencePresencePoint(ts=now - 60, members=94, online=31)]
    # Push 11 different buttons with high counts so sig:fb:take/noise fall outside top 10.
    events: list[AudienceEvent] = [
        AudienceEvent(
            ts=now - 120,
            event_type="button",
            user_hash=f"u{idx}",
            chat_scope="group",
            thread_id=3476,
            name=f"sig:other:{idx}",
            count=20 + idx,
        )
        for idx in range(11)
    ]
    events.extend(
        [
            AudienceEvent(
                ts=now - 600,
                event_type="button",
                user_hash="fb1",
                chat_scope="group",
                thread_id=3476,
                name="sig:fb:take",
                count=1,
            ),
            AudienceEvent(
                ts=now - 3 * 86_400,
                event_type="button",
                user_hash="fb1",
                chat_scope="group",
                thread_id=3476,
                name="sig:fb:watch",
                count=2,
            ),
            AudienceEvent(
                ts=now - 200,
                event_type="button",
                user_hash="fb2",
                chat_scope="group",
                thread_id=5367,
                name="sig:fb:noise",
                count=1,
            ),
        ]
    )

    summary = aggregate_audience_dashboard(
        presence_points=points,
        events=events,
        meta={"chat_title": "margincot", "chat_type": "supergroup", "is_forum": True},
        now_ts=now,
    )
    top_names = {row["name"] for row in summary.top_buttons}
    assert "sig:fb:take" not in top_names
    assert "sig:fb:noise" not in top_names
    assert summary.feedback_buttons == {
        "window_7d": {"take": 1, "watch": 2, "noise": 1, "total": 4, "unique_users": 2},
        "window_24h": {"take": 1, "watch": 0, "noise": 1, "total": 2},
    }
    assert summary.to_dict()["feedback_buttons"] == summary.feedback_buttons
