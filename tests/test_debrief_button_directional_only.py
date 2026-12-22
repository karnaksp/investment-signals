"""Tests gating the 🎯 Полёт debrief button strictly to directional signals."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

from tinvest_signal_engine.domain.signal_lifecycle import (
    SignalFollowupRecord,
    format_signal_debrief_html,
    update_followup_telemetry,
)
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.sinks import (
    TelegramAlertSink,
    _has_directional_debrief_setup,
)


def _sig(
    signal_type: str,
    *,
    ticker: str = "SBER",
    payload: dict[str, Any] | None = None,
) -> TriggerSignal:
    return TriggerSignal(
        signal_id=f"sig-{signal_type}-{ticker}",
        detected_at=datetime.now(tz=UTC),
        instrument_id=f"{ticker}_TQBR",
        ticker=ticker,
        class_code="TQBR",
        alias=ticker,
        source_event_type="candle",
        signal_type=signal_type,
        severity=2,
        metric_value=1.0,
        baseline_value=0.5,
        z_score=2.5,
        window_seconds=300,
        summary="test",
        payload=payload or {},
    )


def test_has_directional_debrief_setup_filters_neutral_signals() -> None:
    for neutral_type in (
        "volume_spike",
        "trade_rate_spike",
        "spread_widening",
        "candle_range_spike",
        "open_interest_spike",
    ):
        assert _has_directional_debrief_setup(_sig(neutral_type)) is False

    assert _has_directional_debrief_setup(_sig("trapped_aggressor_long", ticker="GDH7")) is True
    assert _has_directional_debrief_setup(_sig("bull_trap_short", ticker="SBER")) is True
    assert _has_directional_debrief_setup(_sig("confirmed_impulse_long", ticker="LKOH")) is True
    assert (
        _has_directional_debrief_setup(
            _sig("price_jump", payload={"direction": "вниз", "price": 270.0})
        )
        is True
    )


def test_telegram_alert_sink_omits_debrief_button_for_non_directional_signal() -> None:
    sent_payloads: list[dict[str, Any]] = []

    class _FakeClient:
        def post(self, _url: str, *, json: dict[str, Any]) -> Any:  # noqa: A002
            sent_payloads.append(json)
            return SimpleNamespace(
                status_code=200,
                json=lambda: {"ok": True, "result": {"message_id": 101}},
                raise_for_status=lambda: None,
            )

    sink = TelegramAlertSink(
        bot_token="tok",
        chat_id="-1001",
        client=_FakeClient(),
        attach_action_keyboard=True,
    )

    sink.send(_sig("volume_spike", ticker="SBER"))
    neutral_kb = sent_payloads[0]["reply_markup"]["inline_keyboard"]
    neutral_cbs = [btn["callback_data"] for row in neutral_kb for btn in row]
    assert all(not cb.startswith("sig:debrief:") for cb in neutral_cbs)

    sink.send(_sig("trapped_aggressor_long", ticker="GDH7", payload={"price": 3711.4}))
    dir_kb = sent_payloads[1]["reply_markup"]["inline_keyboard"]
    dir_cbs = [btn["callback_data"] for row in dir_kb for btn in row]
    assert "sig:debrief:GDH7" in dir_cbs


def test_debrief_card_shows_origin_fallback_and_locks_stopped_out_status() -> None:
    opened = datetime(2026, 12, 21, 14, 40, tzinfo=UTC)
    rec = SignalFollowupRecord(
        signal_id="s-1",
        ticker="GDH7",
        instrument_id="GDH7_SPBFUT",
        signal_type="trapped_aggressor_long",
        direction="long",
        entry_price=3711.4,
        chat_id="-1001",
        message_id=5130,
        opened_at=opened,
        stop_price=3689.8,
    )

    direct_html = format_signal_debrief_html(rec)
    assert "trapped_aggressor_long" in direct_html
    assert "21.12 17:40 МСК" in direct_html
    assert "телеметрии нет" not in direct_html

    fb_html = format_signal_debrief_html(rec, is_fallback=True)
    assert "По этому сообщению телеметрии нет" in fb_html
    assert "trapped_aggressor_long" in fb_html
    assert "21.12 17:40 МСК" in fb_html

    stopped = update_followup_telemetry(rec, current_price=3680.0, now=opened + timedelta(minutes=10))
    assert stopped.atr_stop_hit is True
    assert stopped.post_status == "INVALIDATED"

    rebounded = update_followup_telemetry(stopped, current_price=3740.0, now=opened + timedelta(minutes=40))
    assert rebounded.atr_stop_hit is True
    assert rebounded.post_status == "INVALIDATED"
