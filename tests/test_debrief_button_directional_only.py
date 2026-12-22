"""Tests for strict per-signal 📍 Статус button gating, isolation, and first-hit terminal lock."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

from tinvest_signal_engine.domain.signal_lifecycle import (
    SignalFollowupRecord,
    format_signal_debrief_html,
    update_followup_telemetry,
)
from tinvest_signal_engine.domain.telegram_callbacks import build_signal_action_keyboard
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.services import shadow_evaluator as se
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


def test_has_directional_debrief_setup_requires_direction_and_entry_price() -> None:
    for neutral_type in (
        "volume_spike",
        "trade_rate_spike",
        "spread_widening",
        "candle_range_spike",
        "open_interest_spike",
    ):
        assert _has_directional_debrief_setup(_sig(neutral_type, payload={"price": 270.0})) is False

    # Directional signal without explicit positive entry price must not show the button
    assert _has_directional_debrief_setup(_sig("trapped_aggressor_long", ticker="GDH7")) is False
    assert _has_directional_debrief_setup(_sig("bull_trap_short", ticker="SBER", payload={"price": 0.0})) is False

    # Directional signal with explicit positive entry price shows the button
    assert (
        _has_directional_debrief_setup(
            _sig("trapped_aggressor_long", ticker="GDH7", payload={"price": 3711.4})
        )
        is True
    )
    assert (
        _has_directional_debrief_setup(
            _sig("price_jump", payload={"direction": "вниз", "price": 270.0})
        )
        is True
    )


def test_status_button_label_and_sink_gating() -> None:
    kb = build_signal_action_keyboard("GZH7", include_debrief=True)
    assert kb is not None
    buttons = [btn for row in kb["inline_keyboard"] for btn in row]  # type: ignore[index]
    assert any(b["text"] == "📍 Статус" and b["callback_data"] == "sig:debrief:GZH7" for b in buttons)
    assert all("Полёт" not in b["text"] for b in buttons)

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

    sink.send(_sig("volume_spike", ticker="SBER", payload={"price": 270.0}))
    neutral_cbs = [btn["callback_data"] for row in sent_payloads[0]["reply_markup"]["inline_keyboard"] for btn in row]
    assert all(not cb.startswith("sig:debrief:") for cb in neutral_cbs)

    sink.send(_sig("trapped_aggressor_long", ticker="GDH7", payload={"price": 3711.4}))
    dir_cbs = [btn["callback_data"] for row in sent_payloads[1]["reply_markup"]["inline_keyboard"] for btn in row]
    assert "sig:debrief:GDH7" in dir_cbs


def test_status_card_none_has_no_status_or_fallback() -> None:
    empty_html = format_signal_debrief_html(None, ticker="GZH7")
    assert "<b>📍 Статус сигнала · GZH7</b>" in empty_html
    assert "телеметрия пока не накоплена" in empty_html
    assert "Статус:" not in empty_html
    assert "последний направленный сигнал" not in empty_html


def test_opposite_signals_isolated_first_hit_lock_and_4h_freeze() -> None:
    t0 = datetime(2026, 12, 22, 9, 30, tzinfo=UTC)
    long_rec = SignalFollowupRecord(
        signal_id="gz-long",
        ticker="GZH7",
        instrument_id="GZH7_SPBFUT",
        signal_type="ib_sweep_long",
        direction="long",
        entry_price=9089.0,
        chat_id="-1001",
        message_id=5253,
        opened_at=t0,
        stop_price=9015.05,
    )
    short_rec = SignalFollowupRecord(
        signal_id="gz-short",
        ticker="GZH7",
        instrument_id="GZH7_SPBFUT",
        signal_type="bull_trap_short",
        direction="short",
        entry_price=9079.0,
        chat_id="-1001",
        message_id=5267,
        opened_at=t0 + timedelta(minutes=41),
        stop_price=9128.3,
    )

    # First hit: long works out (+0.5%), short gets stopped out at 9140
    long_won = update_followup_telemetry(long_rec, current_price=9140.0, now=t0 + timedelta(minutes=55))
    short_stopped = update_followup_telemetry(short_rec, current_price=9140.0, now=t0 + timedelta(minutes=55))
    assert long_won.post_status == "WORKED_OUT"
    assert long_won.atr_stop_hit is False
    assert short_stopped.post_status == "INVALIDATED"
    assert short_stopped.atr_stop_hit is True

    # Later sharp drop hits long's stop and rebounds short -> BOTH statuses stay locked!
    long_after = update_followup_telemetry(long_won, current_price=8950.0, now=t0 + timedelta(minutes=120))
    short_after = update_followup_telemetry(short_stopped, current_price=8950.0, now=t0 + timedelta(minutes=120))
    assert long_after.post_status == "WORKED_OUT"
    assert long_after.atr_stop_hit is False
    assert short_after.post_status == "INVALIDATED"
    assert short_after.atr_stop_hit is True

    # Beyond 4-hour tracking window -> record stays frozen completely
    frozen = update_followup_telemetry(long_after, current_price=9999.0, now=t0 + timedelta(hours=5))
    assert frozen == long_after

    card_html = format_signal_debrief_html(long_after)
    assert "<b>📍 Статус сигнала · GZH7 (ЛОНГ)</b>" in card_html
    assert "ib_sweep_long" in card_html
    assert "22.12 12:30 МСК" in card_html
    assert "Отработал" in card_html


def test_check_signal_lifecycles_prunes_24h_and_skips_4h_save(monkeypatch: Any) -> None:
    now = datetime.now(tz=UTC)
    old_rec = SignalFollowupRecord(
        signal_id="old",
        ticker="GZH7",
        instrument_id="GZH7_SPBFUT",
        signal_type="ib_sweep_long",
        direction="long",
        entry_price=9000.0,
        chat_id="-1001",
        message_id=1,
        opened_at=now - timedelta(hours=26),
    )
    frozen_rec = SignalFollowupRecord(
        signal_id="frozen",
        ticker="GZH7",
        instrument_id="GZH7_SPBFUT",
        signal_type="bull_trap_short",
        direction="short",
        entry_price=9050.0,
        chat_id="-1001",
        message_id=2,
        opened_at=now - timedelta(hours=6),
    )
    fresh_rec = SignalFollowupRecord(
        signal_id="fresh",
        ticker="GZH7",
        instrument_id="GZH7_SPBFUT",
        signal_type="ib_sweep_long",
        direction="long",
        entry_price=9100.0,
        chat_id="-1001",
        message_id=3,
        opened_at=now - timedelta(minutes=20),
    )
    pruned: list[tuple[str | int, int]] = []
    saved: list[str] = []

    class _FakeStore:
        def __init__(self, _rc: Any) -> None:
            return None

        def list_active_followups(self) -> list[SignalFollowupRecord]:
            return [old_rec, frozen_rec, fresh_rec]

        def remove_followup_from_index(self, chat_id: str | int, message_id: int) -> None:
            pruned.append((chat_id, message_id))

        def save_followup(self, rec: SignalFollowupRecord) -> None:
            saved.append(rec.signal_id)

        def list_active(self) -> list[Any]:
            return []

    monkeypatch.setattr(se, "RedisSignalLifecycleStore", _FakeStore)
    monkeypatch.setattr(se, "_load_json_dict", lambda _rc, _k: {"GZH7_SPBFUT": {"last": 9130.0}})

    assert se.check_signal_lifecycles_once(object()) == 0
    assert pruned == [("-1001", 1)]
    assert saved == ["fresh"]
