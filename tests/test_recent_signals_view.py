"""Unit tests for Stage 19 /signals recent delivered signals formatter and keyboard."""

from __future__ import annotations

from tinvest_signal_engine.domain.recent_signals_view import (
    RecentDeliveredSignal,
    format_recent_signals_html,
    signal_type_label_ru,
)
from tinvest_signal_engine.domain.telegram_callbacks import (
    build_signals_quick_keyboard,
    parse_callback_data,
)


def test_signal_type_label_and_formatting() -> None:
    assert signal_type_label_ru("stop_sweep_above") == "Снятие стопов сверху"
    assert signal_type_label_ru("custom_pattern") == "Custom pattern"

    empty = format_recent_signals_html(())
    assert "пока нет" in empty

    items = (
        RecentDeliveredSignal("SBER", "stop_sweep_above", "short", "18.12 14:20 МСК", 1.42),
        RecentDeliveredSignal("GAZP", "volume_spike", "long", "18.12 13:05 МСК", -0.18),
        RecentDeliveredSignal("NGZ6", "liquidity_vacuum", "", "18.12 12:10 МСК", None),
    )
    out = format_recent_signals_html(items, limit=5)
    assert "SBER" in out and "+1.42%" in out
    assert "GAZP" in out and "-0.18%" in out
    assert "в оценке" in out
    assert "Снятие стопов сверху" in out


def test_signals_quick_keyboard_round_trip() -> None:
    assert build_signals_quick_keyboard(()) is None
    kb = build_signals_quick_keyboard(["SBER", "SBER", "GAZP", "LKOH", "YDEX"])
    assert kb is not None
    btns = kb["inline_keyboard"][0]
    assert len(btns) == 3
    for btn in btns:
        parsed = parse_callback_data(btn["callback_data"])
        assert parsed is not None
        assert parsed.kind == "sig" and parsed.action == "chart"
