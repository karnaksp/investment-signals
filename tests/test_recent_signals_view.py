"""Unit tests for Stage 19 /signals recent delivered signals formatter and keyboard."""

from __future__ import annotations

from tinvest_signal_engine.domain.recent_signals_view import (
    INFORMATIONAL_SIGNAL_TYPES,
    RecentDeliveredSignal,
    format_recent_signals_html,
    infer_signal_direction,
    signal_type_label_ru,
)
from tinvest_signal_engine.domain.telegram_callbacks import (
    build_signals_quick_keyboard,
    parse_callback_data,
)


def test_signal_type_label_and_formatting() -> None:
    assert signal_type_label_ru("stop_sweep_above") == "Снятие стопов сверху"
    assert signal_type_label_ru("trade_rate_spike") == "Всплеск частоты сделок"
    assert signal_type_label_ru("obi_dynamics") == "Скачок дисбаланса стакана (OBI)"
    assert signal_type_label_ru("microstructure_combo_long") == "Комбо микроструктуры (лонг)"
    assert signal_type_label_ru("pdh_sweep_short") == "Снятие максимума дня PDH (шорт)"
    assert signal_type_label_ru("cross_metal_lead_lag_long") == "Лаг металлов Global → MOEX (лонг)"
    assert "market_session_close" in INFORMATIONAL_SIGNAL_TYPES
    assert "volume_spike" not in INFORMATIONAL_SIGNAL_TYPES
    assert signal_type_label_ru("custom_pattern") == "Custom pattern"

    empty = format_recent_signals_html(())
    assert "пока нет" in empty
    assert "SBER" in format_recent_signals_html((), ticker_filter="sber")

    items = (
        RecentDeliveredSignal("SBER", "stop_sweep_above", "short", "18.12 14:20 МСК", 1.42),
        RecentDeliveredSignal("GAZP", "volume_spike", "long", "18.12 13:05 МСК", -0.18),
        RecentDeliveredSignal("NGZ6", "liquidity_vacuum", "", "18.12 12:10 МСК", None),
    )
    out = format_recent_signals_html(items, limit=5, ticker_filter="SBER")
    assert "SBER" in out
    assert "+1.42%" in out
    assert "GAZP" in out
    assert "-0.18%" in out
    assert "в оценке" in out
    assert "Снятие стопов сверху" in out


def test_infer_signal_direction() -> None:
    assert infer_signal_direction("volume_spike", explicit_direction="buy") == "long"
    assert infer_signal_direction("volume_spike", explicit_direction="short") == "short"
    assert infer_signal_direction("confirmed_impulse_long") == "long"
    assert infer_signal_direction("bull_trap_short") == "short"
    assert infer_signal_direction("obi_dynamics", delta_obi=-0.8) == "short"
    assert infer_signal_direction("obi_dynamics", delta_obi=0.6) == "long"
    assert infer_signal_direction("price_jump", summary_ru="Цена выросла на +0.4%") == "long"
    assert infer_signal_direction("price_jump", summary_ru="Цена снизилась на -0.5%") == "short"
    assert infer_signal_direction("spread_widening") == ""


def test_signals_quick_keyboard_round_trip() -> None:
    assert build_signals_quick_keyboard(()) is None
    kb = build_signals_quick_keyboard(["SBER", "SBER", "GAZP", "LKOH", "YDEX"])
    assert kb is not None
    btns = kb["inline_keyboard"][0]
    assert len(btns) == 3
    for btn in btns:
        parsed = parse_callback_data(btn["callback_data"])
        assert parsed is not None
        assert parsed.kind == "sig"
        assert parsed.action == "chart"
