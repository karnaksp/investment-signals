"""Unit tests for Stage 12 /heatmap sector drill-down and /movers impulse screen."""

from __future__ import annotations

from tinvest_signal_engine.domain.chart_models import (
    format_movers_command_html,
    format_sector_detail_html,
)
from tinvest_signal_engine.domain.telegram_callbacks import (
    build_heatmap_sector_keyboard,
    parse_callback_data,
)


def test_sector_detail_and_movers() -> None:
    prices = {
        "SBER_TQBR": {"last": 270.2, "change_pct": -2.1, "change_5m_pct": 0.12},
        "VTBR_TQBR": {"last": 82.0, "change_pct": -3.4, "change_5m_pct": -0.25},
        "TATN_TQBR": {"last": 548.5, "change_pct": 3.0, "change_5m_pct": 0.45},
        "NGZ6_SPBFUT": {"last": 3.55, "change_pct": -9.2, "change_5m_pct": -0.6},
    }
    levels = {"VTBR_TQBR": {"pdh": 86.0, "pdl": 83.0}}

    fin = format_sector_detail_html(prices, levels, "fin")
    assert "Финансы" in fin
    assert "VTBR" in fin
    assert "ниже PDL" in fin

    mv = format_movers_command_html(prices)
    assert "Топ-5 роста" in mv
    assert "TATN" in mv
    assert "Топ-5 падения" in mv
    assert "NGZ6" in mv
    assert "Импульсы за 5 минут" in mv

    kb = build_heatmap_sector_keyboard()
    for btn in kb["inline_keyboard"][0]:  # type: ignore[index]
        parsed = parse_callback_data(btn["callback_data"])
        assert parsed is not None
        assert parsed.kind == "sec"
