"""Batch 138 tests: FORTS carry vs CBR key rate benchmark & complete Russian carry/WR terminology."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from tinvest_signal_engine.adapters.visual_cards import (
    render_futures_curve_png,
    render_futures_curves_overview_png,
)
from tinvest_signal_engine.domain.futures_curve_view import (
    build_futures_curves,
    format_carry_vs_cbr_ru,
    format_futures_curves_overview_html,
)


@pytest.mark.parametrize(
    ("carry_pct", "key_rate", "expected"),
    [
        (14.0, 14.0, "к КС ЦБ 14.0%: 0.0 п.п."),
        (14.02, 14.0, "к КС ЦБ 14.0%: 0.0 п.п."),
        (13.98, 14.0, "к КС ЦБ 14.0%: 0.0 п.п."),
        (15.5, 14.0, "к КС ЦБ 14.0%: +1.5 п.п."),
        (6.8, 14.0, "к КС ЦБ 14.0%: -7.2 п.п."),
        (-25.0, 14.0, "к КС ЦБ 14.0%: -39.0 п.п."),
    ],
)
def test_format_carry_vs_cbr_ru_neutral_zero_and_signed(
    carry_pct: float,
    key_rate: float,
    expected: str,
) -> None:
    assert format_carry_vs_cbr_ru(carry_pct, key_rate_pct=key_rate) == expected


def test_futures_curves_russian_carry_text_and_png_smoke() -> None:
    prices: dict[str, object] = {
        "SIH7_SPBFUT": {"last": 85_000.0},
        "SIM7_SPBFUT": {"last": 87_500.0},
        "SIU7_SPBFUT": {"last": 90_000.0},
        "BMF7_SPBFUT": {"last": 75.0},
        "BMG7_SPBFUT": {"last": 73.5},
    }
    curves = build_futures_curves(
        prices,
        today=date(2026, 12, 20),
        session_label="Биржа закрыта",
        updated_label="02:15 МСК",
    )
    assert len(curves) >= 2
    for curve in curves:
        assert "carry" not in curve.interpretation_ru.lower()
    html_out = format_futures_curves_overview_html(curves)
    assert "кэри" in html_out
    assert "carry" not in html_out.lower()

    si = next(c for c in curves if c.root == "SI")
    png_single = render_futures_curve_png(si)
    assert png_single.startswith(b"\x89PNG\r\n\x1a\n")
    assert len(png_single) > 5000

    png_overview = render_futures_curves_overview_png(curves, updated_label="02:15 МСК")
    assert png_overview.startswith(b"\x89PNG\r\n\x1a\n")
    assert len(png_overview) > 5000


def test_no_english_carry_win_rate_or_wr_ui_strings() -> None:
    vc_src = Path("src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    for bad in ("Вменённая ставка carry", "годовой carry", "Макс. carry"):
        assert bad not in vc_src

    vcs_src = Path("src/tinvest_signal_engine/services/visual_card_service.py").read_text(encoding="utf-8")
    for bad in ('"Win Rate"', "WR:", "carry {"):
        assert bad not in vcs_src
