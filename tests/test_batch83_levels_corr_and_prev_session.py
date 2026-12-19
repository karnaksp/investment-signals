"""Batch 83 tests: unified /levels (HTML+PNG), chronological /corr dates, prev-session copy."""

from __future__ import annotations

from datetime import date

from tinvest_signal_engine.adapters.visual_cards import (
    _select_key_level_keys,
    render_key_levels_png,
    render_pivot_levels_png,
)
from tinvest_signal_engine.domain.key_levels import (
    format_key_levels_html,
    format_metals_parity_html,
)
from tinvest_signal_engine.domain.market_regime import GlobalQuote
from tinvest_signal_engine.domain.pivot_levels import compute_pivot_levels
from tinvest_signal_engine.services.visual_card_service import _format_date_span_ru


def test_format_key_levels_html_uses_lookup_moex_record() -> None:
    levels = {
        "BMF7_SPBFUT": {"pdh": 92.0, "pdl": 89.0, "last": 90.5},
        "NGF7_SPBFUT": {"pdh": 4.2, "pdl": 3.9, "last": 4.0},
        "NGZ6_SPBFUT": {"pdh": 3.8, "pdl": 3.4, "last": 3.6},
        "YDEX_TQBR": {"pdh": 4100.0, "pdl": 3950.0, "last": 4020.0},
        "GDH7_SPBFUT": {"pdh": 2920.0, "pdl": 2860.0, "last": 2890.0},
        "X5_TQBR": {"pdh": 2950.0, "pdl": 2850.0, "last": 2900.0},
        "SBER_TQBR": {"pdh": 275.0, "pdl": 270.0, "last": 272.0},
    }
    html_out = format_key_levels_html(levels, priority_tickers=("YNDX", "GOLD", "FIVE"))
    assert "BMF7" in html_out
    assert "NGZ6" in html_out
    assert "NGF7" not in html_out
    assert "YDEX" in html_out
    assert "GDH7" in html_out
    assert "X5" in html_out


def test_select_key_level_keys_consistent_with_lookup_moex_record() -> None:
    levels = {
        "BMF7_SPBFUT": {"pdh": 92.0, "pdl": 89.0, "last": 90.5},
        "NGF7_SPBFUT": {"pdh": 4.2, "pdl": 3.9, "last": 4.0},
        "NGZ6_SPBFUT": {"pdh": 3.8, "pdl": 3.4, "last": 3.6},
        "YDEX_TQBR": {"pdh": 4100.0, "pdl": 3950.0, "last": 4020.0},
        "GDH7_SPBFUT": {"pdh": 2920.0, "pdl": 2860.0, "last": 2890.0},
        "X5_TQBR": {"pdh": 2950.0, "pdl": 2850.0, "last": 2900.0},
        "SBER_TQBR": {"pdh": 275.0, "pdl": 270.0, "last": 272.0},
    }
    keys = _select_key_level_keys(
        levels,
        priority_tickers=("YNDX", "GOLD", "FIVE"),
        today=date(2026, 12, 19),
    )
    assert "YDEX_TQBR" in keys
    assert "GDH7_SPBFUT" in keys
    assert "X5_TQBR" in keys
    assert "BMF7_SPBFUT" in keys
    assert "NGZ6_SPBFUT" in keys
    assert "NGF7_SPBFUT" not in keys


def test_format_metals_parity_html_zero_safe_pct() -> None:
    quotes = (
        GlobalQuote(symbol="GC=F", price=2890.0, change_pct=-0.001, label_ru="Золото"),
        GlobalQuote(symbol="BZ=F", price=90.5, change_pct=0.0, label_ru="Brent"),
    )
    prices = {
        "GDH7_SPBFUT": {"last": 2890.0, "change_pct": -0.002},
        "BMF7_SPBFUT": {"last": 90.5, "change_pct": -0.001},
    }
    out = format_metals_parity_html(quotes, prices)
    assert "-0.00%" not in out
    assert "-0.0%" not in out
    assert "0.00%" in out


def test_format_date_span_ru_sorts_chronologically_across_year_boundary() -> None:
    assert _format_date_span_ru([date(2026, 12, 30), date(2027, 1, 3), date(2026, 12, 31)]) == "30.12–03.01"
    assert _format_date_span_ru([date(2026, 12, 19)]) == "19.12"
    assert _format_date_span_ru([]) == ""


def test_render_key_levels_and_pivot_png_smoke() -> None:
    levels = {
        "BMF7_SPBFUT": {"pdh": 92.0, "pdl": 89.0, "last": 90.5},
        "SBER_TQBR": {"pdh": 275.0, "pdl": 270.0, "last": 272.0},
    }
    png_l = render_key_levels_png(levels, updated_label="22:15 МСК")
    assert png_l.startswith(b"\x89PNG")

    res = compute_pivot_levels("SBER", pdh=275.0, pdl=270.0, prev_close=272.0, last_price=272.5)
    png_p = render_pivot_levels_png(res, updated_label="22:15 МСК")
    assert png_p.startswith(b"\x89PNG")
