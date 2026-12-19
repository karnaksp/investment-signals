"""Batch 108 tests: 100% neutral-zero visual card guard, signal keyboard short-direction & 64-byte callbacks."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from tinvest_signal_engine.adapters.visual_cards import (
    render_compare_chart_png,
    render_futures_curves_overview_png,
    render_watchlist_board_png,
)
from tinvest_signal_engine.domain.chart_models import CompareChartData
from tinvest_signal_engine.domain.telegram_callbacks import (
    build_chart_action_keyboard,
    build_compare_action_keyboard,
    build_compass_nav_keyboard,
    build_curve_roots_keyboard,
    build_heatmap_sector_keyboard,
    build_main_menu_keyboard,
    build_news_tickers_keyboard,
    build_pairs_spread_keyboard,
    build_secondary_menu_keyboard,
    build_signal_action_keyboard,
    build_signals_quick_keyboard,
    build_spread_action_keyboard,
    build_stats_window_keyboard,
)

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def test_visual_cards_100pct_neutral_zero_static_guard() -> None:
    src_lines = Path("src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8").splitlines()
    violations: list[str] = []
    for idx, line in enumerate(src_lines, 1):
        if ">= 0 else" in line and any(k in line for k in ("_GREEN", "_RED", "(236, 253, 245")):
            violations.append(f"L{idx}: {line.strip()[:120]}")
    assert not violations, "Green-on-zero ternary styling remaining in visual_cards.py:\n" + "\n".join(violations)


@pytest.mark.parametrize("direction", ["sweep_high", "bull_trap", "bearish", "pdh_sweep_short", "short"])
def test_signal_action_keyboard_short_directions(direction: str) -> None:
    kb = build_signal_action_keyboard("SBER", direction)
    assert kb is not None
    buttons = [btn for row in kb["inline_keyboard"] for btn in row]  # type: ignore[index]
    paper_btns = [b for b in buttons if "Paper" in b["text"]]
    assert len(paper_btns) == 1
    assert paper_btns[0]["text"] == "🔴 Paper"
    assert paper_btns[0]["callback_data"] == "sig:paper:short:SBER"


@pytest.mark.parametrize("direction", ["sweep_low", "bear_trap", "bullish", "confirmed_impulse_long", "long"])
def test_signal_action_keyboard_long_directions(direction: str) -> None:
    kb = build_signal_action_keyboard("SBER", direction)
    assert kb is not None
    buttons = [btn for row in kb["inline_keyboard"] for btn in row]  # type: ignore[index]
    paper_btns = [b for b in buttons if "Paper" in b["text"]]
    assert len(paper_btns) == 1
    assert paper_btns[0]["text"] == "🟢 Paper"
    assert paper_btns[0]["callback_data"] == "sig:paper:long:SBER"


def test_all_keyboard_builders_stay_within_64_utf8_bytes() -> None:
    keyboards = [
        build_main_menu_keyboard(),
        build_secondary_menu_keyboard(),
        build_compass_nav_keyboard("market"),
        build_signal_action_keyboard("SUPERLONGTICKER", "short"),
        build_chart_action_keyboard("SUPERLONGTICKER", active_tf="1d"),
        build_compare_action_keyboard("SBERP", "TATNP", active_tf="1d"),
        build_spread_action_keyboard("SBERP", "SBER", active_tf="1d"),
        build_curve_roots_keyboard(("CR", "SI", "MX", "GL", "GD", "BM", "NG", "EU"), active_root="NG"),
        build_signals_quick_keyboard(("SBER", "GAZP", "BMF7", "NGZ6")),
        build_heatmap_sector_keyboard(),
        build_news_tickers_keyboard((SimpleNamespace(tickers=("SBER", "LKOH", "PLZL")),)),
        build_pairs_spread_keyboard((("SBERP", "SBER"), ("TATNP", "TATN"))),
        build_stats_window_keyboard("hr", active_days=14),
    ]
    for kb in keyboards:
        assert kb is not None
        for row in kb["inline_keyboard"]:  # type: ignore[index]
            for btn in row:
                cb = btn["callback_data"]
                raw_len = len(cb.encode("utf-8"))
                assert 1 <= raw_len <= 64, f"Invalid callback_data ({raw_len}B): {cb!r}"


def test_flat_zero_compare_watchlist_and_curves_overview_render_cleanly() -> None:
    cmp_data = CompareChartData(
        ticker_a="SBER",
        ticker_b="GAZP",
        name_a="Сбербанк",
        name_b="Газпром",
        labels=("10:00", "11:00", "12:00"),
        pct_a=(0.0, 0.0, 0.0),
        pct_b=(0.0, 0.0, 0.0),
        last_a=270.0,
        last_b=130.0,
        change_a=0.0,
        change_b=0.0,
        spread_pct=0.0,
        correlation=0.0,
        period_label="2026-12-19",
        session_label="CLOSED",
    )
    assert render_compare_chart_png(cmp_data).startswith(_PNG_MAGIC)

    wl_png = render_watchlist_board_png(
        ("SBER", "GAZP"),
        moex_prices={
            "SBER_TQBR": {"last": 270.0, "change_pct": 0.0},
            "GAZP_TQBR": {"last": 130.0, "change_pct": 0.0},
        },
        moex_levels={},
        updated_label="23:55 МСК",
    )
    assert wl_png.startswith(_PNG_MAGIC)

    curves_png = render_futures_curves_overview_png(
        (),
        updated_label="23:55 МСК",
    )
    assert curves_png.startswith(_PNG_MAGIC)
