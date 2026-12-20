"""Batch 284 tests: crisp -100 header pills on /session, /avg, /stress, /recent, and /watch."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace

from tinvest_signal_engine.adapters.visual_cards import (
    render_avg_entry_png,
    render_moex_session_png,
    render_recent_signals_png,
    render_watchlist_board_png,
)
from tinvest_signal_engine.domain.moex_schedule import compute_moex_session_clock
from tinvest_signal_engine.domain.trade_math import compute_average_entry


def test_session_and_avg_render_smoke() -> None:
    clock = compute_moex_session_clock(datetime(2026, 12, 20, 8, 0, tzinfo=UTC))
    session_png = render_moex_session_png(clock, current_minute_msk=11 * 60)
    assert session_png.startswith(b"\x89PNG")

    avg = compute_average_entry([(310.0, 100.0), (300.0, 100.0)])
    assert avg is not None
    assert render_avg_entry_png(avg, updated_label="10:18 МСК").startswith(b"\x89PNG")


def test_recent_signals_and_watchlist_render_smoke() -> None:
    items = (
        SimpleNamespace(
            ticker="SBER",
            signal_type="price_momentum",
            direction="long",
            score=2.4,
            price=270.48,
            time_msk="10:15 МСК",
            outcome_pct=0.45,
        ),
    )
    assert render_recent_signals_png(items, updated_label="10:18 МСК").startswith(b"\x89PNG")

    wl_png = render_watchlist_board_png(
        ("SBER",),
        moex_prices={"SBER_TQBR": {"last": 270.48, "change_pct": 0.12}},
        moex_levels={},
        updated_label="10:18 МСК",
    )
    assert wl_png.startswith(b"\x89PNG")
