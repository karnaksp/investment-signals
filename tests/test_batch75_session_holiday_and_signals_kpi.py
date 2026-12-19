"""Unit tests for Batch 75 (Stages 307-310): holiday /session timeline, NYE countdown, /signals info KPI & zero-safe captions."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from tinvest_signal_engine.adapters.visual_cards import (
    render_moex_session_png,
    render_recent_signals_png,
)
from tinvest_signal_engine.domain.moex_schedule import compute_moex_session_clock
from tinvest_signal_engine.domain.recent_signals_view import RecentDeliveredSignal
from tinvest_signal_engine.services.visual_card_service import _fmt_cap_pct

_MSK = timezone(timedelta(hours=3))


def test_session_clock_holiday_flag_and_nye_countdown_skip() -> None:
    hol = compute_moex_session_clock(datetime(2027, 1, 1, 12, 0, tzinfo=_MSK))
    assert hol.is_holiday is True
    assert hol.is_weekend is False
    assert "Новый год" in hol.tqbr_status
    assert "03.01" in hol.next_event_title

    nye = compute_moex_session_clock(datetime(2026, 12, 31, 23, 55, tzinfo=_MSK))
    assert nye.is_holiday is False
    assert nye.is_weekend is False
    assert "03.01" in nye.next_event_title
    assert "Выходная сессия Вс (03.01, 09:50 МСК)" == nye.next_event_title

    # Normal Friday post-close keeps exact legacy wording
    fri = compute_moex_session_clock(datetime(2026, 12, 18, 23, 55, tzinfo=_MSK))
    assert fri.next_event_title == "Выходная сессия Сб (09:50 МСК)"

    # Normal Sunday post-close keeps exact legacy wording
    sun = compute_moex_session_clock(datetime(2026, 12, 20, 20, 0, tzinfo=_MSK))
    assert sun.next_event_title == "Утренняя сессия Пн (06:50 МСК)"


def test_render_session_holiday_and_recent_info_png() -> None:
    hol = compute_moex_session_clock(datetime(2027, 1, 1, 12, 0, tzinfo=_MSK))
    s_png = render_moex_session_png(hol, current_minute_msk=12 * 60)
    assert s_png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(s_png) > 10_000

    items = [
        RecentDeliveredSignal(
            ticker="SBER",
            signal_type="trade_rate_spike",
            direction="",
            delivered_at_msk="19.12 14:09 МСК",
            best_return_pct=None,
            summary="",
        ),
        RecentDeliveredSignal(
            ticker="SBER",
            signal_type="trade_rate_spike",
            direction="",
            delivered_at_msk="19.12 11:27 МСК",
            best_return_pct=0.001,
            summary="",
        ),
    ]
    r_png = render_recent_signals_png(items, ticker_filter="SBER", updated_label="21:40 МСК")
    assert r_png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(r_png) > 10_000


def test_fmt_cap_pct_eliminates_signed_zero() -> None:
    assert _fmt_cap_pct(0.0) == "0.00%"
    assert _fmt_cap_pct(-0.0) == "0.00%"
    assert _fmt_cap_pct(-0.001) == "0.00%"
    assert _fmt_cap_pct(0.004) == "0.00%"
    assert _fmt_cap_pct(0.01) == "+0.01%"
    assert _fmt_cap_pct(-0.01) == "-0.01%"
