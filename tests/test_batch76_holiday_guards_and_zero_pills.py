"""Unit tests for Batch 76 (Stages 311-314): MOEX holiday broadcast guards & zero-safe PNG pills."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

from tinvest_signal_engine.adapters.visual_cards import (
    render_ticker_chart_png,
    render_ticker_snapshot_png,
    render_watchlist_board_png,
)
from tinvest_signal_engine.domain.chart_models import IntradayChartSeries, IntradayPoint
from tinvest_signal_engine.domain.market_regime import is_moex_holiday
from tinvest_signal_engine.services.evening_recap_worker import run_evening_recap
from tinvest_signal_engine.services.intraday_pulse_check import run_intraday_check
from tinvest_signal_engine.services.premarket_briefing_worker import (
    run_premarket_briefing,
)

_MSK = timezone(timedelta(hours=3))


def test_is_moex_holiday_accepts_date_and_datetime() -> None:
    assert is_moex_holiday(date(2027, 1, 1)) is True
    assert is_moex_holiday(date(2027, 1, 7)) is True
    assert is_moex_holiday(datetime(2027, 1, 1, 9, 0, tzinfo=_MSK)) is True
    assert is_moex_holiday(date(2027, 1, 4)) is False
    assert is_moex_holiday(date(2026, 12, 19)) is False


def test_scheduled_broadcast_workers_skip_on_moex_holiday() -> None:
    ny = date(2027, 1, 1)
    assert run_premarket_briefing(send=True, today_msk=ny) is None
    assert run_intraday_check(label="test", send=True, today_msk=ny) is None
    assert run_evening_recap(send=True, today_msk=ny) == ""


def test_zero_safe_pills_render_cleanly_on_snap_chart_and_watch() -> None:
    snap_png = render_ticker_snapshot_png(
        SimpleNamespace(
            ticker="EUH7",
            display_name="Евро / Рубль",
            sector="Фьючерсы",
            session_label="CLOSED",
            last_price=91188.5,
            change_pct=-0.001,
            change_5m_pct=0.0,
            pdh=91660.0,
            pdl=90735.0,
            prev_close=91200.0,
        ),
        updated_label="21:45 МСК",
    )
    assert snap_png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(snap_png) > 10_000

    series = IntradayChartSeries(
        ticker="EUH7",
        instrument_id="EUH7_SPBFUT",
        points=(
            IntradayPoint(label="10:00", price=91180.0),
            IntradayPoint(label="11:00", price=91195.0),
            IntradayPoint(label="12:00", price=91188.5),
        ),
        last_price=91188.5,
        change_pct=-0.001,
        session_label="CLOSED",
        display_name="Евро / Рубль",
    )
    chart_png = render_ticker_chart_png(series)
    assert chart_png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(chart_png) > 10_000

    watch_png = render_watchlist_board_png(
        ["EUH7", "TATN"],
        moex_prices={
            "EUH7_SPBFUT": {"last": 91188.5, "change_pct": -0.001, "change_5m_pct": 0.0},
            "TATN_TQBR": {"last": 610.0, "change_pct": 0.0, "change_5m_pct": 0.0},
        },
        moex_levels={},
        updated_label="21:45 МСК",
    )
    assert watch_png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(watch_png) > 10_000
