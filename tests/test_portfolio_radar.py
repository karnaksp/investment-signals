"""Unit tests for Stage 10 unified /portfolio risk radar and chart alert overlays."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from tinvest_signal_engine.adapters.visual_cards import render_ticker_chart_png
from tinvest_signal_engine.domain.chart_models import IntradayChartSeries, IntradayPoint
from tinvest_signal_engine.domain.portfolio_radar import format_portfolio_radar_html
from tinvest_signal_engine.domain.price_alerts import PriceAlert
from tinvest_signal_engine.domain.trade_journal import build_closed_trade
from tinvest_signal_engine.domain.trader_profile import ManualPosition, TraderProfile


def test_portfolio_radar_flags_sector_concentration_and_anti_tilt() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    profile = TraderProfile(
        watchlist=("SBER", "PLZL"),
        risk_rub=15_000.0,
        positions=(
            ManualPosition("GAZP", "long", 135.0, now.isoformat()),
            ManualPosition("LKOH", "long", 7000.0, now.isoformat()),
            ManualPosition("ROSN", "long", 500.0, now.isoformat()),
        ),
    )
    alerts = (PriceAlert("abc123", "GAZP", "gt", 140.0, "1", None, now.isoformat()),)
    journal = tuple(
        build_closed_trade(
            ticker="SBER", side="long", entry_price=300, exit_price=294,
            opened_at=now.isoformat(), closed_at=now - timedelta(hours=i),
        )
        for i in (3, 2, 1)
    )
    html_out = format_portfolio_radar_html(
        profile=profile,
        alerts=alerts,
        journal=journal,
        moex_prices={"GAZP_TQBR": {"last": 137.0}},
        now=now,
    )
    assert "Нефтегаз" in html_out
    assert "Концентрация риска" in html_out
    assert "/stress" in html_out
    assert "Анти-тильт" in html_out
    assert "15 000 ₽" in html_out


def test_portfolio_radar_flags_two_of_three_in_same_sector() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    profile = TraderProfile(
        positions=(
            ManualPosition("SBER", "long", 270.0, now.isoformat()),
            ManualPosition("VTBR", "long", 80.0, now.isoformat()),
            ManualPosition("LKOH", "long", 7000.0, now.isoformat()),
        ),
    )
    out = format_portfolio_radar_html(
        profile=profile, alerts=(), journal=(), moex_prices={}, now=now
    )
    assert "Концентрация риска" in out
    assert "67%" in out
    assert "/stress" in out


def test_chart_renders_wicks_and_alert_overlay_lines() -> None:
    pts = tuple(
        IntradayPoint(label=f"10:{i*5:02d}", price=300.0 + i * 0.5, vwap=300.0 + i * 0.25, high=301.0 + i * 0.5, low=299.2 + i * 0.5)
        for i in range(10)
    )
    png = render_ticker_chart_png(
        IntradayChartSeries(
            ticker="SBER",
            instrument_id="SBER_TQBR",
            points=pts,
            last_price=304.5,
            change_pct=1.5,
            pdh=306.0,
            pdl=298.0,
            alert_prices=(305.5,),
        )
    )
    assert png.startswith(b"\x89PNG\r\n\x1a\n") and len(png) > 5000
