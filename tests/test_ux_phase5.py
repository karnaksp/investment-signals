"""Unit tests for Phase 5 signal clustering and zero-token Telegram commands."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from tinvest_signal_engine.domain.llm_budget import LlmBudgetSnapshot
from tinvest_signal_engine.domain.market_regime import (
    CalendarEvent,
    EquityRegime,
    FxContourRegime,
    GlobalQuote,
    MarketRegimeSnapshot,
    MoexSessionPhase,
)
from tinvest_signal_engine.domain.signal_clustering import (
    SignalClusterTracker,
    resolve_correlation_group,
)
from tinvest_signal_engine.domain.telegram_commands import (
    format_calendar_command_html,
    format_health_command_html,
    format_metals_command_html,
    format_rub_command_html,
    format_shadow_command_html,
    parse_zero_token_command,
    render_market_command_html,
)


def test_signal_clustering_groups_correlated_russian_instruments() -> None:
    assert resolve_correlation_group("GDZ6") == "precious_metals"
    assert resolve_correlation_group("PLZL") == "precious_metals"
    assert resolve_correlation_group("SBERP") == "sber"
    assert resolve_correlation_group("SRZ6") == "sber"

    tracker = SignalClusterTracker(window_seconds=60.0)
    t0 = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)
    assert tracker.observe(ticker="GDZ6", direction="long", at=t0) is None
    ann = tracker.observe(ticker="PLZL", direction="long", at=t0 + timedelta(seconds=20))
    assert ann is not None
    assert ann.leader_ticker == "GDZ6"
    assert "драгметаллы" in ann.badge_ru
    # After 60s window resets
    assert tracker.observe(ticker="SVZ6", direction="long", at=t0 + timedelta(seconds=90)) is None


def test_zero_token_command_parsing_and_formatting() -> None:
    assert parse_zero_token_command("/market") == "/market"
    assert parse_zero_token_command("/metals@ost_ap_bot") == "/metals"
    assert parse_zero_token_command("Что со Сбером?") is None

    regime = MarketRegimeSnapshot(
        captured_at=datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc),
        session_phase=MoexSessionPhase.MAIN_ACTIVE,
        equity_regime=EquityRegime.TREND_UP,
        fx_contour_regime=FxContourRegime.RUB_WEAKENING,
        imoex_change_pct=1.2,
        rub_change_pct=0.7,
        calendar_flags=("CBR_RATE_DAY",),
        trading_guidance_ru="Приоритет по тренду.",
    )
    quotes = (
        GlobalQuote(symbol="GC=F", label_ru="Золото (COMEX)", price=3671.7, change_pct=0.5),
        GlobalQuote(symbol="CNY=X", label_ru="USD/CNY", price=6.7025, change_pct=0.1),
    )
    assert "Компас рынка" in render_market_command_html(regime, quotes)
    assert "Золото (COMEX)" in format_metals_command_html(quotes)
    assert "RUB_WEAKENING" in format_rub_command_html(regime, quotes)
    assert "ЦБ" in format_calendar_command_html(
        (CalendarEvent("2026-12-18", "13:30", "CBR", "Заседание ЦБ РФ"),)
    )
    assert "morning_open_gap_play_short" in format_shadow_command_html(
        ({"signal_type": "morning_open_gap_play_short", "n": 24, "positive_rate_pct": 62.5, "avg_return_bps": 14.2},)
    )
    health = format_health_command_html(
        budget=LlmBudgetSnapshot("2026-12-18", 150_000, 12_000, {"signal_enrichment": 10_000}),
        feed_health={"Prime": "ok:20", "Interfax": "ok:15"},
        news_count=120,
        regime=regime,
    )
    assert "12,000 / 150,000" in health
    assert "2/2 OK" in health
