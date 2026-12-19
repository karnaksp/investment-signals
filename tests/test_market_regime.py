"""Unit tests for Phase 2 Market Regime Engine and Global Quotes."""

from __future__ import annotations

from datetime import datetime, timezone

from tinvest_signal_engine.adapters.redis_market_regime import InMemoryMarketRegimeStore
from tinvest_signal_engine.application.market_regime import MarketRegimeUseCase
from tinvest_signal_engine.domain.market_regime import (
    CalendarEvent,
    EquityRegime,
    FxContourRegime,
    GlobalQuote,
    MoexSessionPhase,
    build_market_regime_snapshot,
    classify_moex_session_phase,
    detect_calendar_flags,
    format_market_compass_html,
)


def test_session_phase_classification_moscow_windows() -> None:
    # Wednesday 2026-12-16 in MSK = UTC+3
    assert classify_moex_session_phase(datetime(2026, 12, 16, 5, 30, tzinfo=timezone.utc)) == MoexSessionPhase.MORNING_THIN
    assert classify_moex_session_phase(datetime(2026, 12, 16, 6, 55, tzinfo=timezone.utc)) == MoexSessionPhase.OPENING_AUCTION
    assert classify_moex_session_phase(datetime(2026, 12, 16, 7, 15, tzinfo=timezone.utc)) == MoexSessionPhase.MAIN_OPEN
    assert classify_moex_session_phase(datetime(2026, 12, 16, 9, 0, tzinfo=timezone.utc)) == MoexSessionPhase.MAIN_ACTIVE
    assert classify_moex_session_phase(datetime(2026, 12, 16, 11, 2, tzinfo=timezone.utc)) == MoexSessionPhase.DAY_CLEARING
    assert classify_moex_session_phase(datetime(2026, 12, 16, 13, 35, tzinfo=timezone.utc)) == MoexSessionPhase.US_OPEN
    assert classify_moex_session_phase(datetime(2026, 12, 16, 15, 45, tzinfo=timezone.utc)) == MoexSessionPhase.CLOSE_AUCTION
    assert classify_moex_session_phase(datetime(2026, 12, 16, 15, 55, tzinfo=timezone.utc)) == MoexSessionPhase.EVENING_CLEARING
    assert classify_moex_session_phase(datetime(2026, 12, 16, 18, 0, tzinfo=timezone.utc)) == MoexSessionPhase.EVENING_SESSION
    # Saturday 12:00 MSK = 09:00 UTC -> MOEX weekend session (±3%)
    assert classify_moex_session_phase(datetime(2026, 12, 19, 9, 0, tzinfo=timezone.utc)) == MoexSessionPhase.WEEKEND_THIN
    # Saturday 22:00 MSK = 19:00 UTC -> CLOSED
    assert classify_moex_session_phase(datetime(2026, 12, 19, 19, 0, tzinfo=timezone.utc)) == MoexSessionPhase.CLOSED


def test_calendar_flags_detect_cbr_rosstat_expiration_and_tax() -> None:
    # Friday 2026-12-18: CBR rate day
    flags_cbr = detect_calendar_flags(datetime(2026, 12, 18, 9, 0, tzinfo=timezone.utc))
    assert "CBR_RATE_DAY" in flags_cbr
    # Wednesday 2026-12-16: Rosstat + Expiration week (3rd Thursday is Dec 17)
    flags_wed = detect_calendar_flags(datetime(2026, 12, 16, 9, 0, tzinfo=timezone.utc))
    assert "ROSSTAT_INFLATION_WED" in flags_wed
    assert "EXPIRATION_WEEK" in flags_wed
    # Friday 2026-12-25: tax period
    flags_tax = detect_calendar_flags(datetime(2026, 12, 25, 9, 0, tzinfo=timezone.utc))
    assert "TAX_PERIOD_25_28" in flags_tax


def test_market_regime_use_case_publishes_and_formats_compass() -> None:
    class _Quotes:
        def fetch_quotes(self) -> tuple[GlobalQuote, ...]:
            return (
                GlobalQuote(symbol="BZ=F", label_ru="Brent (ICE)", price=88.07, change_pct=1.2),
                GlobalQuote(symbol="GC=F", label_ru="Золото (COMEX)", price=3671.7, change_pct=-0.4),
            )

    class _Calendar:
        def fetch_events(self, *, at: datetime) -> tuple[CalendarEvent, ...]:
            return (
                CalendarEvent(
                    event_date="2026-12-18",
                    time_msk="13:30",
                    category="CBR",
                    title_ru="Заседание ЦБ РФ по ключевой ставке",
                    importance="HIGH",
                ),
            )

    class _Stats:
        def fetch_stats(self, *, at: datetime) -> dict[str, float | None]:
            return {
                "imoex_change_pct": 1.15,
                "rub_change_pct": 0.65,
                "breadth_advancing_ratio": 0.72,
                "avg_spread_bps": 4.2,
            }

    store = InMemoryMarketRegimeStore()
    uc = MarketRegimeUseCase(
        quote_provider=_Quotes(),
        calendar_provider=_Calendar(),
        intraday_stats=_Stats(),
        store=store,
        clock=lambda: datetime(2026, 12, 18, 9, 0, tzinfo=timezone.utc),
    )
    snap = uc.refresh()
    assert snap.equity_regime == EquityRegime.TREND_UP
    assert snap.fx_contour_regime == FxContourRegime.RUB_WEAKENING
    assert "CBR_RATE_DAY" in snap.calendar_flags
    assert store.load_regime() is not None
    html = format_market_compass_html(snap, global_quotes=store.load_global_quotes())
    assert "Компас рынка" in html
    assert "Brent (ICE)" in html
    assert "Заседание ЦБ РФ" in html


def test_stage260_closed_market_guidance_is_actionable() -> None:
    snap = build_market_regime_snapshot(
        at=datetime(2026, 12, 19, 19, 0, tzinfo=timezone.utc),  # Saturday 22:00 MSK (CLOSED)
        imoex_change_pct=-1.01,
    )
    assert snap.session_phase == MoexSessionPhase.CLOSED
    assert "Биржа закрыта" in snap.trading_guidance_ru
    assert snap.trading_guidance_ru != "Режим без выраженных перекосов."
    assert "PDL" in snap.trading_guidance_ru

    snap_up = build_market_regime_snapshot(
        at=datetime(2026, 12, 19, 19, 0, tzinfo=timezone.utc),
        imoex_change_pct=1.2,
    )
    assert "PDH" in snap_up.trading_guidance_ru


def test_stage264_pick_front_future_change_chronological() -> None:
    from datetime import date
    from tinvest_signal_engine.services.market_pulse import _pick_front_future_change

    changes = {
        "MXM7_SPBFUT": -0.5,
        "MXH7_SPBFUT": -1.1,
        "MXZ6_SPBFUT": -2.3,
    }
    # After Dec 2026 expiry: expired Z6 skipped, H7 selected ahead of M7
    assert _pick_front_future_change(changes, ("MX", "MM"), ref_day=date(2026, 12, 19)) == -1.1
    # Before Dec 2026 expiry: Z6 selected chronologically ahead of H7
    assert _pick_front_future_change(changes, ("MX", "MM"), ref_day=date(2026, 12, 10)) == -2.3
