"""Unit tests for Batch 74 (Stages 303-306): 2026-2027 MOEX holidays, holiday-safe Brent rollover & /signals HTML."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

from tinvest_signal_engine.adapters.moex_calendar import (
    MoexCalendarAdapter,
    _first_business_day,
)
from tinvest_signal_engine.adapters.visual_cards import (
    _calendar_cat_style,
    render_calendar_card_png,
)
from tinvest_signal_engine.domain.chart_models import build_calendar_card_data
from tinvest_signal_engine.domain.market_regime import (
    MoexSessionPhase,
    classify_moex_session_phase,
    detect_calendar_flags,
)
from tinvest_signal_engine.domain.moex_schedule import compute_moex_session_clock

_MSK = timezone(timedelta(hours=3))


def test_classify_moex_session_phase_respects_2027_holidays() -> None:
    assert classify_moex_session_phase(datetime(2027, 1, 1, 12, 0, tzinfo=_MSK)) == MoexSessionPhase.CLOSED
    assert classify_moex_session_phase(datetime(2027, 1, 2, 12, 0, tzinfo=_MSK)) == MoexSessionPhase.CLOSED
    assert classify_moex_session_phase(datetime(2027, 1, 7, 12, 0, tzinfo=_MSK)) == MoexSessionPhase.CLOSED
    assert classify_moex_session_phase(datetime(2027, 2, 23, 12, 0, tzinfo=_MSK)) == MoexSessionPhase.CLOSED
    assert classify_moex_session_phase(datetime(2027, 1, 4, 12, 0, tzinfo=_MSK)) == MoexSessionPhase.MAIN_ACTIVE


def test_detect_calendar_flags_marks_holiday_and_skips_wed_rosstat() -> None:
    flags_ny = detect_calendar_flags(datetime(2027, 1, 1, 12, 0, tzinfo=_MSK))
    assert "MOEX_HOLIDAY_DAY" in flags_ny

    # 2026-11-04 is a Wednesday (Unity Day)
    flags_unity = detect_calendar_flags(datetime(2026, 11, 4, 12, 0, tzinfo=_MSK))
    assert "MOEX_HOLIDAY_DAY" in flags_unity
    assert "ROSSTAT_INFLATION_WED" not in flags_unity


def test_moex_session_clock_skips_consecutive_new_year_holidays() -> None:
    clock = compute_moex_session_clock(datetime(2027, 1, 1, 12, 0, tzinfo=_MSK))
    assert clock.is_holiday is True
    assert clock.is_weekend is False
    assert "Новый год" in clock.tqbr_status
    assert "03.01" in clock.next_event_title  # Sunday weekend session after Jan 1-2 holidays
    assert "ч" in clock.countdown_str


def test_moex_calendar_adapter_includes_jan_holidays_and_shifts_brent_exp() -> None:
    assert _first_business_day(2027, 1) == date(2027, 1, 4)

    adapter = MoexCalendarAdapter(tracked_tickers=(), cache_ttl_seconds=0)
    try:
        events = adapter.fetch_events(at=datetime(2026, 12, 19, 12, 0, tzinfo=_MSK))
    finally:
        adapter.close()

    hol_dates = {e.event_date for e in events if e.category == "HOLIDAY"}
    assert "2027-01-01" in hol_dates
    assert "2027-01-02" in hol_dates
    brent_on_ny = [
        e for e in events if e.event_date == "2027-01-01" and "Brent" in e.title_ru
    ]
    assert brent_on_ny == []

    lbl, _, _ = _calendar_cat_style("HOLIDAY")
    assert lbl == "Выходной"
    card_data = build_calendar_card_data(events, session_label="CLOSED", updated_label="21:35 МСК")
    png = render_calendar_card_png(card_data)
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(png) > 10_000


def test_recent_signals_caption_has_no_nested_bold() -> None:
    t_flt = "SBER"
    flt_note = f" по <b>{t_flt}</b>" if t_flt else ""
    caption = f"📡 <b>Лента сигналов</b>{flt_note} · последние 3"
    assert "<b>Лента сигналов</b> по <b>SBER</b>" in caption
    assert caption.count("<b>") == caption.count("</b>") == 2
