"""Batch 272 tests: MOEX TQBR vs FORTS session routing in /check pre-trade gate."""

from __future__ import annotations

from datetime import UTC, datetime

from tinvest_signal_engine.adapters.visual_cards import render_pretrade_checklist_png
from tinvest_signal_engine.domain.moex_schedule import compute_moex_session_clock
from tinvest_signal_engine.domain.pretrade_checklist import evaluate_pretrade_checklist


def _eval(ticker: str, *, when_utc: datetime, sector: str = ""):
    clock = compute_moex_session_clock(when_utc)
    return evaluate_pretrade_checklist(
        ticker=ticker,
        side="long",
        last_price=270.0,
        pdh=275.0,
        pdl=265.0,
        clock=clock,
        risk_rub=10000.0,
        open_positions=(),
        sector=sector,
        anti_tilt_warning=None,
        recent_news=(),
    )


def test_weekend_tqbr_open_vs_forts_closed() -> None:
    when_utc = datetime(2026, 12, 20, 8, 0, tzinfo=UTC)  # Sun 11:00 MSK
    sber = _eval("SBER", when_utc=when_utc, sector="Финансы")
    assert sber.gates[0].status == "warn"
    assert sber.gates[0].title == "Сессия MOEX"
    assert "Выходная сессия" in sber.gates[0].detail

    for ticker, sector in (("GDH7", "Фьючерсы"), ("SIH7", ""), ("USDRUBF", "")):
        res = _eval(ticker, when_utc=when_utc, sector=sector)
        assert res.gates[0].status == "fail"
        assert res.gates[0].title == "Сессия FORTS"
        assert "Закрыта" in res.gates[0].detail


def test_weekday_early_morning_tqbr_open_vs_forts_closed() -> None:
    when_utc = datetime(2026, 12, 21, 4, 30, tzinfo=UTC)  # Mon 07:30 MSK
    sber = _eval("SBER", when_utc=when_utc, sector="Финансы")
    assert sber.gates[0].status == "warn"
    assert sber.gates[0].title == "Сессия MOEX"

    si = _eval("SIH7", when_utc=when_utc, sector="")
    assert si.gates[0].status == "fail"
    assert si.gates[0].title == "Сессия FORTS"
    assert "08:50" in si.gates[0].detail


def test_weekday_day_clearing_tqbr_main_vs_forts_paused() -> None:
    when_utc = datetime(2026, 12, 21, 11, 2, tzinfo=UTC)  # Mon 14:02 MSK
    sber = _eval("SBER", when_utc=when_utc, sector="Финансы")
    assert sber.gates[0].status == "pass"

    gd = _eval("GDH7", when_utc=when_utc, sector="Фьючерсы")
    assert gd.gates[0].status == "fail"
    assert "клиринг" in gd.gates[0].detail.lower()


def test_weekday_closing_auction_tqbr_fail_vs_forts_main_pass() -> None:
    when_utc = datetime(2026, 12, 21, 15, 45, tzinfo=UTC)  # Mon 18:45 MSK
    sber = _eval("SBER", when_utc=when_utc, sector="Финансы")
    assert sber.gates[0].status == "fail"
    assert "Аукцион закрытия" in sber.gates[0].detail

    gd = _eval("GDH7", when_utc=when_utc, sector="Фьючерсы")
    assert gd.gates[0].status == "pass"
    assert gd.gates[0].title == "Сессия FORTS"


def test_forts_weekend_checklist_png_smoke() -> None:
    when_utc = datetime(2026, 12, 20, 8, 0, tzinfo=UTC)  # Sun 11:00 MSK
    gd = _eval("GDH7", when_utc=when_utc, sector="Фьючерсы")
    png = render_pretrade_checklist_png(gd, last_price=270.0, updated_label="11:00 МСК")
    assert png.startswith(b"\x89PNG")
