"""Unit tests for Stage 29 /check 6-gate automated pre-trade discipline checklist."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

from tinvest_signal_engine.domain.moex_schedule import compute_moex_session_clock
from tinvest_signal_engine.domain.pretrade_checklist import (
    evaluate_pretrade_checklist,
    format_check_usage_html,
    format_pretrade_checklist_html,
)
from tinvest_signal_engine.domain.trader_profile import ManualPosition


def _msk(year: int, month: int, day: int, hour: int, minute: int) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=timezone(timedelta(hours=3))).astimezone(UTC)


def test_pretrade_checklist_clean_main_session() -> None:
    clock = compute_moex_session_clock(_msk(2026, 12, 16, 12, 0))
    res = evaluate_pretrade_checklist(
        ticker="SBER",
        side="long",
        last_price=300.0,
        pdh=308.0,
        pdl=296.0,
        clock=clock,
        risk_rub=10_000.0,
        open_positions=(),
        sector="Финансы",
        anti_tilt_warning=None,
        recent_news=(("POSITIVE", "Хороший отчёт Сбера"),),
    )
    assert res.score == 6
    assert res.max_score == 6
    assert res.verdict.startswith("✅")
    out = format_pretrade_checklist_html(res)
    assert "SBER" in out
    assert "6/6" in out


def test_pretrade_checklist_risks_and_conflict() -> None:
    clock_wk = compute_moex_session_clock(_msk(2026, 12, 19, 15, 0))
    pos = ManualPosition(ticker="SBER", side="short", entry_price=302.0, opened_at="2026-12-18T12:00:00Z")
    res = evaluate_pretrade_checklist(
        ticker="SBER",
        side="long",
        last_price=304.5,
        pdh=305.0,
        pdl=298.0,
        clock=clock_wk,
        risk_rub=None,
        open_positions=(pos,),
        sector="Финансы",
        anti_tilt_warning="3 убытка подряд",
        recent_news=(("NEGATIVE", "Снижение прогноза"),),
    )
    assert res.verdict.startswith("⛔")
    assert any(g.status == "fail" and g.title == "Анти-тильт" for g in res.gates)
    assert any(g.status == "fail" and g.title == "Концентрация" for g in res.gates)
    assert any(g.status == "warn" and g.title == "Уровни PDH/PDL" for g in res.gates)
    assert any(g.status == "warn" and g.title == "Новостной фон" for g in res.gates)
    assert "/check SBER" in format_check_usage_html()
