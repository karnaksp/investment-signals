"""Unit tests for Stage 33 /digest personal briefing and alert proximity radar."""

from __future__ import annotations

from tinvest_signal_engine.domain.personal_digest import (
    PersonalDigestData,
    compute_nearest_alerts,
    format_personal_digest_html,
)
from tinvest_signal_engine.domain.price_alerts import PriceAlert


def test_compute_nearest_alerts_sorted_by_distance() -> None:
    alerts = (
        PriceAlert("a1", "SBER", "gt", 315.0, "1", None, "2026-12-19T10:00:00Z"),
        PriceAlert("a2", "GAZP", "pdh", None, "1", None, "2026-12-19T10:00:00Z"),
        PriceAlert("a3", "LKOH", "lt", 6990.0, "1", None, "2026-12-19T10:00:00Z"),
    )
    prices = {
        "SBER_TQBR": {"last": 300.0},
        "GAZP_TQBR": {"last": 130.0},
        "LKOH_TQBR": {"last": 7000.0},
    }
    levels = {"GAZP_TQBR": {"pdh": 131.3, "pdl": 128.0}}
    nearest = compute_nearest_alerts(alerts, prices, levels, limit=3)
    assert [n.ticker for n in nearest] == ["LKOH", "GAZP", "SBER"]
    assert nearest[0].distance_pct < 0.2
    assert abs(nearest[1].distance_pct - 1.0) < 0.05


def test_format_personal_digest_full_and_minimal() -> None:
    empty = PersonalDigestData(
        clock_str="Сб, 19.12 · 15:40 МСК",
        session_phase_ru="Выходная сессия MOEX (±3%)",
        next_event_line="Закрытие выходной сессии (3ч 20м)",
        pulse_score=44,
        pulse_mood="Баланс",
    )
    out_e = format_personal_digest_html(empty)
    assert "44/100" in out_e
    assert "Настройте /watch" in out_e

    full = PersonalDigestData(
        clock_str="Сб, 19.12 · 15:40 МСК",
        session_phase_ru="Выходная сессия MOEX (±3%)",
        next_event_line="Закрытие выходной сессии (3ч 20м)",
        pulse_score=62,
        pulse_mood="Оптимизм",
        positions_summary=("<b>SBER</b> ЛОНГ (+1.20%)",),
        watch_movers=("<b>PLZL</b> +2.10%",),
        nearest_alerts=compute_nearest_alerts(
            (PriceAlert("a1", "SBER", "gt", 303.0, "1", None, "2026-12-19T10:00:00Z"),),
            {"SBER_TQBR": {"last": 300.0}},
            {},
        ),
        top_news=(("POSITIVE", "Сбер обновил максимум"),),
        anti_tilt_warning="3 убытка подряд",
    )
    out_f = format_personal_digest_html(full)
    assert "Анти-тильт" in out_f
    assert "Ближайшие алерты" in out_f
    assert "1.00%" in out_f
