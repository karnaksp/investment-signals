"""Unit tests for Stage 25 /session MOEX/FORTS schedule and clearing countdown clock."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

from tinvest_signal_engine.domain.moex_schedule import (
    compute_moex_session_clock,
    format_moex_session_html,
)


def _msk(year: int, month: int, day: int, hour: int, minute: int) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=timezone(timedelta(hours=3))).astimezone(UTC)


def test_moex_schedule_all_major_windows() -> None:
    # Weekday (Wednesday 2026-12-16)
    c_night = compute_moex_session_clock(_msk(2026, 12, 16, 3, 0))
    assert not c_night.is_weekend
    assert "Ночной перерыв" in c_night.tqbr_status

    c_morn_t = compute_moex_session_clock(_msk(2026, 12, 16, 7, 30))
    assert "Утренняя" in c_morn_t.tqbr_status
    assert "Закрыта" in c_morn_t.forts_status

    c_morn_f = compute_moex_session_clock(_msk(2026, 12, 16, 9, 15))
    assert "10:00" in c_morn_f.next_event_title
    assert c_morn_f.countdown_str == "45м"

    c_main = compute_moex_session_clock(_msk(2026, 12, 16, 12, 0))
    assert "Основная" in c_main.tqbr_status
    assert "Дневной клиринг" in c_main.next_event_title

    c_clr_d = compute_moex_session_clock(_msk(2026, 12, 16, 14, 2))
    assert "клиринг" in c_clr_d.forts_status.lower()
    assert c_clr_d.countdown_str == "3м"

    c_main2 = compute_moex_session_clock(_msk(2026, 12, 16, 16, 0))
    assert "Аукцион закрытия" in c_main2.next_event_title

    c_auc = compute_moex_session_clock(_msk(2026, 12, 16, 18, 45))
    assert "Аукцион закрытия" in c_auc.tqbr_status

    c_clr_e = compute_moex_session_clock(_msk(2026, 12, 16, 18, 55))
    assert "Вечерний клиринг" in c_clr_e.forts_status
    assert c_clr_e.countdown_str == "10м"

    c_eve = compute_moex_session_clock(_msk(2026, 12, 16, 21, 0))
    assert "Вечерняя" in c_eve.tqbr_status
    assert "23:50" in c_eve.next_event_title

    # Weekend (Saturday 2026-12-19)
    c_wk_pre = compute_moex_session_clock(_msk(2026, 12, 19, 8, 0))
    assert c_wk_pre.is_weekend
    assert "09:50" in c_wk_pre.tqbr_status

    c_wk_live = compute_moex_session_clock(_msk(2026, 12, 19, 15, 30))
    assert c_wk_live.is_weekend
    assert "±3%" in c_wk_live.tqbr_status
    assert c_wk_live.countdown_str == "3ч 30м"

    c_wk_end = compute_moex_session_clock(_msk(2026, 12, 19, 21, 0))
    assert c_wk_end.is_weekend
    assert "Вс" in c_wk_end.next_event_title

    html_out = format_moex_session_html(c_wk_live)
    assert "Расписание MOEX / FORTS" in html_out
    assert "3ч 30м" in html_out
