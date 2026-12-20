"""Batch 252 checks: balanced /session TQBR & FORTS status cards."""

from __future__ import annotations

from tinvest_signal_engine.adapters.visual_cards import (
    _split_session_status_card,
    render_moex_session_png,
)
from tinvest_signal_engine.domain.moex_schedule import MoexSessionClock


def test_split_session_status_card() -> None:
    assert _split_session_status_card("Закрыта (до 09:50 МСК)") == ("Закрыта", "до 09:50 МСК")
    assert _split_session_status_card("Закрыта до понедельника") == ("Закрыта", "до понедельника")
    assert _split_session_status_card("Закрыта до вторника, 24.02") == (
        "Закрыта",
        "до вторника, 24.02",
    )
    assert _split_session_status_card("Открыта до 18:40 МСК") == ("Открыта", "до 18:40 МСК")
    assert _split_session_status_card("Основная сессия") == ("Основная сессия", "")


def test_render_moex_session_png_weekend_balances_both_cards() -> None:
    clock = MoexSessionClock(
        now_msk_str="Вс, 20.12 · 08:42 МСК",
        is_weekend=True,
        tqbr_status="Закрыта (до 09:50 МСК)",
        forts_status="Закрыта до понедельника",
        next_event_title="Выходная сессия TQBR (±3%)",
        countdown_str="1ч 8м",
        liquidity_tip="Рынок закрыт — удобное время проверить /week, /portfolio и настроить /alert.",
    )
    assert render_moex_session_png(clock).startswith(b"\x89PNG")
