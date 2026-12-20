"""Batch 276 tests: native Russian plurals in /digest, /portfolio, and /week cards."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

from tinvest_signal_engine.adapters.visual_cards import (
    render_personal_digest_png,
    render_portfolio_radar_png,
)

_ROOT = Path(__file__).resolve().parents[1]


def test_visual_cards_no_clipped_dvizh_or_sd_abbreviations() -> None:
    src = (_ROOT / "src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert " движ." not in src
    assert " сд." not in src


def test_digest_and_portfolio_plural_render_smoke() -> None:
    digest_data = SimpleNamespace(
        clock_str="Вс, 20.12 · 09:58 МСК",
        session_phase_ru="Выходная сессия",
        next_event_line="Закрытие выходной сессии (19:00 МСК) · через 9ч 2м",
        pulse_score=28,
        pulse_mood="Осторожность",
        breadth_line="A/D 29:17 · медиана +0.02%",
        positions=(),
        alerts=(),
        watchlist_movers=(("SBER", 271.32, 0.24),),
        top_news=(),
    )
    digest_png = render_personal_digest_png(digest_data, updated_label="09:58 МСК")
    assert digest_png.startswith(b"\x89PNG")

    profile = SimpleNamespace(
        risk_rub=0.0,
        open_positions=(),
        watchlist=("SBER",),
    )
    portfolio_png = render_portfolio_radar_png(
        profile=profile,
        alerts=(),
        journal=(),
        moex_prices={},
        updated_label="09:58 МСК",
    )
    assert portfolio_png.startswith(b"\x89PNG")
