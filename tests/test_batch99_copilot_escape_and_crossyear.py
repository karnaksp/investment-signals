"""Batch 99 regression tests: copilot HTML escaping, currency/precision formatting, cross-year period."""

from __future__ import annotations

import html
import re
from datetime import date
from pathlib import Path

import pytest

from tinvest_signal_engine.adapters.channel_performance_card import _format_period_ru
from tinvest_signal_engine.domain.market_games import (
    MOEX_QUIZ_BANK,
    build_quiz_message,
    get_quiz_question,
)
from tinvest_signal_engine.domain.trader_copilot import (
    MarketContextSnapshot,
    TraderCopilotResponse,
    format_trader_response_html,
)

_ALLOWED_TG_TAG_RE = re.compile(r"</?(?:b|i|code|pre|u|s|a(?:\s+href=\"[^\"]*\")?|blockquote)>")


def _strip_allowed_tg_tags(text: str) -> str:
    return _ALLOWED_TG_TAG_RE.sub("", text)


def _dummy_response(ticker: str) -> TraderCopilotResponse:
    return TraderCopilotResponse(
        ticker=ticker,
        market_stance="NEUTRAL",
        thesis_title="Тест",
        microstructure_analysis="",
        news_drivers_analysis="",
        direct_answer="Короткий ответ.",
    )


def test_format_period_ru_same_year_and_cross_year() -> None:
    assert _format_period_ru(date(2026, 12, 13), date(2026, 12, 19)) == "13 дек – 19 дек 2026"
    assert _format_period_ru(date(2026, 12, 27), date(2027, 1, 2)) == "27 дек 2026 – 02 янв 2027"


@pytest.mark.parametrize(
    ("ticker", "instrument_id", "price", "expected_code", "forbidden"),
    [
        ("SBER", "SBER_TQBR", 298.5, "<code>298.50 ₽</code>", None),
        ("HYDR", "HYDR_TQBR", 0.425, "<code>0.425 ₽</code>", None),
        ("TGKA", "TGKA_TQBR", 0.0068, "<code>0.0068 ₽</code>", None),
        ("BMF7", "BMF7_SPBFUT", 64.35, "<code>$64.35</code>", "₽"),
        ("NGZ6", "NGZ6_SPBFUT", 3.571, "<code>$3.571</code>", "₽"),
        ("GDH7", None, 4359.7, "<code>$4359.70</code>", "₽"),
        ("MXH7", "MXH7_SPBFUT", 282500.0, "<code>282500.00</code>", "₽"),
        ("SIH7", None, 81500.0, "<code>81500.00</code>", "₽"),
        ("USDRUBF", "USDRUBF_SPBFUT", 78.45, "<code>78.45 ₽</code>", None),
    ],
)
def test_format_trader_response_html_price_currency_and_precision(
    ticker: str,
    instrument_id: str | None,
    price: float,
    expected_code: str,
    forbidden: str | None,
) -> None:
    snap = MarketContextSnapshot(
        ticker=ticker,
        instrument_id=instrument_id,
        last_price=price,
    )
    rendered = format_trader_response_html(_dummy_response(ticker), market_context=snap)
    assert expected_code in rendered
    if forbidden is not None:
        assert forbidden not in rendered.split("\n", 1)[0]


def test_quiz_bank_all_entries_escape_html_cleanly() -> None:
    q48 = get_quiz_question("q48")
    assert q48 is not None
    assert "<" in q48.question

    for q in MOEX_QUIZ_BANK:
        msg_text, _ = build_quiz_message(q)
        assert "<" not in _strip_allowed_tg_tags(msg_text), f"raw < in build_quiz_message({q.qid})"

        verdict = f"❌ <b>Мимо.</b> Правильный ответ: <b>{html.escape(q.options[q.correct_idx])}</b>"
        edit_text = (
            f"<b>🎲 Квиз MOEX</b>\n\n"
            f"{html.escape(q.question)}\n\n"
            f"{verdict}\n"
            f"<i>{html.escape(q.explanation)}</i>"
        )
        assert "<" not in _strip_allowed_tg_tags(edit_text), f"raw < in edit_text({q.qid})"


def test_copilot_service_escapes_quiz_curve_and_bet_html() -> None:
    src = Path("src/tinvest_signal_engine/services/trader_copilot_service.py").read_text(encoding="utf-8")
    assert "html.escape(q.options[q.correct_idx])" in src
    assert "html.escape(q.question)" in src
    assert "html.escape(q.explanation)" in src
    assert "html.escape(cv_tokens[0].upper())" in src
    assert "html.escape(_bargs)" in src
    # Verify /bet not-found forwards thread_id
    bet_idx = src.index("Не найдена цена для <code>{html.escape(_bargs)}</code>.")
    assert "message_thread_id" in src[bet_idx : bet_idx + 260]
