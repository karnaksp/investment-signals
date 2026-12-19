"""Unit tests for Stage 13 /news verified financial digest and /glossary cheat-sheet."""

from __future__ import annotations

from datetime import datetime, timezone

from tinvest_signal_engine.domain.news_intelligence import NewsCluster, NewsEventCategory
from tinvest_signal_engine.domain.telegram_commands import (
    format_glossary_command_html,
    format_news_command_html,
)


def test_news_command_filters_and_formats() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    clusters = (
        NewsCluster("c1", "Сбербанк отчитался по РСБУ", "", now, NewsEventCategory.EARNINGS_RSBU_IFRS, "POSITIVE", 80, ("SBER",), ("Interfax", "TASS")),
        NewsCluster("c2", "Нефть Brent скорректировалась", "", now, NewsEventCategory.OPEC_ENERGY, "NEGATIVE", 70, ("BR",), ("Prime",)),
    )
    all_out = format_news_command_html(clusters)
    assert "Сбербанк" in all_out and "Brent" in all_out and "вес 80" in all_out

    sber_out = format_news_command_html(clusters, ticker_filter="SBER")
    assert "Сбербанк" in sber_out and "Brent" not in sber_out

    empty_out = format_news_command_html(clusters, ticker_filter="OZON")
    assert "нет" in empty_out.lower()


def test_glossary_covers_key_terms() -> None:
    g = format_glossary_command_html()
    for term in ("Импульс цены", "Снятие стопов", "PDH / PDL", "VWAP", "R:R", "Индекс настроения"):
        assert term in g
