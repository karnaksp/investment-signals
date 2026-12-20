"""Unit tests for Stage 13 /news verified financial digest and /glossary cheat-sheet."""

from __future__ import annotations

from datetime import UTC, datetime

from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
)
from tinvest_signal_engine.domain.telegram_commands import (
    _news_relevance_score,
    format_glossary_command_html,
    format_news_command_html,
)


def test_news_relevance_boosts_vedomosti_and_smartlab() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
    for src in ("VedomostiEco", "VedomostiFin", "SmartLab"):
        c_new = NewsCluster("c1", "Новость рынка", "", now, NewsEventCategory.GENERAL_MARKET, "NEUTRAL", 40, (), (src,))
        c_other = NewsCluster("c2", "Новость рынка", "", now, NewsEventCategory.GENERAL_MARKET, "NEUTRAL", 40, (), ("OtherBlog",))
        assert _news_relevance_score(c_new) == _news_relevance_score(c_other) + 18


def test_news_command_filters_and_formats() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
    clusters = (
        NewsCluster("c1", "Сбербанк отчитался по РСБУ", "", now, NewsEventCategory.EARNINGS_RSBU_IFRS, "POSITIVE", 80, ("SBER",), ("Interfax", "TASS"), url="https://www.interfax.ru/business/123"),
        NewsCluster("c2", "Нефть Brent скорректировалась", "", now, NewsEventCategory.OPEC_ENERGY, "NEGATIVE", 70, ("BR",), ("Prime",)),
    )
    all_out = format_news_command_html(clusters)
    assert "Сбербанк" in all_out
    assert "Brent" in all_out
    assert "вес 80" in all_out
    assert '<a href="https://www.interfax.ru/business/123">Сбербанк отчитался по РСБУ</a>' in all_out
    assert "15:00 МСК" in all_out

    sber_out = format_news_command_html(clusters, ticker_filter="SBER")
    assert "Сбербанк" in sber_out
    assert "Brent" not in sber_out

    empty_out = format_news_command_html(clusters, ticker_filter="OZON")
    assert "нет" in empty_out.lower()


def test_glossary_covers_key_terms() -> None:
    g = format_glossary_command_html()
    assert len(g) < 3950
    for term in ("Импульс цены", "Снятие стопов", "PDH / PDL", "VWAP", "R:R", "Индекс настроения", "Келли", "LQDT"):
        assert term in g

    g_cont = format_glossary_command_html("контанго")
    assert "Контанго" in g_cont
    assert "YTM" not in g_cont

    g_kelly = format_glossary_command_html("келли")
    assert "Келли" in g_kelly
    assert "Импульс цены" not in g_kelly

    g_miss = format_glossary_command_html("несуществующий_термин_xyz")
    assert "не найдено" in g_miss.lower()
    assert "/glossary" in g_miss


def test_stage232_expanded_glossary_26_terms() -> None:
    from tinvest_signal_engine.domain.telegram_commands import _GLOSSARY_ENTRIES

    assert len(_GLOSSARY_ENTRIES) == 26
    full = format_glossary_command_html()
    assert len(full) < 3850, f"Glossary too long: {len(full)}"
    for q in ("клиринг", "ои", "лдв", "shadow"):
        out = format_glossary_command_html(q)
        assert "не найдено" not in out.lower(), f"Missing search hit for {q}"
