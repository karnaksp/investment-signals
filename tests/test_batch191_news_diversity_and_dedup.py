"""Regression tests for Batch 191 (Stages 771–774) NewsHub diversity & dedup."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    _headline_lead_key,
    select_diverse_top_news,
)
from tinvest_signal_engine.domain.telegram_commands import format_news_command_html


def _mk_cluster(
    cid: str,
    title: str,
    category: NewsEventCategory,
    *,
    sentiment: str = "NEUTRAL",
    impact: int = 80,
    tickers: tuple[str, ...] = (),
    sources: tuple[str, ...] = ("Interfax",),
    offset_min: int = 0,
) -> NewsCluster:
    ts = datetime(2026, 12, 20, 2, 0, tzinfo=timezone.utc) - timedelta(minutes=offset_min)
    return NewsCluster(
        cluster_id=cid,
        title=title,
        summary="",
        published_at=ts,
        category=category,
        sentiment=sentiment,
        impact_score=impact,
        tickers=tickers,
        sources=sources,
    )


def test_select_diverse_top_news_caps_lead_and_category_preserving_all_items() -> None:
    """Live 2026-12-20 scenario: caps lead/category in top-6 while keeping every cluster."""
    clusters = [
        _mk_cluster(
            "c1",
            "Иран предложил снять санкции с судов, незаконно прошедших через Ормузский пролив",
            NewsEventCategory.SANCTIONS_GEO,
            sentiment="POSITIVE",
            impact=100,
            tickers=("BR",),
            sources=("Prime", "Interfax"),
        ),
        _mk_cluster(
            "c2",
            "Лицензия для продажи зарубежных активов Лукойла продлена до 23 января 2027 года — OFAC",
            NewsEventCategory.SANCTIONS_GEO,
            sentiment="POSITIVE",
            impact=94,
            tickers=("LKOH",),
            sources=("SmartLab", "Finam"),
        ),
        _mk_cluster(
            "c3",
            "Набиуллина рассказала о перспективах понижения ключевой ставки",
            NewsEventCategory.CBR_RATE_FX,
            sentiment="POSITIVE",
            impact=94,
            sources=("Kommersant", "VedomostiEco"),
        ),
        _mk_cluster(
            "c4",
            "Набиуллина назвала условие для дальнейшего снижения ключевой ставки",
            NewsEventCategory.CBR_RATE_FX,
            sentiment="POSITIVE",
            impact=94,
            sources=("Kommersant", "VedomostiEco"),
        ),
        _mk_cluster(
            "c5",
            "ЦБ сохранил ставку, но ужесточил сигнал // Ключевой индикатор третий раз оставлен на уровне 14%",
            NewsEventCategory.CBR_RATE_FX,
            sentiment="NEGATIVE",
            impact=94,
            sources=("Kommersant", "VedomostiFin"),
        ),
        _mk_cluster(
            "c6",
            "Костин назвал факторы, помогающие российской экономике выдерживать санкции",
            NewsEventCategory.SANCTIONS_GEO,
            sentiment="POSITIVE",
            impact=90,
            tickers=("VTBR",),
            sources=("VedomostiEco",),
        ),
        _mk_cluster(
            "c7",
            '"Фикс Прайс" выплатит дивиденды в размере 0,1 рубля на акцию',
            NewsEventCategory.DIVIDENDS,
            sentiment="POSITIVE",
            impact=80,
            tickers=("FIXR",),
            sources=("Interfax",),
        ),
        _mk_cluster(
            "c8",
            "КСИР сообщил о подрыве двух танкеров в районе Ормузского пролива",
            NewsEventCategory.OPEC_ENERGY,
            sentiment="NEGATIVE",
            impact=78,
            tickers=("BR",),
            sources=("Prime",),
        ),
    ]

    result = select_diverse_top_news(clusters, limit=6, max_per_lead=1, max_per_category=2)
    assert len(result) == len(clusters)
    assert {c.cluster_id for c in result} == {c.cluster_id for c in clusters}  # type: ignore[attr-defined]

    top6 = result[:6]
    top6_ids = {c.cluster_id for c in top6}  # type: ignore[attr-defined]
    nab_leads = sum(1 for c in top6 if _headline_lead_key(str(c.title)) == "набиул")  # type: ignore[attr-defined]
    cbr_cnt = sum(1 for c in top6 if c.category == NewsEventCategory.CBR_RATE_FX)  # type: ignore[attr-defined]
    sanc_cnt = sum(1 for c in top6 if c.category == NewsEventCategory.SANCTIONS_GEO)  # type: ignore[attr-defined]
    assert nab_leads == 1
    assert cbr_cnt == 2
    assert sanc_cnt == 2
    assert "c7" in top6_ids  # DIVIDENDS (FIXR) surfaced
    assert "c8" in top6_ids  # OPEC_ENERGY (BR) surfaced


def test_select_diverse_top_news_dedups_similar_rephrased_headlines() -> None:
    """Rephrased cross-source duplicates with different lead words do not double up in top-2."""
    clusters = [
        _mk_cluster(
            "d1",
            "Лукойл продлил лицензию OFAC на продажу зарубежных активов",
            NewsEventCategory.SANCTIONS_GEO,
            tickers=("LKOH",),
            impact=94,
        ),
        _mk_cluster(
            "d2",
            "OFAC продлила лицензию для продажи зарубежных активов Лукойла",
            NewsEventCategory.M_AND_A_SPO,
            tickers=("LKOH",),
            impact=92,
        ),
        _mk_cluster(
            "d3",
            "Сбербанк увеличил чистую прибыль по РСБУ за ноябрь",
            NewsEventCategory.EARNINGS_RSBU_IFRS,
            tickers=("SBER",),
            impact=85,
        ),
    ]
    result = select_diverse_top_news(clusters, limit=2, max_per_lead=1, max_per_category=2)
    top2_ids = [c.cluster_id for c in result[:2]]  # type: ignore[attr-defined]
    assert top2_ids == ["d1", "d3"]
    assert len(result) == 3


def test_select_diverse_top_news_backfills_homogeneous_feed_cleanly() -> None:
    """Homogeneous feeds backfill cleanly without dropping items; edge lengths stay safe."""
    assert select_diverse_top_news([], limit=6) == []
    one = [_mk_cluster("o1", "ЦБ сохранил ставку 14%", NewsEventCategory.CBR_RATE_FX)]
    assert len(select_diverse_top_news(one, limit=6)) == 1
    assert len(select_diverse_top_news(one, limit=0)) == 1

    homo = [
        _mk_cluster(f"h{i}", f"ЦБ сообщил о шаге номер {i} в денежной политике", NewsEventCategory.CBR_RATE_FX)
        for i in range(4)
    ]
    res = select_diverse_top_news(homo, limit=4, max_per_lead=1, max_per_category=2)
    assert len(res) == 4
    assert {c.cluster_id for c in res} == {f"h{i}" for i in range(4)}  # type: ignore[attr-defined]


def test_format_news_command_html_diversifies_top_feed_and_preserves_totals() -> None:
    """HTML /news diversifies displayed 8 items while preserving full cluster & sentiment totals."""
    clusters = [
        _mk_cluster(f"s{i}", f"Набиуллина раскрыла деталь #{i} политики ключевой ставки", NewsEventCategory.CBR_RATE_FX, sentiment="POSITIVE", impact=95)
        for i in range(5)
    ] + [
        _mk_cluster("san1", "ЕС расширил пакет санкций против экспортёров", NewsEventCategory.SANCTIONS_GEO, sentiment="NEGATIVE", impact=90),
        _mk_cluster("san2", "Канада ввела пошлины на сталь и алюминий", NewsEventCategory.SANCTIONS_GEO, sentiment="NEGATIVE", impact=88, tickers=("CHMF",)),
        _mk_cluster("div1", "Фикс Прайс объявил дивиденды за год", NewsEventCategory.DIVIDENDS, sentiment="POSITIVE", impact=80, tickers=("FIXR",)),
        _mk_cluster("oil1", "Запасы нефти Brent снизились сильнее прогноза", NewsEventCategory.OPEC_ENERGY, sentiment="NEUTRAL", impact=75, tickers=("BR",)),
    ]

    out = format_news_command_html(clusters)
    assert "🟢 6 · ⚪ 1 · 🔴 2 (из 9 кластеров)" in out
    assert "Фикс Прайс объявил дивиденды" in out
    assert "Запасы нефти Brent снизились" in out
    assert "ЕС расширил пакет санкций" in out
    assert "Канада ввела пошлины" in out

    # Ticker-filtered mode keeps matching items intact without cross-category suppression.
    chmf_out = format_news_command_html(clusters, ticker_filter="CHMF")
    assert "из 1 кластера" in chmf_out
    assert "Канада ввела пошлины" in chmf_out


def test_digest_top2_diversity_picks_distinct_categories() -> None:
    """Personal digest top-2 picks distinct categories instead of two SANCTIONS_GEO items."""
    ranked = [
        _mk_cluster("s1", "Иран предложил снять санкции в Ормузском проливе", NewsEventCategory.SANCTIONS_GEO, impact=100, tickers=("BR",)),
        _mk_cluster("s2", "OFAC продлила лицензию для Лукойла до января", NewsEventCategory.SANCTIONS_GEO, impact=94, tickers=("LKOH",)),
        _mk_cluster("c1", "ЦБ сохранил ключевую ставку на уровне 14%", NewsEventCategory.CBR_RATE_FX, impact=92),
    ]
    picked = select_diverse_top_news(ranked, limit=2, max_per_lead=1, max_per_category=1)[:2]
    assert [c.cluster_id for c in picked] == ["s1", "c1"]  # type: ignore[attr-defined]
