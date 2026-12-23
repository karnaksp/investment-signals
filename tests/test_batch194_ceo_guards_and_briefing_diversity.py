"""Regression tests for Batch 194 (Stages 783–786) unified CEO macro guards & briefing diversity."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    classify_news_item,
    reclassify_stored_cluster,
)
from tinvest_signal_engine.services import (
    evening_recap_worker,
    premarket_briefing_worker,
)


def _mk_cluster(
    cid: str,
    title: str,
    category: NewsEventCategory,
    *,
    sentiment: str = "POSITIVE",
    impact: int = 90,
    tickers: tuple[str, ...] = (),
    sources: tuple[str, ...] = ("Interfax",),
    offset_min: int = 0,
) -> NewsCluster:
    ts = datetime(2026, 12, 20, 2, 0, tzinfo=UTC) - timedelta(minutes=offset_min)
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


@pytest.mark.parametrize(
    ("title", "blocked_ticker"),
    [
        ("Греф: российская экономика адаптировалась к высокой ключевой ставке", "SBER"),
        ("Глава Сбера спрогнозировал рост ВВП в 2027 году на уровне 1,5%", "SBER"),
        ("Миллер заявил о стабильной ситуации в мировой энергетике", "GAZP"),
        ("Глава Газпрома оценил спрос на энергоносители в Азии", "GAZP"),
        ("Сечин рассказал о рисках мировой инфляции и ставок ФРС", "ROSN"),
        ("Глава Роснефти предупредил о дефиците инвестиций в экономику", "ROSN"),
        ("Костин назвал факторы, помогающие российской экономике выдерживать санкции", "VTBR"),
        ("Глава ВТБ ожидает крайне медленного снижения ключевой ставки", "VTBR"),
    ],
)
def test_bluechip_ceo_macro_speeches_do_not_falsely_tag_stocks(
    title: str, blocked_ticker: str
) -> None:
    """Macro speeches by blue-chip CEOs must not falsely tag company equity tickers."""
    cluster = classify_news_item(title=title, source="VedomostiEco")
    assert blocked_ticker not in cluster.tickers


@pytest.mark.parametrize(
    ("title", "expected_ticker"),
    [
        ("Греф пообещал рекордные дивиденды акционерам по итогам года", "SBER"),
        ("Сбер увеличил чистую прибыль по РСБУ на 12%", "SBER"),
        ("Миллер обсудил экспорт газа и строительство нового трубопровода", "GAZP"),
        ("Газпром опубликовал квартальный отчёт по МСФО", "GAZP"),
        ("Сечин отчитался о росте добычи нефти и запуске месторождения", "ROSN"),
        ("Роснефть утвердила дивиденды за полугодие", "ROSN"),
        ("ВТБ увеличил чистую прибыль по МСФО", "VTBR"),
        ("Костин анонсировал выкуп акций и высокие дивиденды", "VTBR"),
    ],
)
def test_bluechip_corporate_news_still_tags_stocks(
    title: str, expected_ticker: str
) -> None:
    """Genuine corporate stories and CEO+corporate anchor news must keep stock tags."""
    cluster = classify_news_item(title=title, source="Interfax")
    assert expected_ticker in cluster.tickers


def test_reclassify_stored_cluster_updates_tags_and_preserves_multisource_boost() -> None:
    """Reclassification strips stale VTBR tag, keeps identity/boost, and drops diplomacy noise."""
    ts = datetime(2026, 12, 19, 10, 0, tzinfo=UTC)
    stale_vtbr = NewsCluster(
        cluster_id="cid-vtbr",
        title="Костин назвал факторы, помогающие российской экономике выдерживать санкции",
        summary="",
        published_at=ts,
        category=NewsEventCategory.SANCTIONS_GEO,
        sentiment="POSITIVE",
        impact_score=90,
        tickers=("VTBR",),
        sources=("Kommersant", "VedomostiEco"),
        url="https://example.com/kostin",
    )
    rebuilt = reclassify_stored_cluster(stale_vtbr)
    assert rebuilt.cluster_id == "cid-vtbr"
    assert rebuilt.published_at == ts
    assert rebuilt.sources == ("Kommersant", "VedomostiEco")
    assert rebuilt.url == "https://example.com/kostin"
    assert "VTBR" not in rebuilt.tickers
    base_single = classify_news_item(
        title=stale_vtbr.title,
        source="Kommersant VedomostiEco",
        published_at=ts,
    )
    assert rebuilt.impact_score == min(100, base_single.impact_score + 10)

    stale_noise = NewsCluster(
        cluster_id="cid-noise",
        title="Пентагон назвал контакты с Россией зрелой дипломатией",
        summary="",
        published_at=ts,
        category=NewsEventCategory.GENERAL_MARKET,
        sentiment="NEUTRAL",
        impact_score=38,
        tickers=(),
        sources=("Kommersant", "Interfax"),
        url="https://example.com/dipl",
    )
    rebuilt_noise = reclassify_stored_cluster(stale_noise)
    assert rebuilt_noise.category == NewsEventCategory.NOISE
    assert rebuilt_noise.impact_score == 0


def test_premarket_briefing_worker_diversifies_newshub_clusters(monkeypatch) -> None:
    """Premarket overnight news loader surfaces DIVIDENDS and OPEC_ENERGY alongside CBR."""
    sample = [
        _mk_cluster(
            f"cbr{i}",
            f"Набиуллина раскрыла деталь #{i} политики ключевой ставки",
            NewsEventCategory.CBR_RATE_FX,
            impact=96,
            sources=("Kommersant", "VedomostiEco"),
        )
        for i in range(10)
    ] + [
        _mk_cluster(
            "div1",
            "Фикс Прайс выплатит дивиденды по итогам года",
            NewsEventCategory.DIVIDENDS,
            impact=82,
            tickers=("FIXR",),
            sources=("Finam",),
        ),
        _mk_cluster(
            "oil1",
            "Запасы нефти Brent снизились сильнее прогноза",
            NewsEventCategory.OPEC_ENERGY,
            impact=78,
            tickers=("BR",),
            sources=("Prime",),
        ),
    ]

    class _FakeHub:
        def __init__(self, _rc) -> None:
            pass

        def recent_clusters(self, *, limit: int = 80, min_impact: int = 0):
            del limit, min_impact
            return tuple(sample)

    monkeypatch.setattr("tinvest_signal_engine.services.market_pulse.build_redis_client", object)
    monkeypatch.setattr("tinvest_signal_engine.adapters.news_hub.RedisNewsHubStore", _FakeHub)

    articles = premarket_briefing_worker._load_overnight_news()
    titles = [a.title for a in articles]
    assert len(titles) == 10
    assert any("Фикс Прайс" in t for t in titles[:3])
    assert any("Brent" in t for t in titles[:3])
    assert sum(1 for t in titles[:3] if t.startswith("Набиуллина")) == 1


def test_evening_recap_worker_diversifies_top2_news_titles(monkeypatch) -> None:
    """Evening recap selects 2 distinct news categories instead of 2 SANCTIONS_GEO items."""
    sample = (
        _mk_cluster(
            "s1",
            "Иран предложил снять санкции в Ормузском проливе",
            NewsEventCategory.SANCTIONS_GEO,
            impact=100,
            tickers=("BR",),
            sources=("Prime", "Interfax"),
        ),
        _mk_cluster(
            "s2",
            "OFAC продлила лицензию для Лукойла до января",
            NewsEventCategory.SANCTIONS_GEO,
            impact=94,
            tickers=("LKOH",),
            sources=("SmartLab", "Finam"),
        ),
        _mk_cluster(
            "c1",
            "ЦБ сохранил ключевую ставку на уровне 14%",
            NewsEventCategory.CBR_RATE_FX,
            impact=92,
            sources=("Kommersant", "VedomostiEco"),
        ),
    )

    class _FakeHub:
        def __init__(self, _rc) -> None:
            pass

        def recent_clusters(
            self,
            *,
            limit: int = 30,
            min_impact: int = 55,
            max_age_hours: float = 18.0,
        ):
            del limit, min_impact, max_age_hours
            return sample

    class _FakePaper:
        def __init__(self, _rc) -> None:
            pass

        def load_all(self):
            return {}

    monkeypatch.setattr(evening_recap_worker, "build_redis_client", object)
    monkeypatch.setattr(evening_recap_worker, "_load_dict", lambda _rc, _k: {})
    monkeypatch.setattr(evening_recap_worker, "RedisNewsHubStore", _FakeHub)
    monkeypatch.setattr(evening_recap_worker, "RedisPaperTradingStore", _FakePaper, raising=False)
    monkeypatch.setattr(evening_recap_worker, "_fetch_today_signal_count", lambda: 0)

    captured: dict[str, object] = {}

    def _fake_payload(**kwargs):
        captured.update(kwargs)
        return None, "ok"

    monkeypatch.setattr(evening_recap_worker, "build_evening_recap_payload", _fake_payload)

    out = evening_recap_worker.run_evening_recap(send=False)
    assert out == "ok"
    titles = captured["news_titles"]
    assert titles == [
        "Иран предложил снять санкции в Ормузском проливе",
        "ЦБ сохранил ключевую ставку на уровне 14%",
    ]
