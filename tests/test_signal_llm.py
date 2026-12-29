"""Unit tests for LLM signal analysis, news filtering, and enrichment."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from tinvest_signal_engine.adapters.news_provider import (
    PayloadNewsProvider,
    RssNewsProvider,
)
from tinvest_signal_engine.application.signal_llm import (
    LlmAnalyzerPort,
    NewsProviderPort,
    SignalLlmEnrichmentUseCase,
)
from tinvest_signal_engine.domain.signal_llm import (
    LlmAnalysisResult,
    LlmSignalContext,
    NewsArticle,
    format_llm_analysis_html,
    format_llm_analysis_plain,
)
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.signal_enrichment import enrich_signal_for_delivery


class MockNewsProvider(NewsProviderPort):
    def __init__(self, news: tuple[NewsArticle, ...]) -> None:
        self._news = news

    def get_recent_news(
        self,
        ticker: str,
        *,
        max_age_hours: int = 4,
        limit: int = 5,
        payload: dict[str, Any] | None = None,
    ) -> tuple[NewsArticle, ...]:
        del ticker, max_age_hours, payload
        return self._news[:limit]


class MockLlmAnalyzer(LlmAnalyzerPort):
    def __init__(
        self,
        relevant_titles: set[str] | None = None,
        analysis_to_return: LlmAnalysisResult | None = None,
    ) -> None:
        self.relevant_titles = relevant_titles or set()
        self.analysis_to_return = analysis_to_return
        self.is_news_relevant_calls: list[str] = []
        self.analyze_signal_calls: list[LlmSignalContext] = []

    def is_news_relevant(
        self, ticker: str, signal_type: str, news_title: str
    ) -> bool:
        del ticker, signal_type
        self.is_news_relevant_calls.append(news_title)
        return news_title in self.relevant_titles

    def analyze_signal(
        self, context: LlmSignalContext
    ) -> LlmAnalysisResult | None:
        self.analyze_signal_calls.append(context)
        return self.analysis_to_return


def test_domain_formatting() -> None:
    result = LlmAnalysisResult(
        has_catalyst=True,
        catalyst_summary="Чистая прибыль выросла на 15%",
        reaction_type="FUNDAMENTAL_PRICING",
        trade_bias="LONG",
        suggested_action="BUY_PULLBACK",
        risk_factor="Слабость индекса IMOEX",
        invalidation_level="Ниже 270.0",
        confidence_score=0.85,
        model_used="gemini-3.5-flash",
        tokens_used=350,
    )

    html = format_llm_analysis_html(result)
    assert "• <b>Причины:</b> Чистая прибыль выросла на 15%" in html
    assert "• <b>Отмена:</b> Ниже 270.0" in html
    assert "\n\n• <b>Отмена:</b>" in html

    plain = format_llm_analysis_plain(result)
    assert "Причины: Чистая прибыль выросла на 15%" in plain
    assert "Отмена: Ниже 270.0" in plain
    assert "\n\nОтмена:" in plain


def test_use_case_skips_when_disabled() -> None:
    news_provider = MockNewsProvider((NewsArticle(title="Отчетность Сбера"),))
    analyzer = MockLlmAnalyzer(
        relevant_titles={"Отчетность Сбера"},
        analysis_to_return=LlmAnalysisResult(
            has_catalyst=True,
            catalyst_summary="Прибыль",
            reaction_type="FUNDAMENTAL",
            trade_bias="LONG",
            suggested_action="BUY",
            risk_factor="Риск",
        ),
    )
    service = SignalLlmEnrichmentUseCase(
        news_provider=news_provider,
        llm_analyzer=analyzer,
        enabled=False,
    )

    payload = {"test": 123}
    enriched = service.enrich_payload(
        ticker="SBER",
        signal_type="confirmed_impulse_long",
        payload=payload,
        quality_score=0.9,
    )
    assert enriched == payload
    assert len(analyzer.is_news_relevant_calls) == 0


def test_use_case_skips_low_quality() -> None:
    news_provider = MockNewsProvider((NewsArticle(title="Отчетность Сбера"),))
    analyzer = MockLlmAnalyzer()
    service = SignalLlmEnrichmentUseCase(
        news_provider=news_provider,
        llm_analyzer=analyzer,
        min_quality_score=0.70,
    )

    payload = {"price_change_pct": 0.5}
    enriched = service.enrich_payload(
        ticker="SBER",
        signal_type="confirmed_impulse_long",
        payload=payload,
        quality_score=0.50,  # Below threshold
    )
    assert enriched == payload
    assert len(analyzer.is_news_relevant_calls) == 0


def test_use_case_skips_irrelevant_signal_type() -> None:
    news_provider = MockNewsProvider((NewsArticle(title="Отчетность"),))
    analyzer = MockLlmAnalyzer()
    service = SignalLlmEnrichmentUseCase(
        news_provider=news_provider,
        llm_analyzer=analyzer,
    )

    payload = {"spoofing": True}
    enriched = service.enrich_payload(
        ticker="SBER",
        signal_type="orderbook_spoofing_bid_pull",  # Microstructure noise, not news-driven
        payload=payload,
        quality_score=0.95,
    )
    assert enriched == payload
    assert len(analyzer.is_news_relevant_calls) == 0


def test_use_case_cooldown_per_ticker() -> None:
    fixed_time = datetime(2026, 11, 12, 10, 0, tzinfo=UTC)
    current_time = fixed_time

    def clock() -> datetime:
        return current_time

    news_provider = MockNewsProvider((NewsArticle(title="Дивиденды"),))
    sample_analysis = LlmAnalysisResult(
        has_catalyst=True,
        catalyst_summary="Дивиденды 33 руб",
        reaction_type="FUNDAMENTAL",
        trade_bias="LONG",
        suggested_action="BUY",
        risk_factor="Нет",
    )
    analyzer = MockLlmAnalyzer(
        relevant_titles={"Дивиденды"},
        analysis_to_return=sample_analysis,
    )

    service = SignalLlmEnrichmentUseCase(
        news_provider=news_provider,
        llm_analyzer=analyzer,
        cooldown_seconds=1800,  # 30 minutes
        clock=clock,
    )

    # First call: triggers analysis
    payload1 = service.enrich_payload(
        ticker="SBER",
        signal_type="confirmed_impulse_long",
        payload={"sample": 1},
        quality_score=0.85,
    )
    assert "llm_analysis" in payload1
    assert len(analyzer.analyze_signal_calls) == 1

    # Second call 5 minutes later: skipped due to cooldown!
    current_time = datetime(2026, 11, 12, 10, 5, tzinfo=UTC)
    payload2 = service.enrich_payload(
        ticker="SBER",
        signal_type="confirmed_impulse_long",
        payload={"sample": 2},
        quality_score=0.85,
    )
    assert "llm_analysis" not in payload2
    assert len(analyzer.analyze_signal_calls) == 1

    # Different ticker at 10:05: NOT skipped!
    payload3 = service.enrich_payload(
        ticker="GAZP",
        signal_type="confirmed_impulse_long",
        payload={"sample": 3},
        quality_score=0.85,
    )
    assert "llm_analysis" in payload3
    assert len(analyzer.analyze_signal_calls) == 2


def test_use_case_fast_binary_filter() -> None:
    news_items = (
        NewsArticle(title="Чистая прибыль выросла"),
        NewsArticle(title="Выставка картин в офисе"),
    )
    news_provider = MockNewsProvider(news_items)
    analyzer = MockLlmAnalyzer(
        relevant_titles={"Чистая прибыль выросла"},
        analysis_to_return=LlmAnalysisResult(
            has_catalyst=True,
            catalyst_summary="Прибыль",
            reaction_type="FUNDAMENTAL",
            trade_bias="LONG",
            suggested_action="BUY",
            risk_factor="Риск",
        ),
    )
    service = SignalLlmEnrichmentUseCase(
        news_provider=news_provider,
        llm_analyzer=analyzer,
    )

    enriched = service.enrich_payload(
        ticker="SBER",
        signal_type="confirmed_impulse_long",
        payload={"obi": 0.8},
        quality_score=0.8,
    )

    assert "llm_analysis" in enriched
    assert len(analyzer.is_news_relevant_calls) == 2
    # Verify deep analyzer was called with ONLY the relevant article
    assert len(analyzer.analyze_signal_calls) == 1
    passed_articles = analyzer.analyze_signal_calls[0].news_items
    assert len(passed_articles) == 1
    assert passed_articles[0].title == "Чистая прибыль выросла"


def test_payload_news_provider() -> None:
    provider = PayloadNewsProvider()
    payload = {
        "news": [
            "Совет директоров одобрил дивиденды",
            {"title": "Выручка +20%", "summary": "Отчет по МСФО"},
        ]
    }
    extracted = provider.extract_from_payload("LKOH", payload)
    assert len(extracted) == 2
    assert extracted[0].title == "Совет директоров одобрил дивиденды"
    assert extracted[1].title == "Выручка +20%"
    assert extracted[1].summary == "Отчет по МСФО"


def test_rss_news_provider_keyword_matching() -> None:
    provider = RssNewsProvider()
    provider._cached_articles = [
        NewsArticle(title="Сбербанк отчитался о рекордной прибыли", source="RBC"),
        NewsArticle(title="Новак заявил о балансе на рынке нефти", source="RBC"),
        NewsArticle(title="Акции Газпрома упали на фоне снижения экспорта", source="RBC"),
    ]
    provider._last_fetch_ts = 9999999999.0  # Prevent network fetch in test

    sber_news = provider.get_recent_news("SBER")
    assert len(sber_news) == 1
    assert "Сбербанк" in sber_news[0].title

    gazp_news = provider.get_recent_news("GAZP")
    assert len(gazp_news) == 1
    assert "Газпрома" in gazp_news[0].title


def _sample_signal(**kwargs) -> TriggerSignal:
    defaults = {
        "signal_id": "00000000-0000-4000-8000-000000000001",
        "detected_at": datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC),
        "instrument_id": "inst-1",
        "ticker": "SBER",
        "class_code": "TQBR",
        "alias": "sber",
        "source_event_type": "trade",
        "signal_type": "confirmed_impulse_long",
        "severity": 2,
        "metric_value": 1200.0,
        "baseline_value": 400.0,
        "z_score": 4.2,
        "window_seconds": 60,
        "summary": "SBER rolling volume impulse.",
        "payload": {"price_change_pct": 2.1, "quality_score": 0.85},
    }
    defaults.update(kwargs)
    return TriggerSignal(**defaults)


def test_signal_enrichment_integration_with_llm() -> None:
    news_provider = MockNewsProvider((NewsArticle(title="Рекордные дивиденды"),))
    analyzer = MockLlmAnalyzer(
        relevant_titles={"Рекордные дивиденды"},
        analysis_to_return=LlmAnalysisResult(
            has_catalyst=True,
            catalyst_summary="Рекордные дивиденды 33 руб.",
            reaction_type="FUNDAMENTAL_PRICING",
            trade_bias="LONG",
            suggested_action="BUY_MOMENTUM",
            risk_factor="Перекупленность",
            invalidation_level="Ниже 275.0",
        ),
    )
    llm_service = SignalLlmEnrichmentUseCase(
        news_provider=news_provider,
        llm_analyzer=analyzer,
        min_quality_score=0.5,
    )

    signal = _sample_signal(
        signal_type="confirmed_impulse_long",
        ticker="SBER",
        payload={
            "price_change_pct": 2.1,
            "quality_score": 0.85,
        },
    )

    enriched = enrich_signal_for_delivery(signal, llm_service=llm_service)

    assert "llm_analysis" in enriched.payload
    tg_html = enriched.payload["telegram_html"]
    assert "ЛОНГ · по импульсу" in tg_html
    assert "Рекордные дивиденды 33 руб." in tg_html
    assert "Анализ катализатора:" not in tg_html


def test_asset_position_analysis_formatting() -> None:
    from tinvest_signal_engine.domain.signal_llm import (
        AssetPositionAnalysisResult,
        format_position_analysis_html,
        format_position_analysis_plain,
    )

    pos_result = AssetPositionAnalysisResult(
        commodity="gold",
        sentiment="OVERHEATED_BULLISH",
        bias_title="Фонды наращивают ставку на рост золота",
        smart_money_summary="Фонды увеличили чистый лонг до 75%",
        crowd_bias="Розница в умеренном лонге",
        interpretation="Сильный тренд, но растет риск локального отката",
        macro_drivers="Закупки центробанков поддерживают восходящий тренд",
        actionable_advice="Искать покупки на коррекциях",
        risk_factors="Уход ниже $2650",
    )

    html = format_position_analysis_html(pos_result, commodity_title="Золото")
    assert "Анализ позиционирования · Золото" in html
    assert "ПЕРЕГРЕТЫЙ ЛОНГ" in html
    assert "Фонды увеличили чистый лонг до 75%" in html
    assert "Искать покупки на коррекциях" in html

    plain = format_position_analysis_plain(pos_result, commodity_title="Золото")
    assert "[Анализ позиций: Золото - OVERHEATED_BULLISH]" in plain
    assert "Фонды наращивают ставку на рост золота" in plain


def test_use_case_analyze_asset_positions() -> None:
    from tinvest_signal_engine.domain.signal_llm import AssetPositionAnalysisResult

    pos_sample = AssetPositionAnalysisResult(
        commodity="brent",
        sentiment="BEARISH",
        bias_title="Производители агрессивно хеджируют падение нефти",
        smart_money_summary="Коммерческие участники нарастили шорт",
        crowd_bias="Спекулянты сокращают лонги",
        interpretation="Слабый спрос давит на котировки",
        macro_drivers="Рост добычи вне ОПЕК+",
        actionable_advice="Продавать на отскоках",
        risk_factors="Геополитическое обострение на Ближнем Востоке",
    )

    class MockPositionLlmAnalyzer(MockLlmAnalyzer):
        def analyze_position_report(self, context):
            self.position_context = context
            return pos_sample

    analyzer = MockPositionLlmAnalyzer()
    service = SignalLlmEnrichmentUseCase(
        news_provider=MockNewsProvider(()),
        llm_analyzer=analyzer,
    )

    payload = {
        "commodity": "brent",
        "source_exchange": "ICE",
        "trading_day": "2026-11-10",
        "previous_day": "2026-11-03",
        "sections": [
            {
                "source": "ICE",
                "period": "weekly",
                "groups": [
                    {
                        "category": "managed_money",
                        "longs": 80000,
                        "shorts": 120000,
                        "previous_longs": 90000,
                        "previous_shorts": 110000,
                    }
                ],
            }
        ],
    }

    result = service.analyze_asset_positions(payload)
    assert result is not None
    assert result.sentiment == "BEARISH"
    assert result.commodity == "brent"
    assert "Производители агрессивно" in result.bias_title
    assert "Managed Money" in analyzer.position_context.sections_summary


def test_domain_formatting_with_market_context() -> None:
    result = LlmAnalysisResult(
        has_catalyst=False,
        catalyst_summary="Локальный спекулятивный импульс спроса в валютной секции",
        reaction_type="MOMENTUM_FLOW",
        trade_bias="LONG",
        suggested_action="BUY_MOMENTUM",
        risk_factor="Ложный пробой с резким возвратом к VWAP при затухании объема",
        invalidation_level="Пробой ниже 91.10",
        market_context_summary="Фьючерс EUR/RUB (EuZ6) зафиксировал оборот 97.34 млн ₽ при росте объема в 12.6 раз к норме",
        confidence_score=0.82,
    )
    html = format_llm_analysis_html(result)
    assert "• <b>Фон:</b> Фьючерс EUR/RUB" in html
    assert "EUR/RUB" in html
    assert "• <b>Причины:</b> Локальный спекулятивный импульс" in html
    assert "• <b>Риск:</b> Ложный пробой" in html
    assert "• <b>Отмена:</b> Пробой ниже 91.10" in html
    assert "• <b>Фон:</b>" in html and "\n\n• <b>Причины:</b>" in html


def test_resolve_instrument_info() -> None:
    from tinvest_signal_engine.domain.signal_llm import resolve_instrument_info

    name, asset_type = resolve_instrument_info("EuZ6", "SPBFUT")
    assert "EUR/RUB" in name
    assert "валютный фьючерс" in asset_type

    name_sber, asset_sber = resolve_instrument_info("SBER", "TQBR")
    assert "Сбербанк" in name_sber
    assert "акции" in asset_sber


def test_google_news_provider_and_keywords() -> None:
    from tinvest_signal_engine.adapters.news_provider import (
        GoogleNewsProvider,
        get_search_query_for_ticker,
        resolve_ticker_keywords,
    )
    from tinvest_signal_engine.domain.trader_copilot import InternetNewsItem

    assert "курс евро рубль" in get_search_query_for_ticker("EuZ6")
    assert "ЕВРО" in resolve_ticker_keywords("EuZ6")

    class DummySearchAdapter:
        def search_news(self, query: str, limit: int = 5):
            del query, limit
            return (
                InternetNewsItem(
                    title="ЦБ установил курс евро",
                    summary="Евро вырос",
                    url="https://cbr.ru",
                ),
            )

    provider = GoogleNewsProvider(search_adapter=DummySearchAdapter())
    news = provider.get_recent_news("EuZ6")
    assert len(news) == 1
    assert "ЦБ установил курс евро" in news[0].title


def test_volume_spike_without_news_still_analyzed_with_market_context() -> None:
    # Simulates the user's EuZ6 case: volume spike, no news in feed, but rich microstructure
    analyzer = MockLlmAnalyzer(
        relevant_titles=set(),
        analysis_to_return=LlmAnalysisResult(
            has_catalyst=False,
            catalyst_summary="Спекулятивный приток в стакан EUR/RUB без внешнего инфоповода",
            reaction_type="MOMENTUM_FLOW",
            trade_bias="LONG",
            suggested_action="BUY_MOMENTUM",
            risk_factor="Быстрое затухание ликвидности",
            invalidation_level="Ниже 91.20",
            market_context_summary="Фьючерс EUR/RUB: резкий всплеск объема 1065 лотов (~97.34 млн ₽, x12.6 к базе)",
            confidence_score=0.85,
        ),
    )
    # News provider returns zero news
    news_provider = MockNewsProvider(())
    service = SignalLlmEnrichmentUseCase(
        news_provider=news_provider,
        llm_analyzer=analyzer,
        min_quality_score=0.65,
    )

    payload = {
        "class_code": "SPBFUT",
        "window_lots": 1065,
        "window_notional": 97340000.0,
        "ratio_to_baseline": 12.59,
        "last_price": 91.45,
        "spread_bps": 1.8,
        "obi": 0.45,
        "direction": "long",
        "quality_score": 0.70,
    }

    enriched = service.enrich_payload(
        ticker="EuZ6",
        signal_type="volume_spike",
        payload=payload,
        quality_score=0.70,
        headline_ru="Объём за 180 с: 1065 лотов, оборот ≈ 97,34 млн ₽ (x12,59 к базе).",
    )

    assert "llm_analysis" in enriched
    assert len(analyzer.analyze_signal_calls) == 1
    ctx = analyzer.analyze_signal_calls[0]
    assert ctx.ticker == "EuZ6"
    assert "EUR/RUB" in ctx.instrument_name
    assert ctx.lots == 1065
    assert ctx.notional_rub == 97340000.0
    assert ctx.volume_ratio == 12.59
    assert ctx.spread_bps == 1.8

    html = enriched["llm_analysis_html"]
    assert "• <b>Фон:</b>" in html
    assert "97.34 млн ₽" in html
    assert "Спекулятивный приток" in html



@pytest.mark.parametrize("signal_type", [
    "obi_dynamics", "aggressive_trade_burst", "futures_positioning",
    "liquidity_vacuum", "microstructure_combo_long", "large_trade_print",
])
def test_realtime_signal_types_receive_analysis(signal_type):
    result = LlmAnalysisResult(
        has_catalyst=False,
        catalyst_summary="Активный поток",
        reaction_type="MOMENTUM_FLOW",
        trade_bias="LONG",
        suggested_action="WAIT_PULLBACK",
        risk_factor="Риск отката",
    )
    analyzer = MockLlmAnalyzer(analysis_to_return=result)
    service = SignalLlmEnrichmentUseCase(
        news_provider=MockNewsProvider(()), llm_analyzer=analyzer,
    )
    enriched = service.enrich_payload(
        ticker="SBER", signal_type=signal_type,
        payload={"window_notional": 45_000_000}, quality_score=0.95,
    )
    assert enriched["llm_analysis_status"] == "completed"
    assert len(analyzer.analyze_signal_calls) == 1


def test_signal_id_cache_prevents_duplicate_analysis_on_retries():
    result = LlmAnalysisResult(
        has_catalyst=False,
        catalyst_summary="Активный поток",
        reaction_type="MOMENTUM_FLOW",
        trade_bias="LONG",
        suggested_action="WAIT_PULLBACK",
        risk_factor="Риск отката",
    )
    analyzer = MockLlmAnalyzer(analysis_to_return=result)
    service = SignalLlmEnrichmentUseCase(
        news_provider=MockNewsProvider(()), llm_analyzer=analyzer,
    )

    sig_id = "test-signal-retry-id-12345"
    payload = {"window_notional": 50_000_000}

    # First attempt (e.g. delivery attempt 1)
    res1 = service.enrich_payload(
        ticker="SBER", signal_type="confirmed_impulse_long",
        payload=payload, quality_score=0.9, signal_id=sig_id,
    )
    assert res1["llm_analysis_status"] == "completed"
    assert len(analyzer.analyze_signal_calls) == 1

    # Second attempt (e.g. delivery attempt 2 after Telegram 429)
    res2 = service.enrich_payload(
        ticker="SBER", signal_type="confirmed_impulse_long",
        payload=payload, quality_score=0.9, signal_id=sig_id,
    )
    assert res2["llm_analysis_status"] == "completed"
    assert res2["llm_analysis_html"] == res1["llm_analysis_html"]
    # Verify analyzer was NOT called a second time
    assert len(analyzer.analyze_signal_calls) == 1


def test_microstructure_signals_skip_news_to_save_rpm():
    result = LlmAnalysisResult(
        has_catalyst=False,
        catalyst_summary="Дисбаланс заявок",
        reaction_type="MOMENTUM_FLOW",
        trade_bias="LONG",
        suggested_action="WAIT_PULLBACK",
        risk_factor="Риск отката",
    )
    analyzer = MockLlmAnalyzer(analysis_to_return=result)
    news_items = (NewsArticle(title="Корпоративная новость"),)
    news_provider = MockNewsProvider(news_items)
    service = SignalLlmEnrichmentUseCase(
        news_provider=news_provider, llm_analyzer=analyzer,
    )

    enriched = service.enrich_payload(
        ticker="SiZ6", signal_type="obi_dynamics",
        payload={"window_notional": 50_000_000}, quality_score=0.9,
    )
    assert enriched["llm_analysis_status"] == "completed"
    # Verify is_news_relevant was NOT called (microstructure signals skip news)
    assert len(analyzer.is_news_relevant_calls) == 0
    assert len(analyzer.analyze_signal_calls) == 1


def test_news_relevance_cache_avoids_repeated_checks():
    result = LlmAnalysisResult(
        has_catalyst=True,
        catalyst_summary="Прибыль",
        reaction_type="FUNDAMENTAL",
        trade_bias="LONG",
        suggested_action="BUY",
        risk_factor="Риск",
    )
    analyzer = MockLlmAnalyzer(
        relevant_titles={"Чистая прибыль удвоилась"},
        analysis_to_return=result,
    )
    news_items = (NewsArticle(title="Чистая прибыль удвоилась"),)
    news_provider = MockNewsProvider(news_items)
    service = SignalLlmEnrichmentUseCase(
        news_provider=news_provider, llm_analyzer=analyzer,
    )

    # First signal checks news
    service.enrich_payload(
        ticker="SBER", signal_type="confirmed_impulse_long",
        payload={"sample": 1}, quality_score=0.9,
    )
    assert len(analyzer.is_news_relevant_calls) == 1

    # Second signal for another event with the same news title uses cache
    service.enrich_payload(
        ticker="SBER", signal_type="price_jump",
        payload={"sample": 2}, quality_score=0.9,
    )
    # is_news_relevant should still be 1 call because of cache
    assert len(analyzer.is_news_relevant_calls) == 1


def test_unavailable_analysis_sets_cooldown_backoff():
    analyzer = MockLlmAnalyzer(analysis_to_return=None)
    service = SignalLlmEnrichmentUseCase(
        news_provider=MockNewsProvider(()), llm_analyzer=analyzer,
    )

    # First call fails (returns unavailable)
    res1 = service.enrich_payload(
        ticker="GAZP", signal_type="confirmed_impulse_long",
        payload={"sample": 1}, quality_score=0.9,
    )
    assert res1["llm_analysis_status"] == "unavailable"
    assert len(analyzer.analyze_signal_calls) == 1

    # Immediate second call for same ticker/type is suppressed by cooldown
    service.enrich_payload(
        ticker="GAZP", signal_type="confirmed_impulse_long",
        payload={"sample": 2}, quality_score=0.9,
    )
    # Should not call analyzer again
    assert len(analyzer.analyze_signal_calls) == 1


def test_temporal_signal_history_is_maintained_and_passed_to_llm():

    analyzer = MockLlmAnalyzer(
        analysis_to_return=LlmAnalysisResult(
            has_catalyst=False,
            catalyst_summary="Аномальный объем",
            reaction_type="MOMENTUM_FLOW",
            trade_bias="SHORT",
            suggested_action="BREAKOUT_FOLLOW",
            risk_factor="Отскок",
        )
    )
    service = SignalLlmEnrichmentUseCase(
        news_provider=MockNewsProvider(()),
        llm_analyzer=analyzer,
        cooldown_seconds=0,
    )

    # First signal on NGX6: volume spike
    p1 = {
        "window_lots": 24800.0,
        "signed_delta_qty": -12600.0,
        "price_change_bps": -35.0,
        "last_price": 3.22,
        "interpretation_ru": "Всплеск объёма за 180 с",
    }
    service.enrich_payload(
        ticker="NGX6",
        signal_type="volume_spike",
        payload=p1,
        headline_ru="Всплеск объёма за 180 с",
        quality_score=0.9,
    )
    assert len(analyzer.analyze_signal_calls) == 1
    ctx1 = analyzer.analyze_signal_calls[0]
    assert ctx1.signed_delta_lots == -12600.0
    assert "Henry Hub" in ctx1.underlying_benchmark
    assert len(ctx1.recent_signals_history) == 0

    # Second signal on NGX6: confirmed impulse short
    p2 = {
        "price_change_bps": -68.8,
        "signed_delta_qty": -12600.0,
        "last_price": 3.198,
        "interpretation_ru": "Подтверждённый импульс вниз",
    }
    service.enrich_payload(
        ticker="NGX6",
        signal_type="confirmed_impulse_short",
        payload=p2,
        headline_ru="Подтверждённый импульс вниз: цена -68,8 б.п.",
        quality_score=0.9,
    )
    assert len(analyzer.analyze_signal_calls) == 2
    ctx2 = analyzer.analyze_signal_calls[1]
    assert len(ctx2.recent_signals_history) == 1
    assert "volume_spike" in ctx2.recent_signals_history[0]
    assert "дельта -12,600" in ctx2.recent_signals_history[0]


def test_guardrail_corrects_hallucinated_long_on_short_orderflow():
    """If the LLM returns LONG BUY_MOMENTUM on severe sell pressure, guardrail clamps it."""
    analyzer = MockLlmAnalyzer(
        analysis_to_return=LlmAnalysisResult(
            has_catalyst=True,
            catalyst_summary="Европейский газ вырос",
            reaction_type="BUY_MOMENTUM",
            trade_bias="LONG",
            suggested_action="BUY_MOMENTUM",
            risk_factor="Фиксация прибыли",
        )
    )
    service = SignalLlmEnrichmentUseCase(
        news_provider=MockNewsProvider(()),
        llm_analyzer=analyzer,
        cooldown_seconds=0,
    )

    payload = {
        "price_change_pct": -0.68,
        "signed_delta_qty": -12600.0,
        "trade_direction": "вниз",
    }
    enriched = service.enrich_payload(
        ticker="NGX6",
        signal_type="confirmed_impulse_short",
        payload=payload,
        quality_score=0.9,
    )

    llm_res = enriched["llm_analysis"]
    # Trade bias MUST NOT remain LONG! Guardrail forces NEUTRAL and WAIT_CONFIRMATION
    assert llm_res["trade_bias"] == "NEUTRAL"
    assert llm_res["suggested_action"] == "WAIT_CONFIRMATION"
    assert "Конфликт модели" in llm_res["risk_factor"]


def test_guardrail_corrects_hallucinated_short_on_long_orderflow():
    """If the LLM returns SHORT on aggressive buying pressure, guardrail clamps it."""
    analyzer = MockLlmAnalyzer(
        analysis_to_return=LlmAnalysisResult(
            has_catalyst=False,
            catalyst_summary="Импульс",
            reaction_type="MOMENTUM_FLOW",
            trade_bias="SHORT",
            suggested_action="BREAKOUT_FOLLOW",
            risk_factor="Риск отката",
        )
    )
    service = SignalLlmEnrichmentUseCase(
        news_provider=MockNewsProvider(()),
        llm_analyzer=analyzer,
        cooldown_seconds=0,
    )

    payload = {
        "price_change_pct": 0.85,
        "signed_delta_qty": 8500.0,
        "trade_direction": "вверх",
    }
    enriched = service.enrich_payload(
        ticker="SBER",
        signal_type="confirmed_impulse_long",
        payload=payload,
        quality_score=0.9,
    )

    llm_res = enriched["llm_analysis"]
    assert llm_res["trade_bias"] == "NEUTRAL"
    assert llm_res["suggested_action"] == "WAIT_CONFIRMATION"
    assert "Конфликт модели" in llm_res["risk_factor"]


def test_guardrail_damps_symmetric_volume_spike():
    """Symmetric volume spike without confirmed price direction cannot have aggressive BUY_MOMENTUM."""
    analyzer = MockLlmAnalyzer(
        analysis_to_return=LlmAnalysisResult(
            has_catalyst=False,
            catalyst_summary="Всплеск объема",
            reaction_type="MOMENTUM_FLOW",
            trade_bias="LONG",
            suggested_action="BUY_MOMENTUM",
            risk_factor="Шум",
        )
    )
    service = SignalLlmEnrichmentUseCase(
        news_provider=MockNewsProvider(()),
        llm_analyzer=analyzer,
        cooldown_seconds=0,
    )

    payload = {
        "window_lots": 10000.0,
        "signed_delta_qty": 50.0,  # Negligible delta
        "price_change_pct": 0.01,  # Negligible price move
    }
    enriched = service.enrich_payload(
        ticker="GAZP",
        signal_type="volume_spike",
        payload=payload,
        quality_score=0.9,
    )

    llm_res = enriched["llm_analysis"]
    assert llm_res["trade_bias"] == "NEUTRAL"
    assert llm_res["suggested_action"] == "WAIT_CONFIRMATION"
    assert "Направление всплеска объема еще не подтверждено" in llm_res["risk_factor"]


def test_benchmark_note_resolution():
    from tinvest_signal_engine.domain.signal_llm import resolve_benchmark_note

    assert "Henry Hub" in resolve_benchmark_note("NGX6")
    assert "Brent" in resolve_benchmark_note("BRF7")
    assert "XAU/USD" in resolve_benchmark_note("GDZ6")
    assert "USD/RUB" in resolve_benchmark_note("SiZ6")
    assert resolve_benchmark_note("SBER") == ""


def test_senior_gemini_defaults_and_thought_part_filtering() -> None:
    from unittest.mock import MagicMock

    from tinvest_signal_engine.adapters.gemini_analyzer import GeminiLlmAnalyzer
    from tinvest_signal_engine.adapters.gemini_trader import GeminiTraderCopilotAdapter
    from tinvest_signal_engine.domain.trader_copilot import TraderDeskQuery

    mock_client = MagicMock()
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.extensions = {}
    mock_resp.json.return_value = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {"thought": True, "text": "Here is internal reasoning..."},
                        {
                            "text": (
                                '```json\n{"has_catalyst": true, "catalyst_summary": "Серебро снижается на росте доллара", '
                                '"reaction_type": "FUNDAMENTAL_PRICING", "trade_bias": "SHORT", '
                                '"suggested_action": "WAIT_PULLBACK", "risk_factor": "Отскок от поддержки", '
                                '"invalidation_level": "Выше 43.05", '
                                '"market_context_summary": "Аномальный объем на фоне роста индекса доллара — давление на металлы.", '
                                '"confidence_score": 0.78, "orderflow_interpretation": "Продажи преобладают"}\n```'
                            )
                        },
                    ]
                }
            }
        ],
        "usageMetadata": {"totalTokenCount": 1420},
    }
    mock_client.post.return_value = mock_resp

    analyzer = GeminiLlmAnalyzer(api_key="test-key", client=mock_client)
    assert analyzer._analyzer_model == "gemini-pro-latest"
    assert analyzer._gatekeeper_model == "gemini-3.8-flash"

    res = analyzer.analyze_signal(LlmSignalContext(ticker="SVH7", signal_type="volume_spike"))
    assert res is not None
    assert res.model_used == "gemini-pro-latest"
    assert res.catalyst_summary == "Серебро снижается на росте доллара"
    assert "gemini-pro-latest" in mock_client.post.call_args[0][0]
    sent_gen = mock_client.post.call_args[1]["json"]["generationConfig"]
    assert sent_gen["thinkingConfig"] == {"thinkingBudget": 256}
    assert sent_gen["maxOutputTokens"] == 1400

    # Verify prose market context keeps capital first letter and isn't cut at em-dash
    html_out = format_llm_analysis_html(res)
    assert "• <b>Фон:</b> Аномальный объем на фоне роста индекса доллара — давление на металлы." in html_out

    # Trader copilot defaults & thought-part filtering
    trader_client = MagicMock()
    trader_resp = MagicMock()
    trader_resp.status_code = 200
    trader_resp.json.return_value = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {"thought": True, "text": "Thinking about SVH7..."},
                        {
                            "text": (
                                '{"direct_answer": "Серебро корректируется вместе с металлами.", '
                                '"market_stance": "BEARISH", "thesis_title": "Коррекция в SVH7"}'
                            )
                        },
                    ]
                }
            }
        ],
        "usageMetadata": {"totalTokenCount": 900},
    }
    trader_client.post.return_value = trader_resp

    copilot = GeminiTraderCopilotAdapter(api_key="test-key", client=trader_client)
    assert copilot._models[0] == "gemini-pro-latest"
    cop_resp = copilot.consult_trader(TraderDeskQuery(query_text="Что по SVH7?", ticker="SVH7"))
    assert cop_resp.direct_answer == "Серебро корректируется вместе с металлами."
    assert cop_resp.model_used == "gemini-pro-latest"


def test_multistage_news_fallback_cascade_and_grounding_links() -> None:
    from unittest.mock import MagicMock

    from tinvest_signal_engine.adapters.news_provider import GeminiWebSearchNewsProvider
    from tinvest_signal_engine.domain.news_intelligence import is_targeted_search_news_relevant

    # 1. Price-move headline for silver must pass targeted search filter & NewsHub anchor check
    assert is_targeted_search_news_relevant("SVH7", "Золото и серебро подешевели")
    assert not is_targeted_search_news_relevant("SVH7", "Серебряные кольца со скидкой 50%")

    class _CountingProvider:
        def __init__(self, items: tuple[NewsArticle, ...]) -> None:
            self.items = items
            self.calls = 0

        def get_recent_news(self, ticker: str, *, max_age_hours: int = 4, limit: int = 5, payload=None):
            del ticker, max_age_hours, limit, payload
            self.calls += 1
            return self.items

    # Stage 1 hit skips Stage 2 and Stage 3
    p1_hit = _CountingProvider((NewsArticle(title="Серебро подешевело на росте доллара", source="TASS", url="https://tass.ru/1"),))
    p2_skip = _CountingProvider((NewsArticle(title="Google RSS hit"),))
    p3_skip = _CountingProvider((NewsArticle(title="Web search hit"),))
    a1 = MockLlmAnalyzer(
        analysis_to_return=LlmAnalysisResult(
            has_catalyst=True,
            catalyst_summary="Серебро снижается на укреплении доллара",
            reaction_type="FUNDAMENTAL_PRICING",
            trade_bias="SHORT",
            suggested_action="WAIT_PULLBACK",
            risk_factor="Отскок",
        )
    )
    uc1 = SignalLlmEnrichmentUseCase(
        news_provider=p1_hit,
        fallback_news_providers=(p2_skip, p3_skip),
        llm_analyzer=a1,
        use_llm_news_gatekeeper=False,
        cooldown_seconds=0,
    )
    out1 = uc1.enrich_payload(ticker="SVH7", signal_type="volume_spike", payload={}, quality_score=0.9)
    assert p1_hit.calls == 1
    assert p2_skip.calls == 0
    assert p3_skip.calls == 0
    assert "https://tass.ru/1" in out1["llm_analysis_html"]

    # Stage 1 miss -> Stage 2 hit ("Золото и серебро подешевели") skips Stage 3
    p1_miss = _CountingProvider(())
    p2_hit = _CountingProvider((NewsArticle(title="Золото и серебро подешевели", source="RBC", url="https://rbc.ru/2"),))
    p3_skip2 = _CountingProvider(())
    a2 = MockLlmAnalyzer(
        analysis_to_return=LlmAnalysisResult(
            has_catalyst=False,
            catalyst_summary="Снижение драгметаллов усилило продажи в SVH7",
            reaction_type="FUNDAMENTAL_PRICING",
            trade_bias="SHORT",
            suggested_action="WAIT_PULLBACK",
            risk_factor="Отскок",
        )
    )
    uc2 = SignalLlmEnrichmentUseCase(
        news_provider=p1_miss,
        fallback_news_providers=(p2_hit, p3_skip2),
        llm_analyzer=a2,
        use_llm_news_gatekeeper=False,
        cooldown_seconds=0,
    )
    out2 = uc2.enrich_payload(ticker="SVH7", signal_type="volume_spike", payload={}, quality_score=0.9)
    assert p1_miss.calls == 1
    assert p2_hit.calls == 1
    assert p3_skip2.calls == 0
    assert "• <b>Причины:</b> Снижение драгметаллов усилило продажи в SVH7" in out2["llm_analysis_html"]
    assert "https://rbc.ru/2" in out2["llm_analysis_html"]

    # Stage 1 & 2 miss -> Stage 3 GeminiWebSearchNewsProvider parses groundingChunks
    web_client = MagicMock()
    web_resp = MagicMock()
    web_resp.status_code = 200
    web_resp.json.return_value = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {"text": "Серебро падает из-за укрепления доллара и фиксации прибыли после ралли."}
                    ]
                },
                "groundingMetadata": {
                    "groundingChunks": [
                        {"web": {"uri": "https://www.fxstreet.com/silver-drop", "title": "FXStreet"}},
                        {"web": {"uri": "https://www.investing.com/news/silver", "title": "investing.com"}},
                    ]
                },
            }
        ]
    }
    web_client.post.return_value = web_resp
    web_provider = GeminiWebSearchNewsProvider(api_key="test-key", client=web_client)
    uc3 = SignalLlmEnrichmentUseCase(
        news_provider=_CountingProvider(()),
        fallback_news_providers=(_CountingProvider(()), web_provider),
        llm_analyzer=a2,
        use_llm_news_gatekeeper=False,
        cooldown_seconds=0,
    )
    out3 = uc3.enrich_payload(ticker="SVH7", signal_type="volume_spike", payload={}, quality_score=0.9)
    assert web_client.post.call_args[1]["json"]["tools"] == [{"google_search": {}}]
    assert "https://www.fxstreet.com/silver-drop" in out3["llm_analysis_html"]
    assert "FXStreet" in out3["llm_analysis_html"]
    assert "<i>(" in out3["llm_analysis_html"]


def test_format_llm_analysis_hides_links_when_no_external_news_statement() -> None:
    res = LlmAnalysisResult(
        has_catalyst=False,
        catalyst_summary="Прямого фундаментального новостного драйвера нет; сработал локальный импульс.",
        reaction_type="MOMENTUM_FLOW",
        trade_bias="SHORT",
        suggested_action="WAIT_PULLBACK",
        risk_factor="Отскок",
    )
    items = (NewsArticle(title="Серебро", source="FXStreet", url="https://www.fxstreet.com/1"),)
    html_out = format_llm_analysis_html(res, news_items=items)
    assert "fxstreet.com" not in html_out


def test_swing_llm_enrichment_and_thought_filtering() -> None:
    from datetime import UTC, datetime
    from unittest.mock import MagicMock

    from tinvest_signal_engine.adapters.gemini_analyzer import GeminiLlmAnalyzer
    from tinvest_signal_engine.domain.signal_horizon import (
        SwingCandidate,
        format_swing_signal_html,
    )

    mock_client = MagicMock()
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.extensions = {}
    mock_resp.json.return_value = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {"thought": True, "text": "Internal swing reasoning..."},
                        {
                            "text": (
                                '{"idea_summary_ru": "Продавцы постепенно забирают инициативу в ETH/USDF: '
                                'покупки слабеют и в активные, и в спокойные дни, день закрылся у низов.", '
                                '"reasons_summary_ru": "Давление на крипторынок усилилось на фоне фиксации прибыли после ралли.", '
                                '"has_catalyst": true, '
                                '"risk_summary_ru": "Резкий отскок биткоина может быстро вернуть цену выше входа."}'
                            )
                        },
                    ]
                }
            }
        ],
        "usageMetadata": {"totalTokenCount": 1350},
    }
    mock_client.post.return_value = mock_resp

    analyzer = GeminiLlmAnalyzer(api_key="test-key", client=mock_client)
    cand = SwingCandidate(
        ticker="ETHUSDF",
        instrument_id="ETHUSDF_SPBFUT",
        signal_type="swing_nvi_pvi_conf_short",
        direction="short",
        entry_low=1523.58,
        entry_high=1535.82,
        entry_mid=1529.7,
        stop_price=1641.72,
        tp1_price=1422.16,
        tp2_price=1296.7,
        daily_atr_pct=3.5,
        potential_pct=15.2,
        risk_reward=2.1,
        confluence_score=4,
        confluence_reasons_ru=(
            "NVI и PVI (Fosback): оба индекса ниже SMA(30) — выход умных денег и толпы (без EMA)",
            "закрытие бара в нижних 40% диапазона",
        ),
        carry_note_ru="Без маржинального процента; следите за базисом к споту и экспирацией.",
        holding_window_ru="3–10 дн.",
        detected_at=datetime(2026, 12, 28, 7, 0, tzinfo=UTC),
    )

    class _NewsStub:
        def get_recent_news(self, ticker: str, *, max_age_hours: int = 4, limit: int = 5, payload=None):
            del ticker, max_age_hours, limit, payload
            return (
                NewsArticle(
                    title="Ethereum снизился на фиксации прибыли в криптосекторе",
                    source="CoinTelegraph",
                    url="https://cointelegraph.com/news/eth-pullback",
                ),
            )

    uc = SignalLlmEnrichmentUseCase(
        news_provider=_NewsStub(),
        llm_analyzer=analyzer,
        use_llm_news_gatekeeper=False,
        cooldown_seconds=0,
    )
    llm_meta = uc.enrich_swing_candidate(
        cand,
        positioning_note_ru="👥 MOEX (ETH): физ 74% лонг · юр нетто шорт -12k, Z₆₀ -2.1 · по юрлицам (Z₆₀)",
    )
    assert llm_meta["model_used"] == "gemini-pro-latest"
    card = format_swing_signal_html(
        cand,
        positioning_note_ru="👥 MOEX (ETH): физ 74% лонг · юр нетто шорт -12k, Z₆₀ -2.1 · по юрлицам (Z₆₀)",
        idea_summary_ru=llm_meta["idea_summary_ru"],
        reasons_html=llm_meta["reasons_html"],
        risk_summary_ru=llm_meta["risk_summary_ru"],
    )
    assert "<b>ETH/USDF</b></a> · <b>ШОРТ · Свинг 3–10 дн.</b>" in card
    assert "• <b>Суть:</b> Продавцы постепенно забирают инициативу" in card
    assert "• <b>Крупные игроки:</b> На Мосбирже крупные участники (юрлица) держат чистый шорт" in card
    assert "• <b>Причины:</b> Давление на крипторынок усилилось" in card
    assert "https://cointelegraph.com/news/eth-pullback" in card
    assert "• <b>Риск:</b> Резкий отскок биткоина" in card
    assert "Вечный фьючерс без экспирации" in card
    for banned in ("Fosback", "NVI", "PVI", "SMA(", "(без EMA)", "Z₆₀", "экспирацией"):
        assert banned not in card


def test_participant_context_oi_and_promoted_alpha_pattern_enrichment() -> None:
    analyzer = MockLlmAnalyzer(
        analysis_to_return=LlmAnalysisResult(
            has_catalyst=False,
            catalyst_summary=(
                "Внешних новостей нет — после выноса максимума собрали стоп-ликвидность "
                "продавцов и разгрузили объём об запоздалые покупки."
            ),
            reaction_type="LIQUIDITY_SWEEP",
            trade_bias="SHORT",
            suggested_action="FADE",
            risk_factor="Повторный пробой пика на новом притоке ОИ.",
            invalidation_level="Закрытие 5m выше 27920.",
        )
    )
    provider_calls: list[tuple[str, str]] = []

    def _fake_pos_provider(ticker: str, direction: str) -> str:
        provider_calls.append((ticker, direction))
        return "👥 MOEX (SR): физ 72% лонг · юр нетто шорт -15k"

    uc = SignalLlmEnrichmentUseCase(
        news_provider=MockNewsProvider(()),
        llm_analyzer=analyzer,
        positioning_provider=_fake_pos_provider,
        cooldown_seconds=0,
    )

    # Microstructure-only spoofing signal remains skipped by default
    skipped = uc.enrich_payload(
        ticker="SRH7",
        signal_type="orderbook_spoofing_bid_pull",
        payload={"quality_score": 0.95},
        quality_score=0.95,
    )
    assert "llm_analysis" not in skipped
    assert not analyzer.analyze_signal_calls

    # Promoted Alpha/Shadow Lab directional pattern IS analyzed by default
    payload_promoted = {
        "direction": "short",
        "price_change_pct": -0.35,
        "open_interest_delta": -420.0,
        "swept_level": 27850.0,
        "fakeout_peak": 27910.0,
        "trapped_delta_qty": 1150.0,
        "crowd_divergence_badge_ru": "Пульс: 78% за лонг (перегрев толпы)",
        "news_anomaly_badge_ru": "Тихое движение: 40 лент молчат",
    }
    out = uc.enrich_payload(
        ticker="SRH7",
        signal_type="alpha_liquidity_trap_short",
        payload=payload_promoted,
        quality_score=0.9,
    )
    assert out["llm_analysis_status"] == "completed"
    assert len(analyzer.analyze_signal_calls) == 1
    ctx = analyzer.analyze_signal_calls[0]
    assert provider_calls == [("SRH7", "short")]
    assert ctx.open_interest_delta == -420.0
    assert "физ 72% лонг" in ctx.positioning_context
    assert "Пульс: 78% за лонг" in ctx.crowd_context
    assert "Тихое движение: 40 лент молчат" in ctx.crowd_context
    assert "снятый уровень 27850" in ctx.session_price_context
    assert "ликвидация и выход длинных позиций по стопам" in ctx.session_price_context

    # Pre-populated moex_positioning_badge_ru takes precedence over provider fallback
    uc.enrich_payload(
        ticker="RIH7",
        signal_type="alpha_squeeze_breakout_long",
        payload={
            "direction": "long",
            "price_change_pct": 0.42,
            "oi_delta": 310.0,
            "moex_positioning_badge_ru": "👥 MOEX (RI): юрлица набирают лонг",
        },
        quality_score=0.9,
    )
    assert len(provider_calls) == 1
    ctx2 = analyzer.analyze_signal_calls[1]
    assert ctx2.open_interest_delta == 310.0
    assert ctx2.positioning_context == "👥 MOEX (RI): юрлица набирают лонг"
    assert "инициативный набор длинных позиций" in ctx2.session_price_context


def test_prompts_include_participant_psychology_and_suppress_spurious_links() -> None:
    from datetime import UTC, datetime
    from unittest.mock import MagicMock

    from tinvest_signal_engine.adapters.gemini_analyzer import GeminiLlmAnalyzer
    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate
    from tinvest_signal_engine.domain.signal_llm import (
        SwingLlmAnalysisResult,
        SwingLlmContext,
        format_swing_reasons_html,
    )

    mock_client = MagicMock()
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.extensions = {}
    mock_resp.json.return_value = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "text": (
                                '{"has_catalyst": false, '
                                '"catalyst_summary": "Внешних новостей нет — крупный участник собрал стопы за уровнем.", '
                                '"reaction_type": "LIQUIDITY_SWEEP", "trade_bias": "SHORT", '
                                '"suggested_action": "FADE", "risk_factor": "Возврат выше пика.", '
                                '"invalidation_level": "Выше 27920.", "market_context_summary": "Тонкий стакан.", '
                                '"confidence_score": 0.72, "orderflow_interpretation": "Продажи после выноса."}'
                            )
                        }
                    ]
                }
            }
        ],
        "usageMetadata": {"totalTokenCount": 950},
    }
    mock_client.post.return_value = mock_resp

    analyzer = GeminiLlmAnalyzer(api_key="test-key", client=mock_client)
    res = analyzer.analyze_signal(
        LlmSignalContext(
            ticker="SRH7",
            signal_type="bull_trap_short",
            open_interest_delta=-250.0,
            positioning_context="физ 74% лонг · юр нетто шорт",
            crowd_context="Тихое движение: 40 лент молчат",
        )
    )
    assert res is not None
    req_json = mock_client.post.call_args[1]["json"]
    sys_txt = req_json["systemInstruction"]["parts"][0]["text"]
    usr_txt = req_json["contents"][0]["parts"][0]["text"]
    assert "МЕХАНИКА КРУПНЫХ УЧАСТНИКОВ И ПСИХОЛОГИЯ ТОЛПЫ" in sys_txt
    assert "Изменение открытого интереса (ΔOI): -250 контрактов" in usr_txt
    assert "Позиционирование участников (физлица vs юрлица MOEX): физ 74% лонг · юр нетто шорт" in usr_txt
    assert "Сентимент толпы и межрыночный контекст: Тихое движение: 40 лент молчат" in usr_txt

    # Tangential news link MUST be hidden when has_catalyst=False and text says "Внешних новостей нет"
    tangential = (NewsArticle(title="Обзор сектора", source="RBC", url="https://rbc.ru/tangential"),)
    intraday_html = format_llm_analysis_html(res, news_items=tangential)
    assert "Внешних новостей нет — крупный участник собрал стопы за уровнем." in intraday_html
    assert "rbc.ru" not in intraday_html

    # Long substantive explanation (>95 chars) is preserved even if it contains a boilerplate substring
    long_res = LlmAnalysisResult(
        has_catalyst=False,
        catalyst_summary=(
            "Подтверждённых корпоративных новостей в ленте нет, однако на открытии США цену "
            "вывели за локальный максимум для сбора стоп-заявок и набора встречного шорта."
        ),
        reaction_type="LIQUIDITY_SWEEP",
        trade_bias="SHORT",
        suggested_action="FADE",
        risk_factor="Повторный тест максимума.",
    )
    long_html = format_llm_analysis_html(long_res, news_items=tangential)
    assert "для сбора стоп-заявок и набора встречного шорта." in long_html
    assert "rbc.ru" not in long_html

    # SWING prompt includes participant psychology & suppresses unrelated links
    mock_resp.json.return_value = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "text": (
                                '{"idea_summary_ru": "Продавцы давят после ложного прокола.", '
                                '"reasons_summary_ru": "Без новостного повода: перегруженная длинная сторона толпы даёт топливо снижению.", '
                                '"has_catalyst": false, '
                                '"risk_summary_ru": "Возврат выше уровня сломает сценарий."}'
                            )
                        }
                    ]
                }
            }
        ],
        "usageMetadata": {"totalTokenCount": 820},
    }
    sw_ctx = SwingLlmContext(
        ticker="SRH7",
        signal_type="swing_fakeout_short",
        direction="short",
        holding_window_ru="3–10 дн.",
        positioning_summary_ru="физлица сильно в лонге, юрлица в шорте",
    )
    sw_res = analyzer.analyze_swing_signal(sw_ctx)
    assert sw_res is not None
    sw_req = mock_client.post.call_args[1]["json"]
    sw_sys = sw_req["systemInstruction"]["parts"][0]["text"]
    assert "психологию толпы" in sw_sys
    assert "кукловод" in sw_sys
    sw_reasons = format_swing_reasons_html(sw_res, news_items=tangential)
    assert "Без новостного повода:" in sw_reasons
    assert "rbc.ru" not in sw_reasons

    # Ensure SwingLlmAnalysisResult & SwingCandidate remain unused-free
    assert isinstance(sw_res, SwingLlmAnalysisResult)
    assert isinstance(
        SwingCandidate(
            ticker="SRH7",
            instrument_id="SRH7_SPBFUT",
            signal_type="swing_fakeout_short",
            direction="short",
            entry_low=1.0,
            entry_high=2.0,
            entry_mid=1.5,
            stop_price=3.0,
            tp1_price=1.0,
            tp2_price=0.5,
            daily_atr_pct=1.0,
            potential_pct=10.0,
            risk_reward=2.0,
            confluence_score=3,
            confluence_reasons_ru=(),
            carry_note_ru="",
            holding_window_ru="3–10 дн.",
            detected_at=datetime(2026, 12, 28, 7, 0, tzinfo=UTC),
        ),
        SwingCandidate,
    )


def test_parse_gemini_json_object_and_truncated_retry() -> None:
    import json
    from unittest.mock import MagicMock, patch

    from tinvest_signal_engine.adapters.gemini_analyzer import (
        GeminiLlmAnalyzer,
        _parse_gemini_json_object,
    )

    assert _parse_gemini_json_object('[{"trade_bias": "NEUTRAL"}]') == {
        "trade_bias": "NEUTRAL"
    }
    assert _parse_gemini_json_object('```json\n{"a": 1}\n```') == {"a": 1}

    analyzer = GeminiLlmAnalyzer(
        api_key="test-key",
        gatekeeper_model="gemini-flash-test",
        analyzer_model="gemini-pro-test",
        client=MagicMock(),
        lightweight_signal_types=frozenset({"volume_spike"}),
    )
    calls: list[int] = []

    def _fake_post(_url: str, payload: dict[str, Any], **_kw: Any) -> MagicMock:
        calls.append(int(payload["generationConfig"]["maxOutputTokens"]))
        resp = MagicMock()
        resp.status_code = 200
        resp.extensions = {"gemini_model": "gemini-flash-test"}
        if len(calls) == 1:
            txt = '{"catalyst_summary": "обрыв'
        else:
            txt = json.dumps(
                {
                    "has_catalyst": False,
                    "catalyst_summary": "Внешних новостей нет — всплеск объёма.",
                    "reaction_type": "MOMENTUM_FLOW",
                    "trade_bias": "NEUTRAL",
                    "suggested_action": "WAIT_CONFIRMATION",
                    "risk_factor": "Риск отката.",
                    "invalidation_level": "Возврат ниже середины бара.",
                    "confidence_score": 0.6,
                }
            )
        resp.json.return_value = {
            "candidates": [{"content": {"parts": [{"text": txt}]}}],
            "usageMetadata": {"totalTokenCount": 420},
        }
        return resp

    with patch.object(analyzer, "_post_with_fallback", side_effect=_fake_post):
        res = analyzer.analyze_signal(LlmSignalContext(ticker="SVH7", signal_type="volume_spike"))
    assert res is not None
    assert calls == [1024, 1424]


def test_format_llm_analysis_html_deduplicates_source_labels() -> None:
    res = LlmAnalysisResult(
        has_catalyst=True,
        catalyst_summary="Рост волатильности на рынке серебра.",
        reaction_type="FUNDAMENTAL_PRICING",
        trade_bias="NEUTRAL",
        suggested_action="WAIT_CONFIRMATION",
        risk_factor="Высокая волатильность.",
    )
    items = (
        NewsArticle(title="Silver 1", source="Yahoo_Metals", url="https://example.com/1"),
        NewsArticle(title="Silver 2", source="Yahoo_Metals", url="https://example.com/2"),
    )
    out = format_llm_analysis_html(res, news_items=items)
    assert out.count("Yahoo_Metals") == 1


def test_volatility_detector_forces_neutral_trade_bias() -> None:
    analyzer = MockLlmAnalyzer(
        analysis_to_return=LlmAnalysisResult(
            has_catalyst=False,
            catalyst_summary="Внешних новостей нет — всплеск оборота.",
            reaction_type="MOMENTUM_FLOW",
            trade_bias="SHORT",
            suggested_action="SELL_MOMENTUM",
            risk_factor="Высокая волатильность.",
            invalidation_level="Возврат цены.",
        )
    )
    uc = SignalLlmEnrichmentUseCase(
        news_provider=MockNewsProvider(()),
        llm_analyzer=analyzer,
        cooldown_seconds=0,
    )
    out = uc.enrich_payload(
        ticker="SVH7",
        signal_type="volume_spike",
        payload={"price_change_pct": -0.21, "signed_delta_qty": -5454},
        quality_score=0.9,
    )
    assert out["llm_analysis"]["trade_bias"] == "NEUTRAL"
    assert out["llm_analysis"]["suggested_action"] == "WAIT_CONFIRMATION"




