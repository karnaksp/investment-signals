"""Regression tests for cross-asset news clustering fix and LLM breaking-news digests."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import httpx

from tinvest_signal_engine.adapters.gemini_analyzer import GeminiLlmAnalyzer
from tinvest_signal_engine.adapters.news_article_fetcher import (
    extract_article_lead_text,
    fetch_breaking_news_article_texts,
)
from tinvest_signal_engine.domain.breaking_news_llm import (
    BreakingNewsDigestResult,
    BreakingNewsLlmContext,
    BreakingNewsSourceExcerpt,
    build_breaking_news_excerpts,
    render_breaking_news_alert_html,
)
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    are_similar_headlines,
    classify_news_item,
    merge_news_clusters,
)
from tinvest_signal_engine.services import shadow_evaluator as se


def test_brent_and_gold_december_headlines_do_not_merge() -> None:
    brent_title = "Цена Brent превысила $92 впервые с 7 декабря"
    gold_title = "Цена золота опустилась ниже $3600 впервые с начала декабря"

    assert are_similar_headlines(brent_title, gold_title) is False
    assert (
        are_similar_headlines(
            brent_title,
            gold_title,
            tickers_a=("BR",),
            tickers_b=("GD",),
        )
        is False
    )


def test_disjoint_tickers_block_merge_while_synonyms_allow() -> None:
    assert (
        are_similar_headlines(
            "Совет директоров рекомендовал дивиденды за третий квартал года",
            "Совет директоров рекомендовал дивиденды за третий квартал 2026",
            tickers_a=("SBER",),
            tickers_b=("GAZP",),
        )
        is False
    )
    assert (
        are_similar_headlines(
            "Нефть Brent превысила 92 доллара на фоне обострения поставок",
            "Котировки Brent превысили 92 доллара на фоне риска поставок",
            tickers_a=("BR",),
            tickers_b=("BM",),
        )
        is True
    )


def test_same_asset_gold_duplicates_merge_and_preserve_all_source_items() -> None:
    now = datetime(2026, 12, 22, 12, 30, tzinfo=UTC)
    c1 = classify_news_item(
        title="Цена золота опустилась ниже $3600 впервые с начала декабря",
        summary="Февральский фьючерс на золото на бирже Comex подешевел на 1%, до $3599,37 за унцию.",
        source="TBank_Pulse_News",
        url="https://www.tbank.ru/invest/social/profile/T_News/d2928359-c78a-4a65-85f1-231f8f17f3d2/",
        published_at=now,
    )
    c2 = classify_news_item(
        title="Биржевая цена золота опустилась ниже 3600 долларов за тройскую унцию",
        summary="К 13:25 мск цена фьючерса снижалась на 0,92% на фоне укрепления доллара.",
        source="TASS",
        url="https://tass.ru/ekonomika/28442297",
        published_at=now + timedelta(minutes=2),
    )

    assert (
        are_similar_headlines(
            c1.title,
            c2.title,
            tickers_a=c1.tickers,
            tickers_b=c2.tickers,
        )
        is True
    )

    merged = merge_news_clusters(c1, c2)
    assert len(merged.source_items) == 2
    assert {item[0] for item in merged.source_items} == {"TBank_Pulse_News", "TASS"}
    assert "3599,37" in merged.source_items[0][2]
    assert "0,92%" in merged.source_items[1][2]

    restored = NewsCluster.from_dict(merged.to_dict())
    assert restored.source_items == merged.source_items

    # Legacy Redis payload without source_items remains readable
    legacy_dict = merged.to_dict()
    legacy_dict.pop("source_items", None)
    legacy = NewsCluster.from_dict(legacy_dict)
    assert legacy.source_items == ()


def test_render_breaking_news_alert_html_with_and_without_digest() -> None:
    now = datetime(2026, 12, 22, 12, 30, tzinfo=UTC)
    cluster = NewsCluster(
        cluster_id="g-1",
        title="Цена золота опустилась ниже $3600",
        summary="Comex -1%.",
        published_at=now,
        category=NewsEventCategory.GLOBAL_METALS,
        sentiment="NEGATIVE",
        impact_score=86,
        tickers=("GD", "PLZL"),
        sources=("TASS", "Prime"),
        url="https://tass.ru/ekonomika/28442297",
        source_urls=(
            ("TASS", "https://tass.ru/ekonomika/28442297"),
            ("Prime", "https://1prime.ru/20261222/tsena-876244729.html"),
        ),
    )
    plain_html = render_breaking_news_alert_html(cluster=cluster, linked_move_note="GDH7 -0.85% за 5 мин")
    assert plain_html.startswith("<b>Цена золота опустилась ниже $3600</b>\n")
    assert "Что важно для рынка:" not in plain_html
    assert "Срочная новость" not in plain_html

    digest = BreakingNewsDigestResult(
        headline_ru="Золото пробило $3600 вниз на Comex",
        bullets_ru=(
            "• Февральский фьючерс на Comex снизился на 1%, до $3599,37 за унцию.",
            "Движение подтвердили ТАСС и Прайм на фоне снижения на 0,92% к 13:25 мск.",
        ),
        market_impact_ru="Давление на фьючерсы GD/GLDRUBF и акции золотодобытчиков PLZL; следить за удержанием $3600.",
        direction_hint="BEARISH",
        model_used="gemini-flash-lite-latest",
        tokens_used=540,
    )
    rich_html = render_breaking_news_alert_html(
        cluster=cluster,
        linked_move_note="GDH7 -0.85% за 5 мин",
        digest=digest,
    )
    assert rich_html.startswith("<b>Золото пробило $3600 вниз на Comex</b>\n")
    assert "• Февральский фьючерс на Comex снизился на 1%, до $3599,37 за унцию." in rich_html
    assert "• • " not in rich_html
    assert "<b>Что важно для рынка:</b> Давление на фьючерсы GD/GLDRUBF" in rich_html
    assert 'href="https://tass.ru/ekonomika/28442297"' in rich_html
    assert 'href="https://1prime.ru/20261222/tsena-876244729.html"' in rich_html
    assert "Срочная новость" not in rich_html


def test_gemini_synthesize_breaking_news_includes_all_merged_sources() -> None:
    captured_payloads: list[dict[str, Any]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        captured_payloads.append(json.loads(request.content.decode("utf-8")))
        body = {
            "candidates": [
                {
                    "content": {
                        "parts": [
                            {
                                "text": json.dumps(
                                    {
                                        "headline_ru": "Золото опустилось ниже $3600",
                                        "bullets_ru": [
                                            "Comex: февральский фьючерс -1% до $3599,37.",
                                            "ТАСС фиксирует снижение на 0,92% к 13:25 мск.",
                                        ],
                                        "market_impact_ru": "Негатив для GD и PLZL на открытии США.",
                                        "direction_hint": "BEARISH",
                                    },
                                    ensure_ascii=False,
                                )
                            }
                        ]
                    }
                }
            ],
            "usageMetadata": {"totalTokenCount": 420},
        }
        return httpx.Response(200, json=body)

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    analyzer = GeminiLlmAnalyzer(api_key="test-key", client=client)
    now = datetime(2026, 12, 22, 12, 30, tzinfo=UTC)
    cluster = NewsCluster(
        cluster_id="g-merged",
        title="Цена золота опустилась ниже $3600",
        summary="Comex -1%",
        published_at=now,
        category=NewsEventCategory.GLOBAL_METALS,
        sentiment="NEGATIVE",
        impact_score=86,
        tickers=("GD", "PLZL"),
        sources=("TASS", "Prime"),
    )
    ctx = BreakingNewsLlmContext(
        cluster=cluster,
        source_excerpts=(
            BreakingNewsSourceExcerpt("TASS", "ТАСС: золото < $3600", "Снижение на 0,92% к 13:25 мск."),
            BreakingNewsSourceExcerpt("Prime", "Прайм: Comex -$36", "Февральский фьючерс упал до $3599,37."),
        ),
        linked_move_note="GDH7 -0.80% за 5 мин",
        market_context_lines=("GDH7: цена 3600.00, 5м -0.80%",),
    )

    result = analyzer.synthesize_breaking_news(ctx)
    client.close()

    assert result is not None
    assert result.tokens_used == 420
    assert result.direction_hint == "BEARISH"
    assert len(result.bullets_ru) == 2
    sent_text = captured_payloads[0]["contents"][0]["parts"][0]["text"]
    assert "[TASS]" in sent_text
    assert "[Prime]" in sent_text
    assert "3599,37" in sent_text
    assert "0,92%" in sent_text


def test_dispatch_breaking_news_uses_llm_digest_and_fails_open_on_budget(monkeypatch: Any) -> None:
    monkeypatch.setenv("GEMINI_API_KEY", "fake-key")
    monkeypatch.setenv("BREAKING_NEWS_LLM_ENABLED", "true")
    monkeypatch.setenv("BREAKING_NEWS_TELEGRAM_BOT_TOKEN", "bn_tok")
    monkeypatch.setenv("BREAKING_NEWS_TELEGRAM_CHAT_ID", "-100123")
    monkeypatch.setenv("BREAKING_NEWS_TELEGRAM_MESSAGE_THREAD_ID", "3477")

    fresh_cluster = NewsCluster(
        cluster_id="bn-llm-1",
        title="ЦБ РФ сохранил ключевую ставку на уровне 21%",
        summary="Регулятор отметил сохранение проинфляционных рисков.",
        published_at=datetime.now(tz=UTC) - timedelta(minutes=10),
        category=NewsEventCategory.CBR_RATE_FX,
        sentiment="NEUTRAL",
        impact_score=92,
        tickers=("IMOEX", "SBER"),
        sources=("CBR", "Interfax"),
        source_urls=(
            ("CBR", "https://www.cbr.ru/press/pr/?file=1"),
            ("Interfax", "https://www.interfax.ru/business/1"),
        ),
        source_items=(
            ("CBR", "ЦБ РФ сохранил ключевую ставку 21%", "Регулятор сохранил жёсткий сигнал на следующее заседание. Подробный текст пресс-релиза содержит детали прогноза инфляции на ближайшие кварталы и оценку динамики кредитования населения и бизнеса в России."),
            ("Interfax", "Интерфакс: ЦБ оставил ставку без изменений", "Опрос аналитиков в основном ожидал сохранения ставки, однако рынок акций внимательно следит за риторикой о возможном дальнейшем шаге."),
        ),
    )

    class _FakeHub:
        def __init__(self, _rc: Any) -> None:
            return None

        def recent_clusters(self, **_kw: Any) -> tuple[NewsCluster, ...]:
            return (fresh_cluster,)

    class _FakeProfileStore:
        def __init__(self, _rc: Any) -> None:
            return None

        def load(self) -> Any:
            from tinvest_signal_engine.domain.trader_profile import TraderProfile

            return TraderProfile()

    sent_payloads: list[dict[str, Any]] = []

    class _FakeHttp:
        def post(self, _url: str, *, json: dict[str, Any]) -> Any:  # noqa: A002
            sent_payloads.append(json)
            return SimpleNamespace(status_code=200)

        def close(self) -> None:
            return None

    recorded: list[tuple[str, int]] = []
    cached_store: dict[str, dict[str, Any]] = {}
    allow_flag = {"ok": True}

    class _FakeBudget:
        def __init__(self, _rc: Any, **_kw: Any) -> None:
            return None

        def get_cached(self, key: str) -> dict[str, Any] | None:
            return cached_store.get(key)

        def allow(self, *, feature: str, estimated_tokens: int = 1200) -> bool:
            del feature, estimated_tokens
            return allow_flag["ok"]

        def record_usage(self, *, feature: str, tokens_used: int) -> None:
            recorded.append((feature, tokens_used))

        def set_cached(self, key: str, value: dict[str, Any]) -> None:
            cached_store[key] = value

    class _FakeAnalyzer:
        def __init__(self, **_kw: Any) -> None:
            return None

        def synthesize_breaking_news(self, ctx: BreakingNewsLlmContext) -> BreakingNewsDigestResult:
            assert len(ctx.source_excerpts) == 2
            return BreakingNewsDigestResult(
                headline_ru="ЦБ сохранил ставку 21% с жёстким сигналом",
                bullets_ru=(
                    "Ставка оставлена на уровне 21%, сигнал остался жёстким.",
                    "Аналитики закладывали паузу, фокус на риторике по кредитованию.",
                ),
                market_impact_ru="Сдержанный негатив для IMOEX и банков, поддержка рубля.",
                direction_hint="MIXED",
                model_used="gemini-flash-lite-latest",
                tokens_used=510,
            )

        def close(self) -> None:
            return None

    class _FakeRedis:
        def get(self, _k: str) -> None:
            return None

        def smembers(self, _k: str) -> set[str]:
            return set()

        def sadd(self, *_args: Any) -> None:
            return None

        def expire(self, *_args: Any) -> None:
            return None

        def incr(self, *_args: Any) -> int:
            return 1

    monkeypatch.setattr(se, "RedisNewsHubStore", _FakeHub)
    monkeypatch.setattr(se, "RedisTraderProfileStore", _FakeProfileStore)
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        _FakeHttp,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.redis_llm_budget.RedisLlmBudgetStore",
        _FakeBudget,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.gemini_analyzer.GeminiLlmAnalyzer",
        _FakeAnalyzer,
    )

    assert se.dispatch_breaking_news_once(_FakeRedis()) == 1
    assert recorded == [("breaking_news", 510)]
    text = sent_payloads[0]["text"]
    assert text.startswith("<b>ЦБ сохранил ставку 21% с жёстким сигналом</b>\n")
    assert "<b>Что важно для рынка:</b> Сдержанный негатив для IMOEX" in text
    assert "Срочная новость" not in text

    # Budget exhausted without cache -> clean deterministic fail-open
    cached_store.clear()
    allow_flag["ok"] = False
    assert se.dispatch_breaking_news_once(_FakeRedis()) == 1
    fallback_text = sent_payloads[1]["text"]
    assert fallback_text.startswith("<b>ЦБ РФ сохранил ключевую ставку на уровне 21%</b>\n")
    assert "Что важно для рынка:" not in fallback_text


def test_fetch_breaking_news_article_texts_allowlist_and_extraction() -> None:
    requested_urls: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        html_body = (
            "<html><head><script>var bad=1;</script></head><body>"
            "<article><p>Котировки золота на бирже Comex снизились на 1% и опустились ниже $3600 за тройскую унцию.</p>"
            "<p>Короткий</p>"
            "<p>Аналитики связывают движение с укреплением доллара и фиксацией прибыли фондами перед закрытием года.</p>"
            "</article></body></html>"
        )
        return httpx.Response(200, text=html_body, headers={"content-type": "text/html; charset=utf-8"})

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    out = fetch_breaking_news_article_texts(
        [
            ("Evil", "http://127.0.0.1:8080/internal"),
            ("Unknown", "https://example.org/news/1"),
            ("TASS", "https://tass.ru/ekonomika/28442297"),
        ],
        client=client,
    )
    client.close()

    assert requested_urls == ["https://tass.ru/ekonomika/28442297"]
    assert "TASS" in out
    assert "Comex" in out["TASS"]
    assert "var bad" not in out["TASS"]
    assert extract_article_lead_text('<meta property="og:description" content="Краткий лид новости про нефть Brent.">') == (
        "Краткий лид новости про нефть Brent."
    )
    assert build_breaking_news_excerpts(
        NewsCluster(
            cluster_id="legacy",
            title="Заголовок",
            summary="Коротко",
            published_at=datetime(2026, 12, 22, 12, 0, tzinfo=UTC),
            category=NewsEventCategory.GENERAL_MARKET,
            sentiment="NEUTRAL",
            impact_score=70,
            tickers=(),
            sources=("TASS",),
        ),
        fetched_texts={"TASS": "Длинный загруженный текст статьи о событии на рынке."},
    )[0].text == "Длинный загруженный текст статьи о событии на рынке."
