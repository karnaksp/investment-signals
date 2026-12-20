"""Regression tests: cross-topic bot replies, strict 72h news freshness & MOEX weekend context."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from types import SimpleNamespace
from typing import Any

from tinvest_signal_engine.adapters.gemini_trader import (
    GeminiTraderCopilotAdapter,
    _build_moex_time_and_session_section,
)
from tinvest_signal_engine.adapters.internet_news_search import (
    GoogleNewsRssSearchAdapter,
    _parse_fresh_pub_date,
)
from tinvest_signal_engine.adapters.news_hub import (
    MultiSourceNewsPoller,
    RedisNewsHubStore,
)
from tinvest_signal_engine.adapters.telegram_command_routing import (
    accepts_command_topic,
)
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
)
from tinvest_signal_engine.domain.trader_copilot import (
    InternetNewsItem,
    MarketContextSnapshot,
    TraderDeskQuery,
)


def test_reply_to_bot_is_accepted_in_any_topic() -> None:
    assert (
        accepts_command_topic(
            chat_id=-1001,
            chat_type="supergroup",
            thread_id=999,
            configured_chat_id="-1001",
            command_thread_id=3478,
            is_reply_to_bot=True,
        )
        is True
    )
    assert (
        accepts_command_topic(
            chat_id=-1001,
            chat_type="supergroup",
            thread_id=999,
            configured_chat_id="-1001",
            command_thread_id=3478,
            is_reply_to_bot=False,
        )
        is False
    )


def test_google_news_strictly_rejects_stale_undated_and_appends_when_3d() -> None:
    now = datetime(2026, 12, 20, 8, 30, tzinfo=UTC)
    assert _parse_fresh_pub_date("", now=now, max_age_hours=72.0) is None
    assert _parse_fresh_pub_date("not-a-date", now=now, max_age_hours=72.0) is None
    assert _parse_fresh_pub_date(format_datetime(now + timedelta(hours=3)), now=now, max_age_hours=72.0) is None
    assert _parse_fresh_pub_date(format_datetime(now - timedelta(days=14)), now=now, max_age_hours=72.0) is None

    pub_old = format_datetime(now - timedelta(days=14))
    pub_mid = format_datetime(now - timedelta(hours=30))
    pub_new = format_datetime(now - timedelta(hours=2))
    xml = (
        f'<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel>'
        f"<item><title>Атака на инфраструктуру Сбера - РБК</title><pubDate>{pub_old}</pubDate></item>"
        f"<item><title>Новость без даты - ТАСС</title></item>"
        f"<item><title>Средняя новость Сбера - Интерфакс</title><pubDate>{pub_mid}</pubDate></item>"
        f"<item><title>Свежая новость Сбера - Прайм</title><pubDate>{pub_new}</pubDate></item>"
        f"</channel></rss>"
    ).encode()

    captured_urls: list[str] = []

    class _FakeHttp:
        def get(self, url: str) -> Any:
            captured_urls.append(url)
            return SimpleNamespace(status_code=200, content=b"<rss><channel></channel></rss>")

        def close(self) -> None:
            return None

    adapter = GoogleNewsRssSearchAdapter(client=_FakeHttp())  # type: ignore[arg-type]
    items = adapter._parse_rss_items(xml, limit=4, now=now)  # noqa: SLF001
    assert len(items) == 2
    assert items[0].title == "Свежая новость Сбера"
    assert items[1].title == "Средняя новость Сбера"
    assert "МСК" in items[0].published_at
    assert "20.12.2026" in items[0].published_at

    adapter.search_news("Сбербанк акции")
    assert captured_urls
    assert "when%3A3d" in captured_urls[0]


def test_news_hub_rejects_stale_and_undated_rss_and_filters_cached_clusters() -> None:
    now = datetime(2026, 12, 20, 8, 30, tzinfo=UTC)
    pub_old = format_datetime(now - timedelta(days=11))
    pub_new = format_datetime(now - timedelta(hours=3))
    xml = (
        f'<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel>'
        f"<item><title>Старая новость ЦБ о ставке</title><pubDate>{pub_old}</pubDate></item>"
        f"<item><title>Новость Сбербанк без даты</title></item>"
        f"<item><title>Сбербанк объявил дивиденды сегодня</title><pubDate>{pub_new}</pubDate></item>"
        f"</channel></rss>"
    ).encode()

    poller = MultiSourceNewsPoller(store=SimpleNamespace())  # type: ignore[arg-type]
    clusters = poller._parse_feed("Prime", xml, now=now)  # noqa: SLF001
    assert len(clusters) == 1
    assert "сегодня" in clusters[0].title

    stale_cluster = NewsCluster(
        cluster_id="old-1",
        title="Старый отчёт ЦБ",
        summary="",
        published_at=datetime.now(tz=UTC) - timedelta(days=11),
        category=NewsEventCategory.CBR_RATE_FX,
        sentiment="NEUTRAL",
        impact_score=90,
        tickers=("IMOEX",),
        sources=("CBR",),
    )
    fresh_cluster = NewsCluster(
        cluster_id="new-1",
        title="Свежая новость Сбербанка",
        summary="",
        published_at=datetime.now(tz=UTC) - timedelta(hours=2),
        category=NewsEventCategory.DIVIDENDS,
        sentiment="POSITIVE",
        impact_score=85,
        tickers=("SBER",),
        sources=("Prime",),
    )

    class _FakeRedis:
        def zrevrange(self, *_args: Any, **_kwargs: Any) -> list[str]:
            return ["old-1", "new-1"]

        def hmget(self, _key: str, _ids: list[str]) -> list[str]:
            return [
                json.dumps(stale_cluster.to_dict(), ensure_ascii=False),
                json.dumps(fresh_cluster.to_dict(), ensure_ascii=False),
            ]

    store = RedisNewsHubStore(_FakeRedis())
    recent = store.recent_clusters(limit=10, min_impact=0)
    assert [c.cluster_id for c in recent] == ["new-1"]


def test_moex_session_section_marks_weekend_closed_and_weekend_thin() -> None:
    # Sunday 08:00 MSK = 05:00 UTC (closed)
    sun_closed = _build_moex_time_and_session_section(datetime(2026, 12, 20, 5, 0, tzinfo=UTC))
    assert "Воскресенье" in sun_closed
    assert "закрыты" in sun_closed.lower()
    assert "исторические данные" in sun_closed.lower()

    # Sunday 11:00 MSK = 08:00 UTC (weekend thin session)
    sun_thin = _build_moex_time_and_session_section(datetime(2026, 12, 20, 8, 0, tzinfo=UTC))
    assert "Воскресенье" in sun_thin
    assert "выходная сессия" in sun_thin.lower()
    assert "IMOEX" in sun_thin
    assert "FORTS" in sun_thin


def test_gemini_trader_prompt_includes_session_tick_and_news_dates() -> None:
    captured: dict[str, Any] = {}

    class _FakeGeminiClient:
        def post(self, _url: str, *, json: dict[str, Any], headers: dict[str, str]) -> Any:  # noqa: A002
            captured["json"] = json
            captured["headers"] = headers
            payload = {
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {
                                    "text": (
                                        '{"direct_answer": "Свежих атак нет.", '
                                        '"market_stance": "NEUTRAL", '
                                        '"thesis_title": "Выходной"}'
                                    )
                                }
                            ]
                        }
                    }
                ]
            }
            return SimpleNamespace(status_code=200, json=lambda: payload, text="")

        def close(self) -> None:
            return None

    adapter = GeminiTraderCopilotAdapter(api_key="test-key", client=_FakeGeminiClient())  # type: ignore[arg-type]
    query = TraderDeskQuery(
        query_text="Что за атака",
        ticker="SBER",
        created_at=datetime(2026, 12, 20, 6, 7, tzinfo=UTC),  # Sunday 09:07 MSK
    )
    ctx = MarketContextSnapshot(
        ticker="SBER",
        last_price=270.60,
        last_tick_at=datetime(2026, 12, 19, 15, 30, tzinfo=UTC),
    )
    news = (
        InternetNewsItem(
            title="Сбербанк обновил тарифы",
            source="Прайм",
            summary="Изменения с понедельника",
            published_at="19.12.2026 14:15 МСК",
        ),
    )
    adapter.consult_trader(query, market_context=ctx, news_items=news)

    sys_text = captured["json"]["systemInstruction"]["parts"][0]["text"]
    user_text = captured["json"]["contents"][0]["parts"][0]["text"]
    assert "72 часов" in sys_text
    assert "ВРЕМЯ И СТАТУС БИРЖИ (MOEX)" in user_text
    assert "Воскресенье" in user_text
    assert "Время последней котировки: 19.12.2026 18:30 МСК" in user_text
    assert "[дата: 19.12.2026 14:15 МСК]" in user_text
