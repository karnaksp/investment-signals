"""Tests for smart multi-user, multi-command Trade Desk Copilot context routing."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from tinvest_signal_engine.adapters.gemini_trader import GeminiTraderCopilotAdapter
from tinvest_signal_engine.adapters.market_data_provider import (
    CompositeMarketDataProvider,
)
from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore
from tinvest_signal_engine.adapters.redis_copilot_memory import (
    RedisCopilotMemoryStore,
    StoredChatMessage,
)
from tinvest_signal_engine.adapters.telegram_command_replies import (
    reply_memory_context,
    send_command_reply,
    send_photo_bytes,
    set_outgoing_message_observer,
)
from tinvest_signal_engine.adapters.telegram_command_routing import (
    accepts_command_topic,
)
from tinvest_signal_engine.application.trader_copilot import TraderCopilotUseCase
from tinvest_signal_engine.domain.copilot_intent import (
    CopilotIntentKind,
    classify_copilot_intent,
    extract_ticker_from_text,
    format_matching_bot_commands_context,
)
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
)
from tinvest_signal_engine.domain.trader_copilot import (
    DialogueMessage,
    InternetNewsItem,
    MarketContextSnapshot,
    TraderCopilotResponse,
    TraderDeskQuery,
    format_trader_response_html,
)


class _FakeRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.zsets: dict[str, dict[str, float]] = {}

    def get(self, key: str) -> str | None:
        return self.kv.get(key)

    def set(self, key: str, value: str) -> None:
        self.kv[key] = value

    def setex(self, key: str, _ttl: int, value: str) -> None:
        self.kv[key] = value

    def hset(self, name: str, key: str, value: str) -> None:
        self.hashes.setdefault(name, {})[key] = value

    def hget(self, name: str, key: str) -> str | None:
        return self.hashes.get(name, {}).get(key)

    def hmget(self, name: str, keys: list[str]) -> list[str | None]:
        bucket = self.hashes.get(name, {})
        return [bucket.get(k) for k in keys]

    def hdel(self, name: str, *keys: str) -> None:
        bucket = self.hashes.get(name, {})
        for k in keys:
            bucket.pop(k, None)

    def zadd(self, name: str, mapping: dict[str, float]) -> None:
        bucket = self.zsets.setdefault(name, {})
        bucket.update(mapping)

    def zcard(self, name: str) -> int:
        return len(self.zsets.get(name, {}))

    def zrange(self, name: str, start: int, end: int) -> list[str]:
        items = sorted(self.zsets.get(name, {}).items(), key=lambda x: x[1])
        stop = None if end == -1 else end + 1
        return [k for k, _ in items[start:stop]]

    def zrevrange(self, name: str, start: int, end: int) -> list[str]:
        items = sorted(self.zsets.get(name, {}).items(), key=lambda x: x[1], reverse=True)
        stop = None if end == -1 else end + 1
        return [k for k, _ in items[start:stop]]

    def zrevrangebyscore(
        self,
        name: str,
        max_score: float | str,
        min_score: float | str,
        *,
        start: int = 0,
        num: int | None = None,
    ) -> list[str]:
        hi = float("inf") if max_score == "+inf" else float(max_score)
        lo = float("-inf") if min_score == "-inf" else float(min_score)
        items = [
            (k, s)
            for k, s in self.zsets.get(name, {}).items()
            if lo <= s <= hi
        ]
        items.sort(key=lambda x: x[1], reverse=True)
        keys = [k for k, _ in items[start:]]
        return keys[:num] if num is not None else keys

    def zrem(self, name: str, *keys: str) -> None:
        bucket = self.zsets.get(name, {})
        for k in keys:
            bucket.pop(k, None)

    def zremrangebyrank(self, name: str, start: int, stop: int) -> None:
        items = sorted(self.zsets.get(name, {}).items(), key=lambda x: x[1])
        n = len(items)
        s = max(0, n + start if start < 0 else start)
        e = n + stop if stop < 0 else stop
        for k, _ in items[s : e + 1]:
            self.zsets[name].pop(k, None)

    def expire(self, _name: str, _ttl: int) -> None:
        return None

    def scan_iter(self, match: str = "*", count: int = 100) -> list[str]:
        del count
        prefix = match.rstrip("*")
        return [k for k in self.kv if k.startswith(prefix)]

    def delete(self, *keys: str) -> None:
        for k in keys:
            self.kv.pop(k, None)

    def pipeline(self) -> _FakePipeline:
        return _FakePipeline(self)


class _FakePipeline:
    def __init__(self, redis: _FakeRedis) -> None:
        self._r = redis
        self._ops: list[Any] = []

    def hset(self, name: str, key: str, value: str) -> _FakePipeline:
        self._ops.append(lambda: self._r.hset(name, key, value))
        return self

    def zadd(self, name: str, mapping: dict[str, float]) -> _FakePipeline:
        self._ops.append(lambda: self._r.zadd(name, mapping))
        return self

    def zrem(self, name: str, *keys: str) -> _FakePipeline:
        self._ops.append(lambda: self._r.zrem(name, *keys))
        return self

    def zremrangebyrank(self, name: str, start: int, stop: int) -> _FakePipeline:
        self._ops.append(lambda: self._r.zremrangebyrank(name, start, stop))
        return self

    def hdel(self, name: str, *keys: str) -> _FakePipeline:
        self._ops.append(lambda: self._r.hdel(name, *keys))
        return self

    def expire(self, name: str, ttl: int) -> _FakePipeline:
        self._ops.append(lambda: self._r.expire(name, ttl))
        return self

    def execute(self) -> None:
        for op in self._ops:
            op()
        self._ops.clear()


def test_ticker_extraction_avoids_false_positives() -> None:
    assert extract_ticker_from_text("что такое дивидендный гэп T+1?") is None
    assert extract_ticker_from_text("в т.ч. НДФЛ 13% и т.д.") is None
    assert extract_ticker_from_text("что такое индекс настроения рынка?") is None
    assert extract_ticker_from_text("что такое Критерий Келли kelly 55 2 1?") is None
    assert extract_ticker_from_text("разбери T") == "T"
    assert extract_ticker_from_text("что с Т-Банком?") == "T"
    assert extract_ticker_from_text("что по индексу Мосбиржи?") == "IMOEX"
    assert extract_ticker_from_text("посмотри Самолет") == "SMLT"
    assert extract_ticker_from_text("SRH7") == "SRH7"


def test_intent_classifier_all_six_intents() -> None:
    d_edu = classify_copilot_intent("что такое Критерий Келли kelly 55 2 1 и как работает?")
    assert d_edu.intent_kind == CopilotIntentKind.CONCEPTUAL_EDUCATION
    assert d_edu.target_ticker is None
    assert d_edu.needs_live_market_quote is False
    assert d_edu.needs_portfolio_context is False
    assert d_edu.allow_trade_setup_sections is False
    assert "kelly" in d_edu.matched_commands

    d_help = classify_copilot_intent("какая команда считает НДФЛ и доходность ОФЗ?")
    assert d_help.intent_kind == CopilotIntentKind.BOT_COMMAND_HELP
    assert d_help.target_ticker is None
    assert d_help.needs_command_docs is True
    assert "tax" in d_help.matched_commands
    assert "bond" in d_help.matched_commands

    d_mkt = classify_copilot_intent("что сегодня происходит на рынке MOEX?")
    assert d_mkt.intent_kind == CopilotIntentKind.MARKET_OVERVIEW
    assert d_mkt.target_ticker is None
    assert d_mkt.needs_market_overview is True
    assert d_mkt.needs_live_market_quote is False
    assert d_mkt.allow_trade_setup_sections is False

    d_inst = classify_copilot_intent("разбери SBER")
    assert d_inst.intent_kind == CopilotIntentKind.INSTRUMENT_ANALYSIS
    assert d_inst.target_ticker == "SBER"
    assert d_inst.needs_live_market_quote is True
    assert d_inst.needs_ticker_news is True
    assert d_inst.allow_trade_setup_sections is True

    d_moex_stock = classify_copilot_intent("разбери акции MOEX")
    assert d_moex_stock.intent_kind == CopilotIntentKind.INSTRUMENT_ANALYSIS
    assert d_moex_stock.target_ticker == "MOEX"

    d_port = classify_copilot_intent("что с моим портфелем и риском?")
    assert d_port.intent_kind == CopilotIntentKind.PORTFOLIO_QUESTION
    assert d_port.needs_portfolio_context is True
    assert d_port.allow_trade_setup_sections is False

    # Reply to non-ticker /tax card stays ticker-free even if unrelated history mentions SBER
    d_card = classify_copilot_intent(
        "а если сумма 3 млн?",
        reply_to_text="Расчет НДФЛ",
        reply_meta_command="/tax",
        dialogue_history_texts=("SBER 270.50",),
    )
    assert d_card.intent_kind == CopilotIntentKind.FOLLOWUP_ON_MESSAGE
    assert d_card.target_ticker is None
    assert d_card.needs_command_docs is True
    assert d_card.needs_live_market_quote is False

    # Clarifying follow-up on ticker signal keeps ticker context without inventing setup
    d_clarify = classify_copilot_intent(
        "что за атака, откуда это?",
        reply_to_text="SBER: 270.60, новости об атаке на инфраструктуру",
    )
    assert d_clarify.intent_kind == CopilotIntentKind.FOLLOWUP_ON_MESSAGE
    assert d_clarify.target_ticker == "SBER"
    assert d_clarify.allow_trade_setup_sections is False


def test_bot_command_docs_context_uses_real_commands() -> None:
    docs = format_matching_bot_commands_context("как посчитать усреднение и комиссии?")
    assert "/avg" in docs
    assert "/fee" in docs


def test_redis_copilot_memory_persists_and_isolates_threads() -> None:
    fake_redis = _FakeRedis()
    store1 = RedisCopilotMemoryStore(fake_redis)
    store1.record(
        StoredChatMessage(
            message_id=10,
            chat_id="-1001",
            user_id=1,
            user_name="Alice",
            is_bot=False,
            reply_to_id=None,
            command="/tax",
            ticker=None,
            text="/tax 2500000",
        )
    )
    store1.record(
        StoredChatMessage(
            message_id=11,
            chat_id="-1001",
            user_id=None,
            user_name="Деск",
            is_bot=True,
            reply_to_id=10,
            command="/tax",
            ticker=None,
            text="<b>НДФЛ:</b> 13% до 2.4 млн, 15% свыше",
            card_summary="Карточка НДФЛ: 2 500 000 ₽",
        )
    )
    # Unrelated message by Bob in same chat
    store1.record(
        StoredChatMessage(
            message_id=12,
            chat_id="-1001",
            user_id=2,
            user_name="Bob",
            is_bot=False,
            reply_to_id=None,
            command="/chart",
            ticker="GAZP",
            text="/chart GAZP",
        )
    )

    # Simulate container restart with a brand new store instance backed by same Redis
    store2 = RedisCopilotMemoryStore(fake_redis)
    chain = store2.build_reply_chain("-1001", 11)
    assert [m.message_id for m in chain] == [10, 11]
    assert chain[1].command == "/tax"
    assert chain[1].card_summary == "Карточка НДФЛ: 2 500 000 ₽"
    assert all("GAZP" not in m.text for m in chain)


def test_outgoing_observer_captures_send_command_and_send_photo() -> None:
    events: list[dict[str, Any]] = []
    set_outgoing_message_observer(events.append)

    def _handler(request: httpx.Request) -> httpx.Response:
        msg_id = 501 if "sendPhoto" in str(request.url) else 502
        return httpx.Response(200, json={"ok": True, "result": {"message_id": msg_id}})

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    try:
        with reply_memory_context(command="/pivot", ticker="SBER", card_summary="Pivot 270.1"):
            send_photo_bytes(
                client,
                "TEST_TOKEN",
                chat_id=-1001,
                png_bytes=b"\x89PNG",
                caption="<b>Пивот SBER</b>",
                reply_to_message_id=42,
            )
            send_command_reply(
                client,
                "https://api.telegram.org/botTEST_TOKEN/sendMessage",
                {
                    "chat_id": -1001,
                    "text": "<b>Готово</b>",
                    "parse_mode": "HTML",
                    "reply_to_message_id": 43,
                },
            )
    finally:
        set_outgoing_message_observer(None)
        client.close()

    assert len(events) == 2
    assert events[0]["message_id"] == 501
    assert events[0]["is_photo"] is True
    assert events[0]["command"] == "/pivot"
    assert events[0]["ticker"] == "SBER"
    assert events[1]["message_id"] == 502
    assert events[1]["is_photo"] is False


def test_accepts_command_topic_allows_cross_topic_mentions() -> None:
    # Regular chatter in Моментумы (3476) is ignored
    assert (
        accepts_command_topic(
            chat_id=-1004267529507,
            chat_type="supergroup",
            thread_id=3476,
            configured_chat_id="-1004267529507",
            command_thread_id=3478,
            is_reply_to_bot=False,
            is_mention=False,
        )
        is False
    )
    # Explicit @ost_ap_bot mention in Моментумы (3476) is accepted
    assert (
        accepts_command_topic(
            chat_id=-1004267529507,
            chat_type="supergroup",
            thread_id=3476,
            configured_chat_id="-1004267529507",
            command_thread_id=3478,
            is_reply_to_bot=False,
            is_mention=True,
        )
        is True
    )


def test_use_case_gates_portfolio_and_merges_fresh_news() -> None:
    captured_queries: list[TraderDeskQuery] = []
    captured_news: list[tuple[InternetNewsItem, ...]] = []

    class _FakeLlm:
        def consult_trader(
            self,
            query: TraderDeskQuery,
            *,
            market_context: MarketContextSnapshot | None = None,
            news_items: Any = (),
        ) -> TraderCopilotResponse:
            del market_context
            captured_queries.append(query)
            captured_news.append(tuple(news_items))
            return TraderCopilotResponse(
                ticker=query.ticker,
                market_stance="NEUTRAL",
                thesis_title="Тест",
                microstructure_analysis="",
                news_drivers_analysis="",
                direct_answer="OK",
            )

    class _FakeMarketData:
        def get_market_snapshot(self, ticker: str) -> MarketContextSnapshot:
            return MarketContextSnapshot(ticker=ticker, last_price=270.5, change_pct=1.2)

        def get_recent_signals(self, _ticker: str, *, limit: int = 5) -> tuple[str, ...]:
            del limit
            return ()

        def get_market_overview(self) -> str:
            return "Ширина TQBR: рост 25 · падение 10"

        def get_ticker_news(
            self, _ticker: str, *, max_age_hours: float = 72.0, limit: int = 4
        ) -> tuple[InternetNewsItem, ...]:
            del max_age_hours, limit
            return (
                InternetNewsItem(title="Сбербанк отчитался за месяц", source="Interfax"),
            )

        def get_top_market_news(
            self, *, max_age_hours: float = 48.0, limit: int = 5
        ) -> tuple[InternetNewsItem, ...]:
            del max_age_hours, limit
            return (
                InternetNewsItem(title="ЦБ сохранил ключевую ставку", source="CBR"),
            )

    class _FakeWebSearch:
        def search_news(self, _query: str, *, limit: int = 6) -> tuple[InternetNewsItem, ...]:
            del limit
            return (
                InternetNewsItem(title="Сбербанк отчитался за месяц", source="Google"),
                InternetNewsItem(title="Сбербанк обновил прогноз", source="TASS"),
            )

    uc = TraderCopilotUseCase(
        llm=_FakeLlm(),
        market_data=_FakeMarketData(),
        news_search=_FakeWebSearch(),
    )

    # 1. User B asks conceptual question: desk_context must NOT leak!
    resp1, ctx1 = uc.answer_query(
        TraderDeskQuery(
            query_text="что такое ATR?",
            user_id=2,
            user_name="Bob",
            desk_context="Открытая позиция: LONG SBER 270",
        )
    )
    assert ctx1 is None
    assert captured_queries[-1].desk_context is None
    assert captured_queries[-1].intent_kind == CopilotIntentKind.CONCEPTUAL_EDUCATION.value
    assert "/atr" in (captured_queries[-1].command_docs_context or "")
    assert resp1.ticker is None

    # 2. User A asks about portfolio: desk_context IS attached
    uc.answer_query(
        TraderDeskQuery(
            query_text="что с моим портфелем?",
            user_id=1,
            user_name="Alice",
            desk_context="Открытая позиция: LONG SBER 270",
        )
    )
    assert captured_queries[-1].desk_context == "Открытая позиция: LONG SBER 270"
    assert captured_queries[-1].market_overview_summary == "Ширина TQBR: рост 25 · падение 10"

    # 3. Ticker query merges local RU NewsHub + Google News with dedupe
    uc.answer_query(TraderDeskQuery(query_text="разбери SBER", user_id=2, user_name="Bob"))
    assert captured_queries[-1].desk_context is None
    assert [n.title for n in captured_news[-1]] == [
        "Сбербанк отчитался за месяц",
        "Сбербанк обновил прогноз",
    ]

    # 4. Defense-in-depth formatter omits price header when response.ticker is None
    html_out = format_trader_response_html(
        TraderCopilotResponse(
            ticker=None,
            market_stance="NEUTRAL",
            thesis_title="Ответ",
            microstructure_analysis="",
            news_drivers_analysis="",
            direct_answer="Теоретический ответ",
        ),
        market_context=MarketContextSnapshot(ticker="SBER", last_price=270.5),
    )
    assert "SBER" not in html_out


def test_market_data_provider_enriches_levels_pivots_and_fresh_news() -> None:
    fake_redis = _FakeRedis()
    fake_redis.set(
        "market:moex:prices",
        json.dumps(
            {
                "SBER_TQBR": {"last": 272.0, "change_pct": 1.5, "change_5m_pct": 0.4},
                "GAZP_TQBR": {"last": 130.0, "change_pct": -0.8, "change_5m_pct": -0.1},
            }
        ),
    )
    fake_redis.set(
        "market:moex:levels",
        json.dumps(
            {
                "SBER_TQBR": {"pdh": 274.0, "pdl": 266.0, "prev_close": 268.0},
            }
        ),
    )
    hub = RedisNewsHubStore(fake_redis)
    now = datetime.now(tz=UTC)
    hub.upsert_cluster(
        NewsCluster(
            cluster_id="fresh1",
            title="Сбербанк сообщил о росте прибыли",
            summary="Чистая прибыль выросла",
            url="https://example.com/1",
            sources=("Interfax",),
            published_at=now - timedelta(hours=3),
            tickers=("SBER",),
            category=NewsEventCategory.EARNINGS_RSBU_IFRS,
            impact_score=40,
            sentiment="POSITIVE",
        )
    )
    hub.upsert_cluster(
        NewsCluster(
            cluster_id="stale1",
            title="Старая новость о Сбербанке",
            summary="Не должна попадать",
            url="https://example.com/2",
            sources=("Finam",),
            published_at=now - timedelta(hours=100),
            tickers=("SBER",),
            category=NewsEventCategory.EARNINGS_RSBU_IFRS,
            impact_score=40,
            sentiment="NEGATIVE",
        )
    )

    provider = CompositeMarketDataProvider(
        clickhouse_url="http://127.0.0.1:9",
        postgres_host="127.0.0.1",
        redis_client=fake_redis,
        timeout_seconds=0.2,
    )
    snap = provider.get_market_snapshot("SBER")
    assert snap is not None
    assert snap.last_price == 272.0
    assert snap.change_pct == 1.5
    assert snap.pdh == 274.0
    assert snap.pdl == 266.0
    assert snap.pivot_summary is not None
    assert "Pivot" in snap.pivot_summary

    overview = provider.get_market_overview()
    assert overview is not None
    assert "Ширина TQBR" in overview
    assert "SBER" in overview

    t_news = provider.get_ticker_news("SBER", max_age_hours=72.0)
    assert len(t_news) == 1
    assert t_news[0].title == "Сбербанк сообщил о росте прибыли"


def test_gemini_adapter_sanitizes_non_setup_intents_and_injects_command_docs() -> None:
    seen_prompts: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        seen_prompts.append(body["contents"][0]["parts"][0]["text"])
        return httpx.Response(
            200,
            json={
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {
                                    "text": json.dumps(
                                        {
                                            "direct_answer": "Ответ по делу.",
                                            "market_stance": "BULLISH",
                                            "thesis_title": "Тест",
                                            "microstructure_analysis": "Лишний стакан",
                                            "news_drivers_analysis": "Лишние драйверы",
                                            "key_levels": ["268.00"],
                                            "actionable_setup": "Шорт SBER",
                                            "risk_factors": ["Риск"],
                                            "news_catalysts": ["Старая новость"],
                                        },
                                        ensure_ascii=False,
                                    )
                                }
                            ]
                        }
                    }
                ],
                "usageMetadata": {"totalTokenCount": 123},
            },
        )

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    adapter = GeminiTraderCopilotAdapter(api_key="DUMMY", client=client)
    try:
        resp = adapter.consult_trader(
            TraderDeskQuery(
                query_text="какая команда считает НДФЛ?",
                command_docs_context="Команды бота:\n• /tax — Калькулятор НДФЛ",
                intent_kind=CopilotIntentKind.BOT_COMMAND_HELP.value,
                allow_trade_setup_sections=False,
                dialogue_history=(DialogueMessage(role="user", text="Привет", user_name="Alice"),),
            )
        )
    finally:
        adapter.close()

    assert "ДОКУМЕНТАЦИЯ КОМАНД И СЛОВАРЯ БОТА" in seen_prompts[0]
    assert "/tax" in seen_prompts[0]
    assert "ВРЕМЯ И СТАТУС БИРЖИ (MOEX)" not in seen_prompts[0]
    assert resp.ticker is None
    assert resp.actionable_setup == ""
    assert resp.key_levels == ()
    assert resp.risk_factors == ()
    assert resp.news_catalysts == ()
    assert resp.microstructure_analysis == ""
    assert resp.news_drivers_analysis == ""


def test_connect_copilot_redis_reads_redis_url_file(tmp_path: Any, monkeypatch: Any) -> None:
    import sys
    from types import SimpleNamespace

    from tinvest_signal_engine.adapters.redis_copilot_memory import (
        connect_copilot_redis,
    )

    url_file = tmp_path / "redis-url"
    url_file.write_text("redis://:secret@redis:6379/0\n", encoding="utf-8")
    monkeypatch.delenv("REDIS_URL", raising=False)
    monkeypatch.setenv("REDIS_URL_FILE", str(url_file))

    seen: dict[str, Any] = {}

    class _FakeRedisClient:
        def ping(self) -> bool:
            return True

    def _from_url(url: str, **kwargs: Any) -> _FakeRedisClient:
        seen["url"] = url
        seen["kwargs"] = kwargs
        return _FakeRedisClient()

    fake_redis_mod = SimpleNamespace(Redis=SimpleNamespace(from_url=_from_url))
    monkeypatch.setitem(sys.modules, "redis", fake_redis_mod)

    client = connect_copilot_redis(timeout_seconds=0.5)
    assert client is not None
    assert seen["url"] == "redis://:secret@redis:6379/0"
    assert seen["kwargs"]["decode_responses"] is True


def test_gemini_adapter_frames_followup_card_strictly() -> None:
    seen_prompts: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        seen_prompts.append(body["contents"][0]["parts"][0]["text"])
        return httpx.Response(
            200,
            json={
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {
                                    "text": json.dumps(
                                        {
                                            "direct_answer": "НДФЛ для 3 000 000 ₽ составит 402 000 ₽.",
                                            "market_stance": "NEUTRAL",
                                            "thesis_title": "Расчёт НДФЛ",
                                        },
                                        ensure_ascii=False,
                                    )
                                }
                            ]
                        }
                    }
                ],
                "usageMetadata": {"totalTokenCount": 90},
            },
        )

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    adapter = GeminiTraderCopilotAdapter(api_key="DUMMY", client=client)
    try:
        adapter.consult_trader(
            TraderDeskQuery(
                query_text="а если сумма 3 млн?",
                reply_meta_command="/tax",
                reply_rich_context="Карточка /tax: база 2 500 000 ₽, налог 327 000 ₽",
                intent_kind=CopilotIntentKind.FOLLOWUP_ON_MESSAGE.value,
                allow_trade_setup_sections=False,
            )
        )
    finally:
        adapter.close()

    assert "КОНТЕКСТ КАРТОЧКИ / СООБЩЕНИЯ" in seen_prompts[0]
    assert "Продолжи расчёт или поясни ответ строго в этом контексте" in seen_prompts[0]

