"""Unit tests for Copilot macro/commodity news routing and live web fact-checking."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from email.utils import format_datetime
from unittest.mock import MagicMock

from tinvest_signal_engine.adapters.gemini_trader import GeminiTraderCopilotAdapter
from tinvest_signal_engine.adapters.internet_news_search import GoogleNewsRssSearchAdapter
from tinvest_signal_engine.adapters.news_hub import _ticker_asset_family_match
from tinvest_signal_engine.application.trader_copilot import TraderCopilotUseCase
from tinvest_signal_engine.domain.copilot_intent import (
    build_copilot_news_search_query,
    extract_user_factcheck_query,
    is_global_macro_or_commodity_ticker,
    needs_live_web_factcheck,
)
from tinvest_signal_engine.domain.trader_copilot import (
    InternetNewsItem,
    MarketContextSnapshot,
    TraderCopilotResponse,
    TraderDeskQuery,
)


def test_build_copilot_news_search_query_for_commodities_and_equities() -> None:
    assert build_copilot_news_search_query("SVH7", "SILV") == "Серебро XAG цена ФРС"
    assert build_copilot_news_search_query("GDH7", "GOLD") == "Золото XAU цена ФРС"
    assert build_copilot_news_search_query("BRG7", "BR") == "Нефть Brent ОПЕК цены"
    assert build_copilot_news_search_query("NGF7", "NG") == "Природный газ Henry Hub цены"
    assert "акции котировки новости МосБиржа" not in build_copilot_news_search_query("SVH7", "SILV")
    assert build_copilot_news_search_query("SBER", "SBER") == "Сбербанк акции котировки новости МосБиржа"
    assert is_global_macro_or_commodity_ticker("SVH7", "SILV") is True
    assert is_global_macro_or_commodity_ticker("SBER", "SBER") is False


def test_extract_user_factcheck_query_and_needs_live_web_factcheck() -> None:
    q1 = extract_user_factcheck_query("Как это нет, сегодня же публикация минуток фрс")
    assert q1 is not None
    assert "минуток" in q1.lower()
    assert "фрс" in q1.lower()
    assert needs_live_web_factcheck("Как это нет, сегодня же публикация минуток фрс") is True

    q2 = extract_user_factcheck_query(
        "А точно нет минуток?",
        reply_to_text="Сегодня публикаций протоколов FOMC нет.",
    )
    assert q2 is not None
    assert "fomc" in q2.lower()

    q3 = extract_user_factcheck_query(
        "Ало в интернете проверь\n\nhttps://ru.investing.com/economic-calendar/fomc-meeting-minutes-108",
    )
    assert q3 is not None
    assert "fomc" in q3.lower()
    assert "minutes" in q3.lower()
    assert "108" not in q3
    assert "economic" not in q3.lower()

    assert extract_user_factcheck_query("Что думаешь по SBER?") is None
    assert needs_live_web_factcheck("Что думаешь по SBER?") is False


def test_news_hub_asset_family_match_silv_and_global_macro() -> None:
    # SILV must NOT misroute to USD/RUB (SI prefix); must match silver & FOMC macro.
    assert _ticker_asset_family_match("SILV", "Курс доллара и ЦБ РФ", "", "CBR_RATE_FX") is False
    assert _ticker_asset_family_match("SILV", "Silver tumbles 3% ahead of Fed", "", "") is True
    assert _ticker_asset_family_match("SILV", "US Equity Futures Rise as Traders Await Fed December Minutes", "", "") is True
    assert _ticker_asset_family_match("SVH7", "Публикация протоколов FOMC сегодня вечером", "", "") is True
    assert _ticker_asset_family_match("GDH7", "FOMC minutes due today", "", "") is True


def test_google_news_rss_adapter_en_fallback_when_ru_empty() -> None:
    now_rfc = format_datetime(datetime.now(tz=UTC))
    empty_rss = b"<rss><channel></channel></rss>"
    en_rss = (
        f"<rss><channel><item>"
        f"<title>Traders Await FOMC December Minutes - Reuters</title>"
        f"<link>https://example.com/fomc</link>"
        f"<pubDate>{now_rfc}</pubDate>"
        f"<description>Minutes due at 2pm ET.</description>"
        f"</item></channel></rss>"
    ).encode("utf-8")

    resp_ru = MagicMock(status_code=200, content=empty_rss)
    resp_en = MagicMock(status_code=200, content=en_rss)
    client = MagicMock()
    client.get.side_effect = [resp_ru, resp_en]

    adapter = GoogleNewsRssSearchAdapter(client=client)
    items = adapter.search_news("fomc meeting minutes", limit=4)
    assert len(items) == 1
    assert "FOMC" in items[0].title
    assert items[0].source == "Reuters"
    assert client.get.call_count == 2
    assert "hl=ru" in client.get.call_args_list[0].args[0]
    assert "hl=en-US" in client.get.call_args_list[1].args[0]


def test_use_case_merges_factcheck_macro_and_commodity_news_for_svh7() -> None:
    captured: dict[str, object] = {}

    class FakeLlm:
        def consult_trader(self, query, *, market_context=None, news_items=()):
            captured["news_items"] = news_items
            captured["query"] = query
            return TraderCopilotResponse(
                ticker=query.ticker,
                market_stance="CAUTIOUS",
                thesis_title="Серебро перед FOMC",
                microstructure_analysis="",
                news_drivers_analysis="",
                direct_answer="ok",
                model_used="test",
            )

    class FakeMarket:
        def get_market_snapshot(self, ticker):
            return MarketContextSnapshot(ticker=ticker, last_price=41.87)

        def get_recent_signals(self, ticker, *, limit=5):
            return ()

        def get_ticker_news(self, ticker, *, max_age_hours=72.0, limit=4):
            if ticker == "SVH7":
                return (
                    InternetNewsItem(title="Серебро на MOEX под давлением", source="NewsHub"),
                )
            return ()

        def get_top_market_news(self, *, max_age_hours=48.0, limit=5):
            return (
                InternetNewsItem(
                    title="US Equity Futures Rise Pre-Bell as Traders Await Fed December Minutes",
                    source="Yahoo",
                ),
                InternetNewsItem(title="Погода в Москве", source="Other"),
            )

    search_calls: list[str] = []

    class FakeSearch:
        def search_news(self, query, *, limit=6):
            search_calls.append(query)
            if "fomc" in query.lower() or "фрс" in query.lower():
                return (
                    InternetNewsItem(title="FOMC Minutes release today", source="Investing"),
                )
            return ()

    uc = TraderCopilotUseCase(
        llm=FakeLlm(),
        market_data=FakeMarket(),
        news_search=FakeSearch(),
    )
    query = TraderDeskQuery(
        query_text="Как это нет, сегодня же публикация минуток фрс",
        ticker="SVH7",
        reply_to_text="SVH7: $41.87 (-0.37%)",
    )
    uc.answer_query(query)
    assert any("Серебро XAG цена ФРС" == q for q in search_calls)
    assert any("минуток" in q.lower() and "фрс" in q.lower() for q in search_calls)
    titles = [item.title for item in captured["news_items"]]  # type: ignore[index]
    assert any("Fed December Minutes" in t for t in titles)
    assert any("Серебро на MOEX" in t for t in titles)
    assert all("Погода в Москве" not in t for t in titles)


def test_gemini_trader_web_grounding_and_honest_rules() -> None:
    grounding_resp = MagicMock(status_code=200)
    grounding_resp.json.return_value = {
        "candidates": [
            {
                "content": {
                    "parts": [{"text": "Протоколы FOMC выходят сегодня, 30 декабря, в 22:00 МСК."}]
                },
                "groundingMetadata": {
                    "groundingChunks": [
                        {"web": {"title": "investing.com", "uri": "https://ru.investing.com/economic-calendar/fomc-meeting-minutes-108"}}
                    ]
                },
            }
        ]
    }
    main_resp = MagicMock(status_code=200)
    main_resp.json.return_value = {
        "usageMetadata": {"totalTokenCount": 120},
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "text": json.dumps(
                                {
                                    "direct_answer": "Да, протоколы FOMC публикуются сегодня.",
                                    "market_stance": "CAUTIOUS",
                                    "thesis_title": "Протоколы FOMC сегодня",
                                },
                                ensure_ascii=False,
                            )
                        }
                    ]
                }
            }
        ],
    }

    # 1. With enable_web_grounding=True -> 2 requests, grounding tool + injected block
    client_g = MagicMock()
    client_g.post.side_effect = [grounding_resp, main_resp]
    adapter_g = GeminiTraderCopilotAdapter(
        api_key="DUMMY",
        client=client_g,
        enable_web_grounding=True,
    )
    q = TraderDeskQuery(
        query_text="Как это нет, сегодня же публикация минуток фрс",
        ticker="SVH7",
        created_at=datetime(2026, 12, 30, 11, 21, tzinfo=UTC),
    )
    res_g = adapter_g.consult_trader(q, market_context=MarketContextSnapshot(ticker="SVH7", last_price=41.87))
    assert res_g.direct_answer.startswith("Да,")
    assert client_g.post.call_count == 2
    first_payload = client_g.post.call_args_list[0].kwargs["json"]
    second_payload = client_g.post.call_args_list[1].kwargs["json"]
    assert first_payload["tools"] == [{"google_search": {}}]
    assert first_payload["generationConfig"]["maxOutputTokens"] >= 1024
    user_prompt = second_payload["contents"][0]["parts"][0]["text"]
    sys_prompt = second_payload["systemInstruction"]["parts"][0]["text"]
    assert "ПРОВЕРКА В ИНТЕРНЕТЕ (GOOGLE SEARCH, АКТУАЛЬНО НА СЕГОДНЯ):" in user_prompt
    assert "Протоколы FOMC выходят сегодня" in user_prompt
    assert "investing.com" in user_prompt
    assert "про мошенников в прошлом сообщении я ошибся" not in sys_prompt
    assert "КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО утверждать, что 'сегодня этого события нет'" in sys_prompt

    # 2. Default mocked client -> enable_web_grounding defaults False (1 request only)
    client_m = MagicMock()
    client_m.post.return_value = main_resp
    adapter_m = GeminiTraderCopilotAdapter(api_key="DUMMY", client=client_m)
    adapter_m.consult_trader(q, market_context=MarketContextSnapshot(ticker="SVH7", last_price=41.87))
    assert client_m.post.call_count == 1
