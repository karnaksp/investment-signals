"""Regression tests: prevent unrelated ticker & setup bleed into general /ask questions."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.adapters.gemini_trader import (
    GeminiTraderCopilotAdapter,
    _needs_market_context,
)
from tinvest_signal_engine.application.trader_copilot import (
    InternetNewsSearchPort,
    MarketDataProviderPort,
    TraderCopilotUseCase,
    TraderLlmPort,
)
from tinvest_signal_engine.domain.trader_copilot import (
    InternetNewsItem,
    MarketContextSnapshot,
    TraderCopilotResponse,
    TraderDeskQuery,
    format_trader_response_html,
)
from tinvest_signal_engine.services.trader_copilot_service import (
    _build_dialogue_chain,
    _record_message,
)

if TYPE_CHECKING:
    from collections.abc import Sequence


def test_standalone_query_does_not_inherit_unrelated_chat_history() -> None:
    chat_id = 777001
    _record_message(
        msg_id=101,
        chat_id=chat_id,
        text="SBER: 270.49 ₽ — сигнал по Сберу",
        user_name="Деск",
        is_bot=True,
        reply_to_id=None,
    )
    _record_message(
        msg_id=102,
        chat_id=chat_id,
        text="/ask что такое Критерий Келли kelly 55 2 1",
        user_name="DS",
        is_bot=False,
        reply_to_id=None,
    )
    assert _build_dialogue_chain(chat_id=chat_id, current_msg_id=102, reply_to_dict=None) == ()

    # Explicit reply still preserves the reply chain
    _record_message(
        msg_id=103,
        chat_id=chat_id,
        text="А какие уровни по нему?",
        user_name="DS",
        is_bot=False,
        reply_to_id=101,
    )
    chain = _build_dialogue_chain(chat_id=chat_id, current_msg_id=103, reply_to_dict=None)
    assert len(chain) == 1
    assert "SBER" in chain[0].text


def test_use_case_ignores_desk_context_when_resolving_ticker() -> None:
    market_calls: list[str] = []
    news_calls: list[str] = []

    class _MockMarket(MarketDataProviderPort):
        def get_market_snapshot(self, ticker: str) -> MarketContextSnapshot | None:
            market_calls.append(ticker)
            return MarketContextSnapshot(ticker=ticker, last_price=270.49)

        def get_recent_signals(self, ticker: str, *, limit: int = 5) -> tuple[str, ...]:
            del ticker, limit
            return ()

    class _MockNews(InternetNewsSearchPort):
        def search_news(self, query: str, *, limit: int = 6) -> tuple[InternetNewsItem, ...]:
            del limit
            news_calls.append(query)
            return ()

    seen_queries: list[TraderDeskQuery] = []

    class _MockLlm(TraderLlmPort):
        def consult_trader(
            self,
            query: TraderDeskQuery,
            *,
            market_context: MarketContextSnapshot | None = None,
            news_items: Sequence[InternetNewsItem] = (),
        ) -> TraderCopilotResponse:
            del news_items
            seen_queries.append(query)
            assert market_context is None
            return TraderCopilotResponse(
                ticker=query.ticker,
                market_stance="NEUTRAL",
                thesis_title="Критерий Келли",
                microstructure_analysis="",
                news_drivers_analysis="",
                direct_answer="K = 0.55 - 0.45 / 2 = 0.325",
            )

    uc = TraderCopilotUseCase(llm=_MockLlm(), market_data=_MockMarket(), news_search=_MockNews())
    q = TraderDeskQuery(
        query_text="что такое Критерий Келли kelly 55 2 1 — % побед, ср. прибыль %, ср. убыток % и как это работает?",
        desk_context="Режим MOEX: Выходной\nПортфель: SBER лонг 270.0",
    )
    resp, mkt = uc.answer_query(q)
    assert resp.ticker is None
    assert mkt is None
    assert market_calls == []
    assert news_calls == []
    assert seen_queries[0].desk_context is not None

    # Explicit ticker question still resolves SBER normally
    class _MockLlmSber(TraderLlmPort):
        def consult_trader(
            self,
            query: TraderDeskQuery,
            *,
            market_context: MarketContextSnapshot | None = None,
            news_items: Sequence[InternetNewsItem] = (),
        ) -> TraderCopilotResponse:
            del news_items
            assert query.ticker == "SBER"
            assert market_context is not None
            return TraderCopilotResponse(
                ticker="SBER",
                market_stance="NEUTRAL",
                thesis_title="Сбер",
                microstructure_analysis="",
                news_drivers_analysis="",
                direct_answer="Разбор Сбера",
            )

    uc_sber = TraderCopilotUseCase(llm=_MockLlmSber(), market_data=_MockMarket(), news_search=_MockNews())
    resp_sber, mkt_sber = uc_sber.answer_query(TraderDeskQuery(query_text="Что думаешь по Сберу?"))
    assert resp_sber.ticker == "SBER"
    assert mkt_sber is not None
    assert market_calls == ["SBER"]
    assert len(news_calls) == 1


def test_gemini_adapter_strips_invented_setup_and_sber_on_general_question() -> None:
    captured: dict[str, Any] = {}

    class _FakeGeminiClient:
        def post(self, _url: str, *, json: dict[str, Any], headers: dict[str, str]) -> Any:  # noqa: A002
            del headers
            captured["json"] = json
            payload = {
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {
                                    "text": (
                                        '{"direct_answer": "K = 0.55 - 0.45 / 2 = 0.325 (32.5%).", '
                                        '"market_stance": "NEUTRAL", '
                                        '"thesis_title": "Критерий Келли", '
                                        '"actionable_setup": "Шорт по SBER ниже 268.00", '
                                        '"key_levels": ["Поддержка: 268.00"], '
                                        '"risk_factors": ["Гэп вниз"], '
                                        '"news_catalysts": ["ЦБ сохранил ставку"]}'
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
        query_text="что такое Критерий Келли kelly 55 2 1",
        desk_context="Режим MOEX: Выходной\nПортфель: SBER лонг 270.0",
        created_at=datetime(2026, 12, 20, 9, 8, tzinfo=UTC),
    )
    assert _needs_market_context(query, None) is False
    resp = adapter.consult_trader(query, market_context=None, news_items=())

    user_prompt = captured["json"]["contents"][0]["parts"][0]["text"]
    assert "КОНТЕКСТ ПОРТФЕЛЯ И РЕЖИМА" not in user_prompt
    assert "ВРЕМЯ И СТАТУС БИРЖИ (MOEX)" not in user_prompt
    assert "Портфель: SBER" not in user_prompt
    assert "ОБЩИЙ / ТЕОРЕТИЧЕСКИЙ ВОПРОС" in user_prompt

    assert resp.ticker is None
    assert resp.actionable_setup == ""
    assert resp.key_levels == ()
    assert resp.risk_factors == ()
    assert resp.news_catalysts == ()

    rendered = format_trader_response_html(resp, market_context=None)
    assert "SBER" not in rendered
    assert "Торговый сетап" not in rendered
    assert "Ключевые уровни" not in rendered
    assert "Факторы риска" not in rendered
    assert "Источники" not in rendered
    assert "K = 0.55 - 0.45 / 2 = 0.325" in rendered
