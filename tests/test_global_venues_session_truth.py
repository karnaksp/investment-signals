"""Tests for cross-market session-freshness classification and global LLM truth rules."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import httpx

from tinvest_signal_engine.adapters.gemini_analyzer import GeminiLlmAnalyzer
from tinvest_signal_engine.adapters.gemini_trader import GeminiTraderCopilotAdapter
from tinvest_signal_engine.domain.breaking_news_llm import (
    BreakingNewsLlmContext,
    BreakingNewsSourceExcerpt,
)
from tinvest_signal_engine.domain.global_venues import (
    GLOBAL_CROSS_MARKET_TRUTH_RULE_RU,
    ExternalVenueQuote,
    classify_external_quote_session_ru,
    compute_cross_venue_snapshot,
    format_external_venues_badge_ru,
    format_global_venue_context_for_copilot,
    format_signal_global_context_ru,
)
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
)
from tinvest_signal_engine.domain.signal_llm import (
    DerivativesAnomalyContext,
    LlmSignalContext,
    SwingLlmContext,
)
from tinvest_signal_engine.domain.trader_copilot import (
    MarketContextSnapshot,
    TraderCopilotResponse,
    TraderDeskQuery,
    format_reply_card_freshness_ru,
    format_trader_response_html,
)


def _mock_client(reply_json: str, payloads: list[dict[str, Any]]) -> httpx.Client:
    def respond(request: httpx.Request) -> httpx.Response:
        payloads.append(json.loads(request.content))
        return httpx.Response(
            200,
            json={
                "candidates": [{"content": {"parts": [{"text": reply_json}]}}],
                "usageMetadata": {"totalTokenCount": 42},
            },
        )

    return httpx.Client(transport=httpx.MockTransport(respond))


def test_classify_us_equities_sessions() -> None:
    # Tuesday 2026-12-29 10:40 MSK = 07:40 UTC = 02:40 EST (overnight closed)
    t_morning_msk = datetime(2026, 12, 29, 7, 40, tzinfo=UTC)
    q_nvda = ExternalVenueQuote(
        venue="NASDAQ",
        symbol="NASDAQ:NVDA",
        asset_group="us_equity",
        local_tickers=("NVDAperpA",),
        label_ru="NVDA",
        price=141.0,
        official_close=141.0,
        captured_at=t_morning_msk.isoformat(),
    )
    is_live, tag = classify_external_quote_session_ru(q_nvda, t_morning_msk)
    assert is_live is False
    assert "ЗАКРЫТО США" in tag

    # Tuesday 2026-12-29 18:00 MSK = 15:00 UTC = 10:00 EST (regular open)
    t_regular = datetime(2026, 12, 29, 15, 0, tzinfo=UTC)
    q_nvda_live = ExternalVenueQuote(
        venue="NASDAQ",
        symbol="NASDAQ:NVDA",
        asset_group="us_equity",
        local_tickers=("NVDAperpA",),
        label_ru="NVDA",
        price=142.0,
        official_close=141.0,
        regular_time=t_regular.isoformat(),
        captured_at=t_regular.isoformat(),
    )
    is_live, tag = classify_external_quote_session_ru(q_nvda_live, t_regular)
    assert is_live is True
    assert "LIVE США основная" in tag

    # Saturday 2026-12-26 12:00 UTC
    t_sat = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
    q_sat = ExternalVenueQuote(
        venue="NASDAQ",
        symbol="NASDAQ:NVDA",
        asset_group="us_equity",
        local_tickers=("NVDAperpA",),
        label_ru="NVDA",
        price=141.0,
        captured_at=t_sat.isoformat(),
    )
    is_live, tag = classify_external_quote_session_ru(q_sat, t_sat)
    assert is_live is False
    assert "ВЫХОДНОЙ США" in tag

    # Christmas Holiday Friday 2026-12-25 15:00 UTC
    t_xmas = datetime(2026, 12, 25, 15, 0, tzinfo=UTC)
    q_xmas = ExternalVenueQuote(
        venue="NASDAQ",
        symbol="NASDAQ:NVDA",
        asset_group="us_equity",
        local_tickers=("NVDAperpA",),
        label_ru="NVDA",
        price=141.0,
        captured_at=t_xmas.isoformat(),
    )
    is_live, tag = classify_external_quote_session_ru(q_xmas, t_xmas)
    assert is_live is False
    assert "ПРАЗДНИК США" in tag

    # Premarket fresh vs stale D-1 premarket_time
    t_pre = datetime(2026, 12, 29, 10, 30, tzinfo=UTC)  # 05:30 EST
    q_pre_fresh = ExternalVenueQuote(
        venue="NASDAQ",
        symbol="NASDAQ:NVDA",
        asset_group="us_equity",
        local_tickers=("NVDAperpA",),
        label_ru="NVDA",
        price=143.0,
        official_close=141.0,
        premarket_price=143.0,
        premarket_time="2026-12-29T09:00:00+00:00",
        captured_at=t_pre.isoformat(),
    )
    assert classify_external_quote_session_ru(q_pre_fresh, t_pre) == (True, "LIVE США премаркет")

    q_pre_stale = ExternalVenueQuote(
        venue="NASDAQ",
        symbol="NASDAQ:NVDA",
        asset_group="us_equity",
        local_tickers=("NVDAperpA",),
        label_ru="NVDA",
        price=143.0,
        official_close=141.0,
        premarket_price=143.0,
        premarket_time="2026-12-28T09:00:00+00:00",
        captured_at=t_pre.isoformat(),
    )
    is_live, tag = classify_external_quote_session_ru(q_pre_stale, t_pre)
    assert is_live is False
    assert "ЗАКРЫТО США" in tag


def test_classify_global_futures_24x7_ostium_and_staleness() -> None:
    # SHFE day session: 2026-12-29 02:30 UTC = 10:30 CST (open)
    t_shfe_day = datetime(2026, 12, 29, 2, 30, tzinfo=UTC)
    q_shfe = ExternalVenueQuote(
        venue="SHFE",
        symbol="SHFE:AU1!",
        asset_group="metals",
        local_tickers=("GD",),
        label_ru="SHFE AU",
        price=765.0,
        captured_at=t_shfe_day.isoformat(),
    )
    assert classify_external_quote_session_ru(q_shfe, t_shfe_day) == (True, "LIVE Китай")

    # SHFE closed after day session: 2026-12-29 07:30 UTC = 15:30 CST = 10:30 MSK
    t_shfe_closed = datetime(2026, 12, 29, 7, 30, tzinfo=UTC)
    q_shfe_c = ExternalVenueQuote(
        venue="SHFE",
        symbol="SHFE:AU1!",
        asset_group="metals",
        local_tickers=("GD",),
        label_ru="SHFE AU",
        price=765.0,
        captured_at=t_shfe_closed.isoformat(),
    )
    assert classify_external_quote_session_ru(q_shfe_c, t_shfe_closed) == (
        False,
        "ЗАКРЫТО Китай · пред. close",
    )

    # SHFE night session: 2026-12-29 14:00 UTC = 22:00 CST = 17:00 MSK
    t_shfe_night = datetime(2026, 12, 29, 14, 0, tzinfo=UTC)
    q_shfe_n = ExternalVenueQuote(
        venue="SHFE",
        symbol="SHFE:AU1!",
        asset_group="metals",
        local_tickers=("GD",),
        label_ru="SHFE AU",
        price=765.0,
        captured_at=t_shfe_night.isoformat(),
    )
    assert classify_external_quote_session_ru(q_shfe_n, t_shfe_night) == (True, "LIVE Китай")

    # COMEX: live weekday, Saturday closed, daily maintenance break 17:30 ET
    t_comex_live = datetime(2026, 12, 29, 15, 0, tzinfo=UTC)
    q_comex = ExternalVenueQuote(
        venue="COMEX",
        symbol="COMEX:GC1!",
        asset_group="metals",
        local_tickers=("GD",),
        label_ru="COMEX GC",
        price=3600.0,
        captured_at=t_comex_live.isoformat(),
    )
    assert classify_external_quote_session_ru(q_comex, t_comex_live) == (True, "LIVE")

    t_sat = datetime(2026, 12, 26, 15, 0, tzinfo=UTC)
    q_comex_sat = ExternalVenueQuote(
        venue="COMEX",
        symbol="COMEX:GC1!",
        asset_group="metals",
        local_tickers=("GD",),
        label_ru="COMEX GC",
        price=3600.0,
        captured_at=t_sat.isoformat(),
    )
    assert classify_external_quote_session_ru(q_comex_sat, t_sat) == (
        False,
        "ВЫХОДНОЙ · пред. close",
    )

    t_cme_break = datetime(2026, 12, 29, 22, 30, tzinfo=UTC)  # 17:30 EST
    q_comex_brk = ExternalVenueQuote(
        venue="COMEX",
        symbol="COMEX:GC1!",
        asset_group="metals",
        local_tickers=("GD",),
        label_ru="COMEX GC",
        price=3600.0,
        captured_at=t_cme_break.isoformat(),
    )
    assert classify_external_quote_session_ru(q_comex_brk, t_cme_break) == (
        False,
        "ПЕРЕРЫВ CME · пред. цена",
    )

    # OKX & Hyperliquid 24/7 perps on Saturday
    q_hl_sat = ExternalVenueQuote(
        venue="HYPERLIQUID",
        symbol="xyz:NVDA",
        asset_group="us_equity",
        local_tickers=("NVDAperpA",),
        label_ru="NVDA perp",
        price=140.5,
        captured_at=t_sat.isoformat(),
    )
    assert classify_external_quote_session_ru(q_hl_sat, t_sat) == (True, "24/7 перп · выходной")

    # Ostium explicit update_mode
    q_ost_closed = ExternalVenueQuote(
        venue="OSTIUM",
        symbol="DAX/EUR",
        asset_group="index",
        local_tickers=("DAX",),
        label_ru="DAX",
        price=20000.0,
        update_mode="closed",
        captured_at=t_comex_live.isoformat(),
    )
    assert classify_external_quote_session_ru(q_ost_closed, t_comex_live) == (
        False,
        "ЗАКРЫТО · пред. цена",
    )
    q_ost_open = ExternalVenueQuote(
        venue="OSTIUM",
        symbol="DAX/EUR",
        asset_group="index",
        local_tickers=("DAX",),
        label_ru="DAX",
        price=20000.0,
        update_mode="open",
        captured_at=t_comex_live.isoformat(),
    )
    assert classify_external_quote_session_ru(q_ost_open, t_comex_live) == (True, "LIVE")

    # Stale capture (> 30 min old)
    q_stale = ExternalVenueQuote(
        venue="OKX",
        symbol="BTC-USDT-SWAP",
        asset_group="crypto",
        local_tickers=("BTCUSDF",),
        label_ru="BTC",
        price=95000.0,
        captured_at="2026-12-29T14:00:00+00:00",
    )
    is_live, tag = classify_external_quote_session_ru(q_stale, t_comex_live)
    assert is_live is False
    assert "УСТАРЕЛО" in tag


def test_formatters_suppress_fake_delta_and_basis_for_closed_us_quote() -> None:
    t_morning_msk = datetime(2026, 12, 29, 7, 40, tzinfo=UTC)  # 10:40 MSK = 02:40 EST
    quotes = (
        ExternalVenueQuote(
            venue="NASDAQ",
            symbol="NASDAQ:NVDA",
            asset_group="us_equity",
            local_tickers=("NVDAperpA",),
            label_ru="NVIDIA",
            price=141.0,
            official_close=141.0,
            captured_at=t_morning_msk.isoformat(),
        ),
        ExternalVenueQuote(
            venue="OKX",
            symbol="NVDA-USDT-SWAP",
            asset_group="us_equity",
            local_tickers=("NVDAperpA",),
            label_ru="NVDA perp OKX",
            price=139.0,
            captured_at=t_morning_msk.isoformat(),
        ),
    )
    moex_prices = {"NVDAperpA_SPBDMFUT": {"last": 135.0, "change_pct": -1.2}}

    copilot_ctx = format_global_venue_context_for_copilot(
        quotes, moex_prices, ticker="NVDAperpA", now_utc=t_morning_msk
    )
    assert "[ЗАКРЫТО США" in copilot_ctx
    assert "[24/7 перп]" in copilot_ctx
    nasdaq_line = next(ln for ln in copilot_ctx.splitlines() if "NASDAQ:NVDA" in ln)
    okx_line = next(ln for ln in copilot_ctx.splitlines() if "NVDA-USDT-SWAP" in ln)
    assert "MOEX NVDAperpA Δ=" not in nasdaq_line
    assert "MOEX NVDAperpA Δ=" in okx_line

    snap = compute_cross_venue_snapshot(quotes, moex_prices)
    sig_ctx = format_signal_global_context_ru("NVDAperpA", quotes, snap, now_utc=t_morning_msk)
    assert "[ЗАКРЫТО США" in sig_ctx
    assert "базис" not in sig_ctx

    badge = format_external_venues_badge_ru("NVDAperpA", quotes, now_utc=t_morning_msk)
    assert "NASDAQ NVDA 141.00 [закрыто]" in badge
    assert "OKX NVDA 139.00 [24/7]" in badge


def test_global_truth_rule_injected_in_all_llm_system_instructions() -> None:
    # 1. GeminiTraderCopilotAdapter
    trader_payloads: list[dict[str, Any]] = []
    with _mock_client('{"direct_answer": "ok"}', trader_payloads) as trader_client:
        trader = GeminiTraderCopilotAdapter(api_key="test-key", client=trader_client)
        trader.consult_trader(
            TraderDeskQuery(query_text="Что с NVDA?", ticker="NVDAperpA"),
            market_context=MarketContextSnapshot(
                ticker="NVDAperpA",
                global_venues_summary="NASDAQ:NVDA=141.00 [ЗАКРЫТО США · вчерашний close]",
            ),
        )
    assert trader_payloads
    trader_sys = trader_payloads[0]["systemInstruction"]["parts"][0]["text"]
    assert "ЗАПРЕЩЕНО сравнивать текущую цену MOEX" in trader_sys
    assert "арбитражем" in trader_sys
    assert trader_sys.endswith(GLOBAL_CROSS_MARKET_TRUTH_RULE_RU)
    trader_user = trader_payloads[0]["contents"][0]["parts"][0]["text"]
    assert "ВРЕМЯ И СТАТУС БИРЖИ (MOEX)" in trader_user

    # 2. GeminiLlmAnalyzer methods
    analyzer_payloads: list[dict[str, Any]] = []
    with _mock_client("{}", analyzer_payloads) as analyzer_client:
        analyzer = GeminiLlmAnalyzer(api_key="test-key", client=analyzer_client)

        analyzer.analyze_signal(
            LlmSignalContext(
                ticker="NVDAperpA",
                signal_type="price_jump",
            )
        )
        analyzer.analyze_swing_signal(
            SwingLlmContext(
                ticker="GDH7",
                signal_type="swing_breakout",
                direction="long",
                entry_low=3500.0,
                entry_mid=3510.0,
                entry_high=3520.0,
                tp1_price=3650.0,
                tp2_price=3800.0,
                stop_price=3400.0,
                risk_reward=2.0,
                holding_window_ru="3–10 дней",
            )
        )
        analyzer.interpret_derivatives_anomaly(
            DerivativesAnomalyContext(
                chain_id="NG",
                ticker="NGG7",
                signal_type="calendar_spread",
                metric_value=0.25,
                baseline_value=0.1,
                z_score=3.1,
            )
        )
        analyzer.synthesize_breaking_news(
            BreakingNewsLlmContext(
                cluster=NewsCluster(
                    cluster_id="k1",
                    title="Заголовок",
                    summary="Текст",
                    published_at=datetime(2026, 12, 29, 8, 0, tzinfo=UTC),
                    category=NewsEventCategory.GLOBAL_METALS,
                    sentiment="NEUTRAL",
                    impact_score=50,
                    tickers=("GDH7",),
                    sources=("Test",),
                ),
                source_excerpts=(
                    BreakingNewsSourceExcerpt(
                        source="Test",
                        title="Заголовок",
                        text="Текст новости",
                    ),
                ),
            )
        )
    assert len(analyzer_payloads) == 4
    for payload in analyzer_payloads:
        sys_txt = payload["systemInstruction"]["parts"][0]["text"]
        assert "ЗАПРЕЩЕНО сравнивать текущую цену MOEX" in sys_txt
        assert "арбитражем" in sys_txt


def test_stale_reply_card_and_stale_tick_freshness_guards() -> None:
    # Reproduce NGF7 card #6577 opened 29.12 15:00 MSK, WORKED_OUT, queried at 30.12 02:03 MSK
    opened = datetime(2026, 12, 29, 12, 0, 32, tzinfo=UTC)
    now = datetime(2026, 12, 29, 23, 3, 36, tzinfo=UTC)
    stale_note = format_reply_card_freshness_ru(
        opened_at_utc=opened,
        now_utc=now,
        post_status="WORKED_OUT",
        horizon="INTRADAY",
        entry_price=2.79,
    )
    assert stale_note is not None
    assert "УСТАРЕЛА / ЗАВЕРШЕНА" in stale_note
    assert "29.12 15:00 МСК" in stale_note
    assert "ОТРАБОТАЛА" in stale_note
    assert "вход 2.79" in stale_note

    # Fresh 10-min IN_PROGRESS card
    fresh_note = format_reply_card_freshness_ru(
        opened_at_utc=datetime(2026, 12, 29, 22, 53, 36, tzinfo=UTC),
        now_utc=now,
        post_status="IN_PROGRESS",
        horizon="INTRADAY",
    )
    assert fresh_note is not None
    assert "актуальна" in fresh_note
    assert "УСТАРЕЛА" not in fresh_note

    # Header shows tick timestamp ONLY when tick is > 20m older than captured_at
    resp = TraderCopilotResponse(
        ticker="NGF7",
        market_stance="NEUTRAL",
        thesis_title="Тест",
        microstructure_analysis="",
        news_drivers_analysis="",
        direct_answer="Тест",
    )
    stale_ctx = MarketContextSnapshot(
        ticker="NGF7",
        instrument_id="NGF7_SPBFUT",
        last_price=2.782,
        last_tick_at=datetime(2026, 12, 29, 20, 49, tzinfo=UTC),  # 23:49 MSK
        captured_at=now,
    )
    stale_html = format_trader_response_html(resp, market_context=stale_ctx)
    assert "котировка от 29.12 23:49 МСК" in stale_html

    fresh_ctx = MarketContextSnapshot(
        ticker="NGF7",
        instrument_id="NGF7_SPBFUT",
        last_price=2.782,
        last_tick_at=datetime(2026, 12, 29, 23, 0, tzinfo=UTC),
        captured_at=now,
    )
    fresh_html = format_trader_response_html(resp, market_context=fresh_ctx)
    assert "котировка от" not in fresh_html

    # GeminiTraderCopilotAdapter replaces followup instruction with stale-card warning
    payloads: list[dict[str, Any]] = []
    with _mock_client('{"direct_answer": "ok"}', payloads) as client:
        trader = GeminiTraderCopilotAdapter(api_key="test-key", client=client)
        trader.consult_trader(
            TraderDeskQuery(
                query_text="Кратко разбери NGF7",
                ticker="NGF7",
                reply_to_text="Старая карточка NGF7",
                reply_meta_command="sig:ask",
                reply_card_freshness_note=stale_note,
                created_at=now,
            ),
            market_context=stale_ctx,
        )
    user_txt = payloads[0]["contents"][0]["parts"][0]["text"]
    assert "КАРТОЧКА УСТАРЕЛА / ЗАВЕРШЕНА" in user_txt
    assert "НЕ повторяй её старый импульс" in user_txt
    assert "поясни ответ строго в этом контексте" not in user_txt
    assert "ВНИМАНИЕ: последняя сделка MOEX устарела" in user_txt
