"""Unit tests for cross-venue daily-% baselines, 30m/60m momentum, and non-reply objections."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

from tinvest_signal_engine.adapters.gemini_trader import GeminiTraderCopilotAdapter
from tinvest_signal_engine.adapters.market_data_provider import CompositeMarketDataProvider
from tinvest_signal_engine.domain.copilot_intent import (
    CopilotIntentKind,
    classify_copilot_intent,
)
from tinvest_signal_engine.domain.global_venues import (
    GLOBAL_CROSS_MARKET_TRUTH_RULE_RU,
    ExternalVenueQuote,
    compute_cross_venue_snapshot,
    format_global_venue_context_for_copilot,
)
from tinvest_signal_engine.domain.trader_copilot import (
    MarketContextSnapshot,
    TraderDeskQuery,
)


def test_global_venues_labels_baselines_and_removes_fake_delta_pct() -> None:
    now = datetime(2026, 12, 30, 13, 55, tzinfo=UTC)
    quotes = (
        ExternalVenueQuote(
            venue="COMEX",
            symbol="COMEX:SI1!",
            label_ru="Серебро COMEX",
            asset_group="metals",
            price=41.16,
            change_pct=-0.74,
            local_tickers=("SVH7",),
            captured_at=now.isoformat(),
        ),
        ExternalVenueQuote(
            venue="OKX",
            symbol="XAG-USDT-SWAP",
            label_ru="Серебро OKX",
            asset_group="metals",
            price=41.20,
            change_pct=-2.39,
            local_tickers=("SVH7",),
            captured_at=now.isoformat(),
        ),
        ExternalVenueQuote(
            venue="HYPERLIQUID",
            symbol="xyz:SILVER",
            label_ru="Серебро Hyperliquid",
            asset_group="metals",
            price=41.17,
            change_pct=-2.39,
            local_tickers=("SVH7",),
            captured_at=now.isoformat(),
        ),
        ExternalVenueQuote(
            venue="OKX",
            symbol="BTC-USDT-SWAP",
            label_ru="BTC OKX",
            asset_group="crypto",
            price=95000.0,
            change_pct=1.20,
            local_tickers=("BTCUSDF",),
            captured_at=now.isoformat(),
        ),
    )
    moex_prices = {
        "SVH7_SPBFUT": {"last": 42.14, "change_pct": 0.24},
        "BTCUSDF_SPBDMFUT": {"last": 95200.0, "change_pct": 1.40},
    }
    sv_text = format_global_venue_context_for_copilot(quotes, moex_prices, ticker="SVH7", now_utc=now)
    assert "Δ%=" not in sv_text
    assert "сессия:-0.74%" in sv_text
    assert "24ч:-2.39%" in sv_text
    assert "базы суточных % разные" in sv_text

    btc_text = format_global_venue_context_for_copilot(quotes, moex_prices, ticker="BTCUSDF", now_utc=now)
    assert "MOEX BTCUSDF Δ=" in btc_text
    assert "Δ%=" not in btc_text

    assert "РАЗНЫЕ БАЗЫ СУТОЧНЫХ %" in GLOBAL_CROSS_MARKET_TRUTH_RULE_RU
    assert "24ч" in GLOBAL_CROSS_MARKET_TRUTH_RULE_RU
    assert "00:00 UTC" in GLOBAL_CROSS_MARKET_TRUTH_RULE_RU


def test_market_snapshot_and_prompt_include_30m_and_60m_momentum() -> None:
    fake_rc = MagicMock()
    moex_prices = {
        "SVH7_SPBFUT": {
            "last": 42.14,
            "change_pct": 0.24,
            "change_5m_pct": 0.30,
            "px_30m_ago": 41.61,
            "px_60m_ago": 41.83,
        }
    }

    def _get(key: str):
        if key == "market:moex:prices":
            return json.dumps(moex_prices).encode("utf-8")
        return None

    fake_rc.get.side_effect = _get
    provider = CompositeMarketDataProvider(clickhouse_url="http://127.0.0.1:1", redis_client=fake_rc, timeout_seconds=0.1)
    provider.get_recent_signals = lambda ticker, limit=4: ()  # type: ignore[method-assign]
    snap = provider.get_market_snapshot("SVH7")
    assert snap is not None
    assert snap.change_5m_pct == 0.3
    assert snap.change_30m_pct == round((42.14 / 41.61 - 1.0) * 100.0, 2)
    assert snap.change_60m_pct == round((42.14 / 41.83 - 1.0) * 100.0, 2)

    resp = MagicMock(status_code=200)
    resp.json.return_value = {
        "usageMetadata": {"totalTokenCount": 50},
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "text": json.dumps(
                                {
                                    "direct_answer": "Актив отскакивает внутри дня.",
                                    "market_stance": "NEUTRAL",
                                    "thesis_title": "Отскок серебра",
                                },
                                ensure_ascii=False,
                            )
                        }
                    ]
                }
            }
        ],
    }
    client = MagicMock()
    client.post.return_value = resp
    adapter = GeminiTraderCopilotAdapter(api_key="DUMMY", client=client)
    adapter.consult_trader(
        TraderDeskQuery(query_text="Но ведь цена растет", ticker="SVH7"),
        market_context=MarketContextSnapshot(
            ticker="SVH7",
            last_price=42.14,
            change_pct=0.24,
            change_5m_pct=0.30,
            change_30m_pct=1.27,
            change_60m_pct=0.74,
        ),
    )
    user_prompt = client.post.call_args.kwargs["json"]["contents"][0]["parts"][0]["text"]
    assert "Изменение за сессию MOEX (от прошлого закрытия): +0.24%" in user_prompt
    assert "Импульс за 30 мин: +1.27%" in user_prompt
    assert "Импульс за 60 мин: +0.74%" in user_prompt


def test_non_reply_objection_preserves_recent_ticker_without_command_docs() -> None:
    decision = classify_copilot_intent(
        "Там нет расхождения никакого",
        dialogue_history_texts=("SVH7: $42.09 (+0.08%)",),
    )
    assert decision.intent_kind == CopilotIntentKind.FOLLOWUP_ON_MESSAGE
    assert decision.target_ticker == "SVH7"
    assert decision.needs_live_market_quote is True
    assert decision.needs_command_docs is False
    assert decision.allow_trade_setup_sections is False


def test_cross_venue_snapshot_vetoes_false_svh7_divergence() -> None:
    now = datetime(2026, 12, 30, 14, 10, tzinfo=UTC)
    quotes = (
        ExternalVenueQuote(
            venue="COMEX",
            symbol="COMEX:SI1!",
            label_ru="Серебро COMEX",
            asset_group="metals",
            price=41.20,
            change_pct=-0.40,
            local_tickers=("SVH7",),
            captured_at=now.isoformat(),
        ),
        ExternalVenueQuote(
            venue="OKX",
            symbol="XAG-USDT-SWAP",
            label_ru="Серебро OKX",
            asset_group="metals",
            price=41.20,
            change_pct=-2.39,
            local_tickers=("SVH7",),
            captured_at=now.isoformat(),
        ),
        ExternalVenueQuote(
            venue="HYPERLIQUID",
            symbol="xyz:SILVER",
            label_ru="Серебро Hyperliquid",
            asset_group="metals",
            price=41.20,
            change_pct=-2.39,
            local_tickers=("SVH7",),
            captured_at=now.isoformat(),
        ),
    )
    moex_prices = {
        "SVH7_SPBFUT": {"last": 42.38, "change_pct": 0.72, "change_5m_pct": 0.40},
    }
    snap = compute_cross_venue_snapshot(quotes, moex_prices)
    assert all(s.signal_type != "global_metal_anchor_divergence_short" for s in snap.signals)

    # Strong single-venue drop (-1.30%) is also vetoed when MOEX 5m momentum is strongly positive (+0.25%)
    strong_quotes = (
        ExternalVenueQuote(
            venue="COMEX",
            symbol="COMEX:SI1!",
            label_ru="Серебро COMEX",
            asset_group="metals",
            price=41.00,
            change_pct=-1.30,
            local_tickers=("SVH7",),
            captured_at=now.isoformat(),
        ),
    )
    snap2 = compute_cross_venue_snapshot(
        strong_quotes,
        {"SVH7_SPBFUT": {"last": 42.38, "change_pct": 0.72, "change_5m_pct": 0.25}},
    )
    assert all(s.signal_type != "global_metal_anchor_divergence_short" for s in snap2.signals)
    assert "ПРОШЛЫЕ АЛЕРТЫ СИСТЕМЫ" in GLOBAL_CROSS_MARKET_TRUTH_RULE_RU


def test_recent_signals_freshness_tags_15m_vs_35m_vs_archive() -> None:
    now = datetime.now(tz=UTC)
    rows = [
        ("spread_widening", now - timedelta(minutes=10), "Расширение спреда"),
        ("global_metal_anchor_divergence_short", now - timedelta(minutes=35), "Расхождение металла"),
        ("bear_trap_long", now - timedelta(minutes=180), "Ложный пробой"),
    ]
    fake_cur = MagicMock()
    fake_cur.fetchall.return_value = rows
    fake_cur.__enter__ = lambda self: fake_cur
    fake_cur.__exit__ = lambda self, *a: False
    fake_conn = MagicMock()
    fake_conn.cursor.return_value = fake_cur
    fake_conn.__enter__ = lambda self: fake_conn
    fake_conn.__exit__ = lambda self, *a: False

    provider = CompositeMarketDataProvider(clickhouse_url="http://127.0.0.1:1", redis_client=MagicMock(), timeout_seconds=0.1)
    with patch("psycopg.connect", return_value=fake_conn):
        sigs = provider.get_recent_signals("SVH7", limit=5)

    assert len(sigs) == 3
    assert "[свежий, " in sigs[0]
    assert "[устаревающий, " in sigs[1]
    assert "НЕ считать актуальным" in sigs[1]
    assert "[АРХИВ, " in sigs[2]
