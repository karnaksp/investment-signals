"""Tests for dynamic signal catalog (/catalog) and copilot signal interpretation."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import httpx

from tinvest_signal_engine.adapters.gemini_trader import GeminiTraderCopilotAdapter
from tinvest_signal_engine.adapters.signal_catalog_provider import (
    LiveSignalCatalogProvider,
)
from tinvest_signal_engine.application.trader_copilot import TraderCopilotUseCase
from tinvest_signal_engine.domain.copilot_intent import (
    CopilotIntentKind,
    classify_copilot_intent,
)
from tinvest_signal_engine.domain.signal_catalog import (
    build_active_signal_catalog,
    format_signal_catalog_for_copilot,
    format_signal_catalog_html,
)
from tinvest_signal_engine.domain.telegram_commands import parse_zero_token_command
from tinvest_signal_engine.domain.trader_copilot import (
    MarketContextSnapshot,
    TraderCopilotResponse,
    TraderDeskQuery,
)

if TYPE_CHECKING:
    from pathlib import Path


class _FakeRedis:
    def __init__(self, data: dict[str, str]) -> None:
        self._data = data

    def get(self, key: str) -> str | None:
        return self._data.get(key)


def test_catalog_command_aliases() -> None:
    assert parse_zero_token_command("/catalog") == "/catalog"
    assert parse_zero_token_command("/catalog pdh") == "/catalog"
    assert parse_zero_token_command("/patterns") == "/catalog"
    assert parse_zero_token_command("/guide") == "/catalog"
    assert parse_zero_token_command("/detectors") == "/catalog"


def test_build_active_signal_catalog_reflects_dynamic_toggles_and_unknown_types() -> None:
    entries = build_active_signal_catalog(
        detector_cfg={
            "bull_trap_enabled": False,
            "bear_trap_enabled": True,
            "pdh_pdl_sweep_enabled": True,
            "candle_range_zscore_threshold": 4.5,
            "limit_band_warning_bps": 0,
        },
        notional_policy={"signal_min_notional_rub": {"pdh_sweep_short": 6_000_000}},
        observed_30d={"custom_alpha_long": 5, "market_session_open": 100},
        delivered_30d={"custom_alpha_long": 2},
        pattern_stats_14d={
            "pdh_sweep_short": {"n": 6, "win_rate_pct": 66.7, "median_minutes": 18},
        },
        shadow_detectors=[
            {"signal_type": "clearing_momentum_long", "n": 40, "positive_rate_pct": 32.5, "gate_status": "SHADOW"},
        ],
    )
    by_type = {e.signal_type: e for e in entries}

    assert by_type["bull_trap_short"].status == "DISABLED"
    assert by_type["bear_trap_long"].status == "ACTIVE"
    assert by_type["candle_range_spike"].status == "ACTIVE"
    assert by_type["price_near_limit_band"].status == "DISABLED"
    assert by_type["pdh_sweep_short"].notional_filter_rub == 6_000_000
    assert by_type["pdh_sweep_short"].win_rate_14d_pct == 66.7
    assert by_type["pdh_sweep_short"].median_minutes_14d == 18
    assert by_type["custom_alpha_long"].status == "ACTIVE"
    assert by_type["custom_alpha_long"].direction_ru == "Лонг"
    assert by_type["clearing_momentum_long"].status == "SHADOW"
    assert "market_session_open" not in by_type

    overview_html = format_signal_catalog_html(entries)
    assert len(overview_html) < 3950
    assert "Отслеживаемые сигналы" in overview_html
    assert "PDH" in overview_html
    assert "Shadow Lab:" in overview_html

    detail_pdh = format_signal_catalog_html(entries, filter_query="pdh")
    assert "pdh_sweep_short" in detail_pdh
    assert "от 6 млн ₽" in detail_pdh
    assert "67%" in detail_pdh

    detail_shadow = format_signal_catalog_html(entries, filter_query="shadow")
    assert "clearing_momentum_long" in detail_shadow

    detail_disabled = format_signal_catalog_html(entries, filter_query="disabled")
    assert "bull_trap_short" in detail_disabled

    ctx_text = format_signal_catalog_for_copilot(
        entries,
        query_text="как торговать сигнал pdh_sweep_short?",
    )
    assert "pdh_sweep_short" in ctx_text
    assert "6 млн ₽" in ctx_text


def test_live_signal_catalog_provider_reads_yaml_json_and_redis(tmp_path: Path) -> None:
    det_yaml = tmp_path / "detectors.yaml"
    det_yaml.write_text(
        "detector:\n"
        "  bull_trap_enabled: true\n"
        "  pdh_pdl_sweep_enabled: true\n"
        "  volume_zscore_threshold: 4.5\n",
        encoding="utf-8",
    )
    pol_json = tmp_path / "policy.json"
    pol_json.write_text(
        json.dumps({"signal_min_notional_rub": {"bull_trap_short": 6000000}}),
        encoding="utf-8",
    )
    rc = _FakeRedis(
        {
            "patterns:stats:14d": json.dumps(
                {"bull_trap_short": {"n": 5, "win_rate_pct": 80.0, "median_minutes": 12}}
            ),
            "shadow:audit:latest": json.dumps(
                {
                    "detectors": [
                        {
                            "signal_type": "evening_thin_dislocation_long",
                            "n": 100,
                            "positive_rate_pct": 52.0,
                            "gate_status": "CANDIDATE",
                        }
                    ]
                }
            ),
        }
    )

    provider = LiveSignalCatalogProvider(
        detectors_config_path=str(det_yaml),
        notional_policy_path=str(pol_json),
        redis_client=rc,
        postgres_host="127.0.0.1",
        postgres_port=1,
    )
    entries = provider.get_active_catalog()
    by_type = {e.signal_type: e for e in entries}
    assert by_type["bull_trap_short"].status == "ACTIVE"
    assert by_type["bull_trap_short"].win_rate_14d_pct == 80.0
    assert by_type["bull_trap_short"].notional_filter_rub == 6_000_000
    assert by_type["volume_spike"].status == "ACTIVE"
    assert by_type["evening_thin_dislocation_long"].status == "SHADOW"


def test_copilot_intent_and_use_case_inject_catalog_selectively() -> None:
    d_list = classify_copilot_intent("какие сигналы сейчас отслеживаются и как их торговать?")
    assert d_list.needs_signal_catalog is True
    assert d_list.target_ticker is None
    assert "catalog" in d_list.matched_commands

    d_kelly = classify_copilot_intent("что такое критерий Келли?")
    assert d_kelly.needs_signal_catalog is False

    d_reply_sig = classify_copilot_intent(
        "как лучше отработать этот сигнал?",
        reply_to_text="SBER: 270.60 — Снятие стопов сверху",
        reply_meta_command="sig:ask",
    )
    assert d_reply_sig.needs_signal_catalog is True

    seen_queries: list[TraderDeskQuery] = []

    class _FakeLlm:
        def consult_trader(
            self,
            query: TraderDeskQuery,
            *,
            market_context: MarketContextSnapshot | None = None,
            news_items: Any = (),
        ) -> TraderCopilotResponse:
            del market_context, news_items
            seen_queries.append(query)
            return TraderCopilotResponse(
                ticker=query.ticker,
                market_stance="NEUTRAL",
                thesis_title="Тест",
                microstructure_analysis="",
                news_drivers_analysis="",
                direct_answer="OK",
            )

    class _FakeMarket:
        def get_market_snapshot(self, _ticker: str) -> None:
            return None

        def get_recent_signals(self, _ticker: str, *, limit: int = 5) -> tuple[str, ...]:
            del limit
            return ()

    class _FakeNews:
        def search_news(self, _query: str, *, limit: int = 6) -> tuple[Any, ...]:
            del limit
            return ()

    class _FakeCatalog:
        def get_copilot_signal_context(self, _query_text: str = "") -> str:
            return "Активно отслеживается сейчас: 2 детекторов. Бычья ловушка — шорт на возврате."

    uc = TraderCopilotUseCase(
        llm=_FakeLlm(),
        market_data=_FakeMarket(),
        news_search=_FakeNews(),
        signal_catalog=_FakeCatalog(),
    )

    uc.answer_query(TraderDeskQuery(query_text="какие сигналы сейчас отслеживаются и как их торговать?"))
    assert seen_queries[-1].signal_catalog_context is not None
    assert "Бычья ловушка" in seen_queries[-1].signal_catalog_context
    assert seen_queries[-1].ticker is None

    uc.answer_query(TraderDeskQuery(query_text="что такое критерий Келли?"))
    assert seen_queries[-1].signal_catalog_context is None


def test_gemini_adapter_injects_signal_catalog_block() -> None:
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
                                            "direct_answer": "Сейчас активны ловушки и импульсы, подробнее /catalog.",
                                            "market_stance": "NEUTRAL",
                                            "thesis_title": "Каталог сигналов",
                                        },
                                        ensure_ascii=False,
                                    )
                                }
                            ]
                        }
                    }
                ],
                "usageMetadata": {"totalTokenCount": 88},
            },
        )

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    adapter = GeminiTraderCopilotAdapter(api_key="DUMMY", client=client)
    try:
        adapter.consult_trader(
            TraderDeskQuery(
                query_text="какие сигналы отслеживаются?",
                command_docs_context="• /catalog — Каталог отслеживаемых сигналов",
                signal_catalog_context="Активно отслеживается сейчас: 20 детекторов.",
                intent_kind=CopilotIntentKind.CONCEPTUAL_EDUCATION.value,
                allow_trade_setup_sections=False,
            )
        )
    finally:
        adapter.close()

    assert "АКТИВНЫЙ КАТАЛОГ ОТСЛЕЖИВАЕМЫХ СИГНАЛОВ И ПРАВИЛА ИНТЕРПРЕТАЦИИ" in seen_prompts[0]
    assert "20 детекторов" in seen_prompts[0]
