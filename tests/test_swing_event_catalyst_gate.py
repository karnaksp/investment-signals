from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

from tinvest_signal_engine.adapters.gemini_analyzer import GeminiLlmAnalyzer
from tinvest_signal_engine.application.signal_llm import SignalLlmEnrichmentUseCase
from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
from tinvest_signal_engine.domain.signal_horizon import SwingCandidate
from tinvest_signal_engine.domain.signal_llm import (
    NewsArticle,
    SwingLlmAnalysisResult,
    SwingLlmContext,
    evaluate_swing_event_catalyst_gate,
    format_swing_reasons_html,
)
from tinvest_signal_engine.services import swing_scanner_service as svc


class _MemRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.lists: dict[str, list[str]] = {}
        self.sets: dict[str, set[str]] = {}
        self.hashes: dict[str, dict[str, str]] = {}

    def get(self, k: str) -> str | None:
        return self.kv.get(k)

    def set(self, k: str, v: str, **_kw: Any) -> None:
        self.kv[k] = v

    def delete(self, k: str) -> None:
        self.kv.pop(k, None)

    def lpush(self, k: str, v: str) -> None:
        self.lists.setdefault(k, []).insert(0, v)

    def ltrim(self, k: str, start: int, end: int) -> None:
        self.lists[k] = self.lists.get(k, [])[start : end + 1]

    def lrange(self, k: str, start: int, end: int) -> list[str]:
        return self.lists.get(k, [])[start : end + 1]

    def expire(self, _k: str, _s: int) -> None:
        pass

    def hget(self, k: str, f: str) -> str | None:
        return self.hashes.get(k, {}).get(f)

    def hset(self, k: str, f: str, v: str) -> None:
        self.hashes.setdefault(k, {})[f] = v

    def hdel(self, k: str, f: str) -> None:
        self.hashes.get(k, {}).pop(f, None)

    def hgetall(self, k: str) -> dict[str, str]:
        return dict(self.hashes.get(k, {}))


def _squeeze_long_bars() -> tuple[DailyBar, ...]:
    base_dt = datetime(2026, 11, 1, 9, 0, tzinfo=UTC)
    bars: list[DailyBar] = []
    for i in range(45):
        px = 100.0 + (0.1 if i % 2 == 0 else -0.1)
        bars.append(
            DailyBar(
                ts=base_dt + timedelta(days=i),
                open=px - 0.5,
                high=px + 1.5,
                low=px - 1.5,
                close=px,
                volume=1000.0,
            )
        )
    for i in range(45, 59):
        bars.append(
            DailyBar(
                ts=base_dt + timedelta(days=i),
                open=100.0,
                high=100.3,
                low=99.7,
                close=100.1,
                volume=600.0,
            )
        )
    bars.append(
        DailyBar(
            ts=base_dt + timedelta(days=59),
            open=100.2,
            high=104.5,
            low=100.0,
            close=104.0,
            volume=3500.0,
        )
    )
    return tuple(bars)


def test_evaluate_swing_event_catalyst_gate_branches() -> None:
    ok = evaluate_swing_event_catalyst_gate(
        {"event_catalyst_supported": True, "event_alignment": "supports"}
    )
    assert ok.allow_delivery is True
    assert ok.reason_code == "event_catalyst_confirmed"

    no_cat = evaluate_swing_event_catalyst_gate(
        {
            "event_catalyst_supported": False,
            "event_alignment": "none",
            "reject_reason_ru": "Нет новостных драйверов",
        }
    )
    assert no_cat.allow_delivery is False
    assert no_cat.reason_code == "no_event_catalyst"
    assert "Нет новостных" in no_cat.reason_ru

    contra = evaluate_swing_event_catalyst_gate(
        {
            "event_catalyst_supported": True,
            "event_alignment": "contradicts",
            "reject_reason_ru": "Риторика ЦБ против лонга",
        }
    )
    assert contra.allow_delivery is False
    assert contra.reason_code == "event_contradicts_direction"

    unavail_closed = evaluate_swing_event_catalyst_gate({}, fail_closed=True)
    assert unavail_closed.allow_delivery is False
    assert unavail_closed.reason_code == "event_gate_unavailable"

    unavail_open = evaluate_swing_event_catalyst_gate({}, fail_closed=False)
    assert unavail_open.allow_delivery is True

    disabled = evaluate_swing_event_catalyst_gate({}, gate_enabled=False)
    assert disabled.allow_delivery is True
    assert disabled.reason_code == "event_gate_disabled"


def test_format_swing_reasons_html_appends_upcoming_events() -> None:
    res = SwingLlmAnalysisResult(
        idea_summary_ru="Покупатели возвращаются.",
        reasons_summary_ru="Спрос поддержан отчётом компании.",
        upcoming_events_impact_ru="30.12 ожидается недельная инфляция Росстата.",
        has_catalyst=True,
        event_catalyst_supported=True,
        event_alignment="supports",
    )
    out = format_swing_reasons_html(res)
    assert "Спрос поддержан отчётом компании." in out
    assert "Предстоящие события: 30.12 ожидается недельная инфляция Росстата." in out


def test_enrich_swing_candidate_always_fetches_web_macro_and_calendar() -> None:
    captured_ctx: list[SwingLlmContext] = []
    web_search_calls: list[str] = []

    class _PrimaryNews:
        def get_recent_news(self, ticker: str, **_kw: Any):
            return (
                NewsArticle(
                    title="Сбербанк сообщил о росте прибыли за 11 месяцев",
                    summary="Прибыль выросла на 10% г/г",
                    source="РБК",
                    url="https://rbc.ru/sber",
                    ticker=ticker,
                ),
            )

    class _WebFallback:
        def get_recent_news(self, *_a: Any, **_kw: Any):
            return ()

        def search_swing_macro_and_events(self, *, ticker: str, **_kw: Any):
            web_search_calls.append(ticker)
            return (
                NewsArticle(
                    title=f"Мировой фон и предстоящие события ({ticker})",
                    summary="На следующей неделе ожидается публикация инфляции и решение по ставке.",
                    source="Веб-поиск",
                    url="https://example.com/macro",
                    ticker=ticker,
                ),
            )

    class _Analyzer:
        def is_news_relevant(self, *_a: Any) -> bool:
            return True

        def analyze_swing_signal(self, ctx: SwingLlmContext):
            captured_ctx.append(ctx)
            return SwingLlmAnalysisResult(
                idea_summary_ru="Уверенное восстановление спроса на фоне отчётности.",
                reasons_summary_ru="Рост прибыли поддерживает котировки.",
                risk_summary_ru="Риск ужесточения риторики ЦБ.",
                has_catalyst=True,
                event_catalyst_supported=True,
                event_alignment="supports",
                upcoming_events_impact_ru="Ожидается публикация инфляции.",
                model_used="gemini-pro-latest",
                tokens_used=500,
            )

    uc = SignalLlmEnrichmentUseCase(
        news_provider=_PrimaryNews(),
        fallback_news_providers=(_WebFallback(),),
        llm_analyzer=_Analyzer(),  # type: ignore[arg-type]
        market_regime_provider=lambda: "Восходящий фон — покупки по откатам",
        global_quotes_provider=lambda: "Brent: 88.2 (+1.1%) · Золото: 3646 (+0.8%)",
        calendar_provider=lambda: ("30.12: Недельная инфляция Росстата",),
        use_llm_news_gatekeeper=False,
        cooldown_seconds=0,
    )
    cand = SwingCandidate(
        ticker="SBER",
        instrument_id="SBER_TQBR",
        signal_type="swing_volatility_squeeze_breakout_long",
        direction="long",
        entry_low=299.0,
        entry_high=301.0,
        entry_mid=300.0,
        stop_price=290.0,
        tp1_price=310.0,
        tp2_price=320.0,
        daily_atr_pct=1.8,
        potential_pct=6.6,
        risk_reward=2.0,
        confluence_score=4,
        confluence_reasons_ru=("Сжатие и пробой",),
        carry_note_ru="",
        holding_window_ru="3–10 дн.",
        detected_at=datetime(2026, 12, 28, 12, 0, tzinfo=UTC),
    )
    meta = uc.enrich_swing_candidate(cand)
    assert web_search_calls == ["SBER"]
    assert len(captured_ctx) == 1
    ctx = captured_ctx[0]
    assert "Восходящий фон" in ctx.market_regime_summary_ru
    assert "Brent: 88.2" in ctx.global_quotes_summary_ru
    assert ctx.upcoming_calendar_events_ru == ("30.12: Недельная инфляция Росстата",)
    assert "решение по ставке" in ctx.web_macro_context_ru
    assert meta["event_catalyst_supported"] is True
    assert meta["event_alignment"] == "supports"
    assert "Ожидается публикация инфляции" in meta["upcoming_events_impact_ru"]


def test_gemini_analyzer_parses_event_gate_fields(monkeypatch) -> None:
    captured_payload: dict[str, Any] = {}

    class _Resp:
        status_code = 200
        extensions = {"gemini_model": "gemini-pro-latest"}

        def json(self):
            return {
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {
                                    "text": json.dumps(
                                        {
                                            "idea_summary_ru": "Технический выход вверх.",
                                            "reasons_summary_ru": "Значимых новостей нет.",
                                            "upcoming_events_impact_ru": "",
                                            "has_catalyst": False,
                                            "event_catalyst_supported": False,
                                            "event_alignment": "none",
                                            "reject_reason_ru": "Нет мировых или предстоящих событий для движения.",
                                            "risk_summary_ru": "Высокий риск ложного движения.",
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

    analyzer = GeminiLlmAnalyzer(api_key="fake-key")
    monkeypatch.setattr(
        analyzer,
        "_post_with_fallback",
        lambda _url, payload: captured_payload.update(payload) or _Resp(),
    )
    res = analyzer.analyze_swing_signal(
        SwingLlmContext(
            ticker="SBER",
            signal_type="swing_vcp_breakout_long",
            direction="long",
            market_regime_summary_ru="Боковик",
            global_quotes_summary_ru="Brent: 88.2",
            upcoming_calendar_events_ru=("30.12: Недельная инфляция",),
            web_macro_context_ru="Крупных событий не найдено.",
        )
    )
    assert res is not None
    assert res.event_catalyst_supported is False
    assert res.event_alignment == "none"
    assert "Нет мировых" in res.reject_reason_ru
    prompt_text = captured_payload["contents"][0]["parts"][0]["text"]
    assert "МАКРО-РЕЖИМ И ГЛОБАЛЬНЫЕ РЫНКИ:" in prompt_text
    assert "ПРЕДСТОЯЩИЕ ЗНАЧИМЫЕ СОБЫТИЯ (КАЛЕНДАРЬ):" in prompt_text
    assert "АКТУАЛЬНАЯ ОБСТАНОВКА И НОВОСТИ ИЗ ИНТЕРНЕТА:" in prompt_text


def test_run_swing_scan_once_enforces_event_catalyst_gate(monkeypatch) -> None:
    rc = _MemRedis()
    rc.kv[svc.KEY_MOEX_PRICES] = json.dumps({"SBER_TQBR": {"last": 104.0, "volume": 1000000}})
    monkeypatch.setenv("SWING_TELEGRAM_MESSAGE_THREAD_ID", "5367")
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test_tok")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "-1001")
    monkeypatch.setattr(svc, "fetch_moex_iss_daily_bars", lambda *_a, **_kw: _squeeze_long_bars())
    monkeypatch.setattr(svc, "ensure_tinvest_shortable_snapshot", lambda _rc: None)
    monkeypatch.setattr(svc, "_load_or_refresh_swing_winrates", lambda _rc: {})
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.clickhouse_swing_store.ClickHouseSwingStore.upsert_outcome",
        lambda *_a, **_kw: None,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.redis_audience_analytics.track_published_topic_post",
        lambda **_kw: None,
    )

    sent_calls: list[dict[str, Any]] = []

    class _FakeHttp:
        def post(self, _url: str, *, json: dict[str, Any]) -> Any:  # noqa: A002
            sent_calls.append(json)
            return SimpleNamespace(status_code=200, json=lambda: {"ok": True, "result": {"message_id": 901}})

        def close(self) -> None:
            return None

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        _FakeHttp,
    )

    llm_calls = 0
    llm_response: dict[str, Any] = {
        "idea_summary_ru": "Пробой узкого диапазона.",
        "reasons_html": "Значимых событий нет.",
        "risk_summary_ru": "Риск отката.",
        "event_catalyst_supported": False,
        "event_alignment": "none",
        "reject_reason_ru": "Нет мировых событий.",
    }

    class _FakeLlmSvc:
        def enrich_swing_candidate(self, _cand: Any, *, positioning_note_ru: str = ""):
            nonlocal llm_calls
            llm_calls += 1
            return dict(llm_response)

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.signal_llm_factory.get_global_llm_service",
        lambda: _FakeLlmSvc(),
    )

    # 1. No event catalyst -> BLOCKED from Telegram, stays in Shadow, logged to Redis
    r_blocked = svc.run_swing_scan_once(
        rc=rc,
        send=True,
        approved_strategies=frozenset({"swing_volatility_squeeze_breakout_long"}),
        event_catalyst_gate=True,
    )
    assert r_blocked["sent"] == 0
    assert r_blocked["skipped_no_event_catalyst"] == 1
    assert len(sent_calls) == 0
    assert len(svc.RedisSwingStore(rc).list_active_swings()) == 0
    assert len(rc.lrange(svc.KEY_SWING_EVENT_GATE_LOG, 0, 10)) == 1
    assert llm_calls == 1

    # 2. LLM unavailable (empty dict) with fail-closed -> BLOCKED
    llm_response = {}
    r_unavail = svc.run_swing_scan_once(
        rc=rc,
        send=True,
        approved_strategies=frozenset({"swing_volatility_squeeze_breakout_long"}),
        event_catalyst_gate=True,
    )
    assert r_unavail["sent"] == 0
    assert r_unavail["skipped_no_event_catalyst"] == 1
    assert len(sent_calls) == 0
    assert llm_calls == 2

    # 3. Confirmed event catalyst -> SENT exactly once with single LLM call (no double call!)
    llm_response = {
        "idea_summary_ru": "Пробой на фоне сильного отчёта.",
        "reasons_html": "Прибыль выросла выше ожиданий.",
        "risk_summary_ru": "Риск фиксации прибыли.",
        "event_catalyst_supported": True,
        "event_alignment": "supports",
        "upcoming_events_impact_ru": "Ожидается недельная инфляция.",
    }
    r_sent = svc.run_swing_scan_once(
        rc=rc,
        send=True,
        approved_strategies=frozenset({"swing_volatility_squeeze_breakout_long"}),
        event_catalyst_gate=True,
    )
    assert r_sent["sent"] == 1
    assert r_sent["skipped_no_event_catalyst"] == 0
    assert len(sent_calls) == 1
    assert llm_calls == 3  # exactly +1, reused precomputed_llm in _send_swing_alert!
    assert "Прибыль выросла выше ожиданий." in sent_calls[0]["text"]
