"""Unit tests for H-017 reliability fixes and H-015 LLM tier routing."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock, patch

import httpx

from tinvest_signal_engine.adapters import telegram_position_cards
from tinvest_signal_engine.adapters.gemini_analyzer import GeminiLlmAnalyzer
from tinvest_signal_engine.adapters.news_hub import MultiSourceNewsPoller, NewsFeedSpec
from tinvest_signal_engine.domain.llm_budget import parse_lightweight_signal_types
from tinvest_signal_engine.domain.signal_llm import LlmSignalContext
from tinvest_signal_engine.domain.weekend_quiz import WeekendQuizQuestion
from tinvest_signal_engine.services.weekend_quiz_service import (
    KEY_QUIZ_ACTIVE,
    check_and_resolve_due_quiz_once,
)


class _FakeRedis:
    def __init__(self, initial: dict[str, str] | None = None) -> None:
        self.data: dict[str, str] = dict(initial or {})
        self.hashes: dict[str, dict[str, str]] = {}
        self.zsets: dict[str, dict[str, float]] = {}

    def get(self, key: str) -> str | None:
        return self.data.get(key)

    def set(self, key: str, value: str, ex: int | None = None) -> bool:
        del ex
        self.data[key] = value
        return True

    def hgetall(self, key: str) -> dict[str, str]:
        return dict(self.hashes.get(key, {}))

    def hset(self, key: str, field: str, value: str) -> int:
        self.hashes.setdefault(key, {})[field] = value
        return 1

    def zincrby(self, key: str, amount: int, member: str) -> float:
        bucket = self.zsets.setdefault(key, {})
        bucket[member] = bucket.get(member, 0.0) + amount
        return bucket[member]

    def zrevrange(self, key: str, start: int, end: int, withscores: bool = False) -> list[Any]:
        bucket = self.zsets.get(key, {})
        items = sorted(bucket.items(), key=lambda kv: kv[1], reverse=True)
        sliced = items[start : end + 1]
        if withscores:
            return sliced
        return [k for k, _ in sliced]


def _make_quiz(resolve_at: datetime, *, message_id: int | None = 42) -> WeekendQuizQuestion:
    created = resolve_at - timedelta(hours=1)
    return WeekendQuizQuestion(
        quiz_id="qtest1",
        created_at=created.isoformat(),
        resolve_at=resolve_at.isoformat(),
        anonymized_prompt_html="prompt",
        real_ticker="SBER",
        signal_type="volume_spike",
        entry_price=280.0,
        ret_30m_pct=0.8,
        correct_choice="long",
        status="OPEN",
        chat_id="-1001",
        message_id=message_id,
        message_thread_id=3476,
    )


def test_quiz_stale_over_24h_expires_without_http() -> None:
    now = datetime(2026, 12, 28, 18, 0, tzinfo=UTC)
    q = _make_quiz(now - timedelta(hours=25))
    rc = _FakeRedis({KEY_QUIZ_ACTIVE: json.dumps(q.to_dict())})

    with patch("tinvest_signal_engine.adapters.delivery_senders.telegram_http_client") as mock_cli:
        resolved = check_and_resolve_due_quiz_once(rc, telegram_token="tok", now=now)

    assert resolved is False
    mock_cli.assert_not_called()
    stored = json.loads(rc.get(KEY_QUIZ_ACTIVE) or "{}")
    assert stored["status"] == "EXPIRED"


def test_quiz_http_400_retries_without_reply_to_and_succeeds() -> None:
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    q = _make_quiz(now - timedelta(minutes=5), message_id=777)
    rc = _FakeRedis({KEY_QUIZ_ACTIVE: json.dumps(q.to_dict())})

    calls: list[dict[str, Any]] = []

    class _FakeClient:
        def post(self, url: str, json: dict[str, Any]) -> httpx.Response:
            calls.append(dict(json))
            if len(calls) == 1:
                return httpx.Response(400, json={"ok": False, "description": "message to reply not found"})
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 999}})

        def close(self) -> None:
            pass

    with patch("tinvest_signal_engine.adapters.delivery_senders.telegram_http_client", return_value=_FakeClient()):
        resolved = check_and_resolve_due_quiz_once(rc, telegram_token="tok", now=now)

    assert resolved is True
    assert len(calls) == 2
    assert calls[0]["reply_to_message_id"] == 777
    assert "reply_to_message_id" not in calls[1]
    stored = json.loads(rc.get(KEY_QUIZ_ACTIVE) or "{}")
    assert stored["status"] == "RESOLVED"


def test_quiz_persistent_http_400_marks_failed_delivery() -> None:
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    q = _make_quiz(now - timedelta(minutes=5), message_id=777)
    rc = _FakeRedis({KEY_QUIZ_ACTIVE: json.dumps(q.to_dict())})

    class _FakeClient:
        def post(self, url: str, json: dict[str, Any]) -> httpx.Response:
            del url, json
            return httpx.Response(400, json={"ok": False, "description": "chat not found"})

        def close(self) -> None:
            pass

    with patch("tinvest_signal_engine.adapters.delivery_senders.telegram_http_client", return_value=_FakeClient()):
        resolved = check_and_resolve_due_quiz_once(rc, telegram_token="tok", now=now)

    assert resolved is False
    stored = json.loads(rc.get(KEY_QUIZ_ACTIVE) or "{}")
    assert stored["status"] == "FAILED_DELIVERY"


def test_dagster_max_runtime_tags_raised_to_600() -> None:
    from tinvest_signal_engine import futures_orchestration_defs as fod

    assert fod.ruble_daily_positions_job.tags["dagster/max_runtime"] == "600"
    assert fod.daily_channel_performance_dashboard_job.tags["dagster/max_runtime"] == "600"
    assert fod.refresh_pattern_stats_job.tags["dagster/max_runtime"] == "600"


def test_news_poller_fetch_one_retries_on_transient_errors() -> None:
    for exc_cls in (httpx.ReadError, httpx.RemoteProtocolError):
        attempts = 0

        class _FlakyClient:
            def get(self, url: str, headers: dict[str, str] | None = None) -> httpx.Response:
                nonlocal attempts
                del url, headers
                attempts += 1
                if attempts == 1:
                    raise exc_cls("transient drop")
                return httpx.Response(200, text="<rss></rss>")

        poller = MultiSourceNewsPoller(store=MagicMock(), client=_FlakyClient())  # type: ignore[arg-type]
        spec = NewsFeedSpec("Fed", "https://example.com/feed.xml", use_proxy=True)
        with patch("tinvest_signal_engine.adapters.news_hub.time.sleep"):
            _, resp, err = poller._fetch_one(spec)

        assert attempts == 2
        assert err is None
        assert resp is not None and resp.status_code == 200


def test_send_position_card_retries_plain_caption_on_http_400() -> None:
    calls: list[dict[str, Any]] = []

    class _FakeClient:
        def post(self, url: str, data: dict[str, Any], files: dict[str, Any] | None = None) -> httpx.Response:
            del files
            req = httpx.Request("POST", url)
            calls.append(dict(data))
            if len(calls) == 1:
                return httpx.Response(400, json={"ok": False, "description": "can't parse entities"}, request=req)
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 10}}, request=req)

    payload = {"commodity": "usd_rub"}
    with (
        patch.object(telegram_position_cards, "render_asset_positions_html", return_value="<b>USD/RUB</b>"),
        patch.object(telegram_position_cards, "render_asset_positions_png", return_value=b"png"),
        patch.object(telegram_position_cards, "_send_llm_analysis_reply"),
    ):
        telegram_position_cards.send_position_card(
            client=_FakeClient(),
            bot_token="tok",
            chat_id="-1001",
            message_thread_id=3476,
            payload=payload,
        )

    assert len(calls) == 2
    assert calls[0]["parse_mode"] == "HTML"
    assert "parse_mode" not in calls[1]
    assert calls[1]["caption"] == "USD/RUB"


def test_parse_lightweight_signal_types_and_gemini_tier_routing() -> None:
    light = parse_lightweight_signal_types(" Volume_Spike, aggressive_trade_burst , , OBI_DYNAMICS ")
    assert light == frozenset({"volume_spike", "aggressive_trade_burst", "obi_dynamics"})
    assert parse_lightweight_signal_types(None) == frozenset()
    assert parse_lightweight_signal_types("") == frozenset()

    posted: list[tuple[str, dict[str, Any]]] = []

    class _FakeResponse:
        status_code = 200
        extensions: dict[str, Any] = {}

        def json(self) -> dict[str, Any]:
            return {
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {
                                    "text": json.dumps(
                                        {
                                            "has_catalyst": False,
                                            "catalyst_summary": "Без новостей",
                                            "reaction_type": "MOMENTUM_FLOW",
                                            "trade_bias": "LONG",
                                            "suggested_action": "WAIT_CONFIRMATION",
                                            "risk_factor": "Волатильность",
                                            "invalidation_level": "100",
                                            "market_context_summary": "Контекст",
                                            "confidence_score": 0.6,
                                            "orderflow_interpretation": "Покупки",
                                        }
                                    )
                                }
                            ]
                        }
                    }
                ],
                "usageMetadata": {"totalTokenCount": 120},
            }

    def _fake_post(url: str, payload: dict[str, Any], **kwargs: Any) -> _FakeResponse:
        del kwargs
        posted.append((url, payload))
        return _FakeResponse()

    analyzer = GeminiLlmAnalyzer(
        api_key="fake-key",
        gatekeeper_model="gemini-flash-test",
        analyzer_model="gemini-pro-test",
        client=MagicMock(),
        lightweight_signal_types=light,
    )
    with patch.object(analyzer, "_post_with_fallback", side_effect=_fake_post):
        res_light = analyzer.analyze_signal(LlmSignalContext(ticker="SBER", signal_type="volume_spike"))
        res_heavy = analyzer.analyze_signal(LlmSignalContext(ticker="SBER", signal_type="confirmed_impulse_long"))

    assert res_light is not None and res_light.model_used == "gemini-flash-test"
    assert res_heavy is not None and res_heavy.model_used == "gemini-pro-test"
    assert "gemini-flash-test:generateContent" in posted[0][0]
    assert posted[0][1]["generationConfig"]["maxOutputTokens"] == 1024
    assert "gemini-pro-test:generateContent" in posted[1][0]
    assert posted[1][1]["generationConfig"]["maxOutputTokens"] == 1400
