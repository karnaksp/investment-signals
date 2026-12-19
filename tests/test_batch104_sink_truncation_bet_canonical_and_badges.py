"""Batch 104 tests: HTML-safe TelegramAlertSink truncation, canonical /bet settlement & Russian badges."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import re
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from tinvest_signal_engine.domain.market_games import PredictionRound
from tinvest_signal_engine.domain.signal_llm import AssetPositionAnalysisResult, format_position_analysis_html
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.services import shadow_evaluator
from tinvest_signal_engine.sinks import TelegramAlertSink

_TAG_RE = re.compile(r"<(/?)(b|strong|i|em|u|ins|s|strike|del|code|pre|a|blockquote|tg-spoiler)(?:\s[^>]*)?>", re.IGNORECASE)


def _tag_stack(text: str) -> list[str]:
    stack: list[str] = []
    for m in _TAG_RE.finditer(text):
        is_close = bool(m.group(1))
        tag = m.group(2).lower()
        if not is_close:
            stack.append(tag)
        else:
            for idx in range(len(stack) - 1, -1, -1):
                if stack[idx] == tag:
                    del stack[idx:]
                    break
    return stack


class _CapturingClient:
    def __init__(self) -> None:
        self.calls: list[dict[str, object]] = []

    def post(self, url: str, *, json: dict[str, object], **kwargs: object) -> SimpleNamespace:
        self.calls.append({"url": url, "json": json})
        return SimpleNamespace(status_code=200, text="ok", raise_for_status=lambda: None, json=lambda: {"ok": True})

    def close(self) -> None:
        pass


def test_telegram_alert_sink_send_message_truncates_html_safely() -> None:
    client = _CapturingClient()
    sink = TelegramAlertSink(bot_token="tok", chat_id="123", client=client)  # type: ignore[arg-type]
    huge_html = "<b>Заголовок</b>\n<i>" + ("текст " * 900) + "</i>"
    assert len(huge_html) > 4096

    sink.send_message(huge_html, parse_mode="HTML")
    assert len(client.calls) == 1
    sent_text = str(client.calls[0]["json"]["text"])  # type: ignore[index]
    assert len(sent_text) <= 4096
    assert sent_text.endswith("</i>")
    assert _tag_stack(sent_text) == []

    # Plain mode slices directly without HTML closing tags
    client.calls.clear()
    sink.send_message("X" * 4500, parse_mode="")
    assert len(str(client.calls[0]["json"]["text"])) == 4096  # type: ignore[index]


def test_telegram_alert_sink_send_signal_truncates_html_without_fallback() -> None:
    client = _CapturingClient()
    sink = TelegramAlertSink(bot_token="tok", chat_id="123", client=client)  # type: ignore[arg-type]
    huge_html = "<b>Сигнал</b>\n<code>" + ("A" * 4500) + "</code>"
    sig = TriggerSignal(
        signal_id="sig-1",
        detected_at=datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc),
        instrument_id="SBER_TQBR",
        ticker="SBER",
        class_code="TQBR",
        alias="SBER",
        source_event_type="trade",
        signal_type="confirmed_impulse_long",
        severity=3,
        metric_value=55.0,
        baseline_value=30.0,
        z_score=2.5,
        window_seconds=300,
        summary="ok",
        payload={"telegram_html": huge_html, "direction": "long"},
    )
    with patch("tinvest_signal_engine.sinks.enrich_signal_for_delivery", side_effect=lambda s: s):
        sink.send(sig)
    assert len(client.calls) == 1
    sent_text = str(client.calls[0]["json"]["text"])  # type: ignore[index]
    assert len(sent_text) <= 4096
    assert sent_text.endswith("</code>")
    assert _tag_stack(sent_text) == []


def test_settle_prediction_rounds_canonical_front_month_and_truncates() -> None:
    expired_at = (datetime.now(tz=timezone.utc) - timedelta(minutes=5)).isoformat()
    votes = {f"u{i}": (f"TraderLongHandle_{i:04d}_MOEX", "up") for i in range(220)}
    rd = PredictionRound(
        round_id="r1",
        ticker="BR",
        start_price=64.0,
        chat_id="999",
        thread_id=7,
        created_at=(datetime.now(tz=timezone.utc) - timedelta(minutes=35)).isoformat(),
        expires_at=expired_at,
        votes=votes,
    )
    prices = {
        "BMF7_SPBFUT": {"last": 65.2},
        "BMG7_SPBFUT": {"last": 61.0},
    }

    class _FakeRedis:
        def get(self, key: str) -> str | None:
            if key == shadow_evaluator.KEY_MOEX_PRICES:
                return json.dumps(prices)
            return None

    saved_rounds: list[PredictionRound] = []
    recorded: list[dict[str, object]] = []

    class _FakeStore:
        def __init__(self, rc: object) -> None:
            pass

        def load_rounds(self) -> list[PredictionRound]:
            return [rd]

        def save(self, rounds: list[PredictionRound]) -> None:
            saved_rounds.extend(rounds)

        def save_rounds(self, rounds: list[PredictionRound]) -> None:
            saved_rounds.extend(rounds)

        def record_score(self, **kwargs: object) -> None:
            recorded.append(kwargs)

    client = _CapturingClient()
    with (
        patch.dict("os.environ", {"TELEGRAM_BOT_TOKEN": "tok"}),
        patch("tinvest_signal_engine.adapters.redis_market_games.RedisMarketGamesStore", _FakeStore),
        patch("tinvest_signal_engine.adapters.delivery_senders.telegram_http_client", return_value=client),
    ):
        settled = shadow_evaluator.settle_prediction_rounds_once(_FakeRedis())

    assert settled == 1
    assert len(client.calls) == 1
    sent_text = str(client.calls[0]["json"]["text"])  # type: ignore[index]
    assert len(sent_text) <= 4096
    assert _tag_stack(sent_text) == []
    # Front-month BMF7 (65.2 > 64.0) settled as UP (+1.88%), NOT back-month BMG7 (61.0)
    assert "65.2" in sent_text
    assert "+1.88%" in sent_text
    assert recorded and all(r["correct"] is True for r in recorded)


@pytest.mark.parametrize(
    ("sentiment", "expected_badge"),
    [
        ("BULLISH", "<b>БЫЧИЙ</b>"),
        ("BEARISH", "<b>МЕДВЕЖИЙ</b>"),
        ("NEUTRAL", "<b>НЕЙТРАЛЬНЫЙ</b>"),
    ],
)
def test_format_position_analysis_html_russian_badges(sentiment: str, expected_badge: str) -> None:
    res = AssetPositionAnalysisResult(
        commodity="gold",
        sentiment=sentiment,
        bias_title="Тест",
        smart_money_summary="Фонды",
        crowd_bias="Розница",
        interpretation="Контекст",
        macro_drivers="Макро",
        actionable_advice="Совет",
        risk_factors="Риск",
    )
    out = format_position_analysis_html(res, commodity_title="Золото")
    assert expected_badge in out
