"""Tests for routing automatic breaking news alerts to the Alerts topic (thread 3477)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
)
from tinvest_signal_engine.services import shadow_evaluator as se


def _clear_routing_env(monkeypatch: Any) -> None:
    for key in (
        "BREAKING_NEWS_TELEGRAM_BOT_TOKEN",
        "BREAKING_NEWS_TELEGRAM_CHAT_ID",
        "BREAKING_NEWS_TELEGRAM_MESSAGE_THREAD_ID",
        "SESSION_ALERT_TELEGRAM_BOT_TOKEN",
        "SESSION_ALERT_TELEGRAM_CHAT_ID",
        "SESSION_ALERT_TELEGRAM_MESSAGE_THREAD_ID",
        "TELEGRAM_BOT_TOKEN",
        "TELEGRAM_CHAT_ID",
        "TELEGRAM_MESSAGE_THREAD_ID",
    ):
        monkeypatch.delenv(key, raising=False)


def test_resolve_breaking_news_target_prefers_alerts_then_override_then_fallback(
    monkeypatch: Any,
) -> None:
    _clear_routing_env(monkeypatch)
    secrets = {
        "TELEGRAM_BOT_TOKEN": "main_tok",
        "TELEGRAM_CHAT_ID": "-1004267529507",
        "TELEGRAM_MESSAGE_THREAD_ID": "3476",
        "SESSION_ALERT_TELEGRAM_BOT_TOKEN": "macro_tok",
        "SESSION_ALERT_TELEGRAM_CHAT_ID": "-1004267529507",
        "SESSION_ALERT_TELEGRAM_MESSAGE_THREAD_ID": "3477",
    }
    monkeypatch.setattr(
        "tinvest_signal_engine.config.load_secret",
        lambda name, **_kw: secrets.get(name),
    )
    assert se._resolve_breaking_news_telegram_target() == (  # noqa: SLF001
        "macro_tok",
        "-1004267529507",
        3477,
    )

    # Explicit BREAKING_NEWS_* overrides Alerts topic
    monkeypatch.setenv("BREAKING_NEWS_TELEGRAM_MESSAGE_THREAD_ID", "9999")
    monkeypatch.setenv("BREAKING_NEWS_TELEGRAM_BOT_TOKEN", "bn_tok")
    assert se._resolve_breaking_news_telegram_target() == (  # noqa: SLF001
        "bn_tok",
        "-1004267529507",
        9999,
    )

    # Fallback to TELEGRAM_* when neither override nor SESSION_ALERT_* is configured
    _clear_routing_env(monkeypatch)
    secrets_main_only = {
        "TELEGRAM_BOT_TOKEN": "main_tok",
        "TELEGRAM_CHAT_ID": "-1004267529507",
        "TELEGRAM_MESSAGE_THREAD_ID": "3476",
    }
    monkeypatch.setattr(
        "tinvest_signal_engine.config.load_secret",
        lambda name, **_kw: secrets_main_only.get(name),
    )
    assert se._resolve_breaking_news_telegram_target() == (  # noqa: SLF001
        "main_tok",
        "-1004267529507",
        3476,
    )


def test_dispatch_breaking_news_sends_to_alerts_topic_with_12h_window_and_no_buttons(
    monkeypatch: Any,
) -> None:
    _clear_routing_env(monkeypatch)
    secrets = {
        "TELEGRAM_BOT_TOKEN": "main_tok",
        "TELEGRAM_CHAT_ID": "-1004267529507",
        "TELEGRAM_MESSAGE_THREAD_ID": "3476",
        "SESSION_ALERT_TELEGRAM_BOT_TOKEN": "macro_tok",
        "SESSION_ALERT_TELEGRAM_CHAT_ID": "-1004267529507",
        "SESSION_ALERT_TELEGRAM_MESSAGE_THREAD_ID": "3477",
    }
    monkeypatch.setattr(
        "tinvest_signal_engine.config.load_secret",
        lambda name, **_kw: secrets.get(name),
    )

    seen_calls: list[tuple[str, dict[str, Any]]] = []
    seen_max_age: list[float | None] = []

    fresh_cluster = NewsCluster(
        cluster_id="c-fresh",
        title="ЦБ РФ дал жёсткий сигнал по ставке",
        summary="",
        published_at=datetime.now(tz=UTC) - timedelta(minutes=10),
        category=NewsEventCategory.CBR_RATE_FX,
        sentiment="NEGATIVE",
        impact_score=92,
        tickers=("IMOEX",),
        sources=("CBR",),
    )

    class _FakeHub:
        def __init__(self, _rc: Any) -> None:
            return None

        def recent_clusters(
            self,
            *,
            limit: int = 25,
            min_impact: int = 65,
            max_age_hours: float | None = None,
        ) -> tuple[NewsCluster, ...]:
            del limit, min_impact
            seen_max_age.append(max_age_hours)
            return (fresh_cluster,)

    class _FakeProfileStore:
        def __init__(self, _rc: Any) -> None:
            return None

        def load(self) -> Any:
            from tinvest_signal_engine.domain.trader_profile import TraderProfile

            return TraderProfile()

    class _FakeHttp:
        def post(self, url: str, *, json: dict[str, Any]) -> Any:  # noqa: A002
            seen_calls.append((url, json))
            return SimpleNamespace(status_code=200)

        def close(self) -> None:
            return None

    class _FakeRedis:
        def get(self, _k: str) -> None:
            return None

        def smembers(self, _k: str) -> set[str]:
            return set()

        def sadd(self, *_args: Any) -> None:
            return None

        def expire(self, *_args: Any) -> None:
            return None

        def incr(self, *_args: Any) -> int:
            return 1

    monkeypatch.setattr(se, "RedisNewsHubStore", _FakeHub)
    monkeypatch.setattr(se, "RedisTraderProfileStore", _FakeProfileStore)
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        _FakeHttp,
    )

    sent = se.dispatch_breaking_news_once(_FakeRedis())
    assert sent == 1
    assert seen_max_age == [1.0]
    assert len(seen_calls) == 1
    url, payload = seen_calls[0]
    assert "/botmacro_tok/sendMessage" in url
    assert payload["chat_id"] == "-1004267529507"
    assert payload["message_thread_id"] == 3477
    assert "reply_markup" not in payload
    assert payload["text"].startswith("<b>ЦБ РФ дал жёсткий сигнал по ставке</b>\n")
    assert "Срочная новость" not in payload["text"]
    assert "ЦБ и ставка" not in payload["text"]
