"""Regression tests: suppress trading buttons on session/info alerts & localize news categories."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from tinvest_signal_engine.adapters.delivery_senders import ConfiguredDeliverySender
from tinvest_signal_engine.application.breaking_news_alerts import (
    select_breaking_news_alerts,
)
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    news_category_label_ru,
)
from tinvest_signal_engine.domain.telegram_callbacks import build_signal_action_keyboard
from tinvest_signal_engine.domain.trader_profile import TraderProfile
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.sinks import TelegramAlertSink


class _FakeResponse:
    def __init__(self) -> None:
        self.status_code = 200
        self.text = '{"ok": true, "result": {"message_id": 42}}'

    def json(self) -> dict[str, Any]:
        return {"ok": True, "result": {"message_id": 42}}

    def raise_for_status(self) -> None:
        return None


class _RecordingClient:
    def __init__(self) -> None:
        self.payloads: list[dict[str, Any]] = []

    def post(self, url: str, json: dict[str, Any]) -> _FakeResponse:  # noqa: A002
        assert url.endswith("/sendMessage")
        self.payloads.append(json)
        return _FakeResponse()

    def close(self) -> None:
        return None


def _make_signal(
    *,
    signal_type: str,
    ticker: str,
    class_code: str,
    payload: dict[str, Any] | None = None,
) -> TriggerSignal:
    return TriggerSignal(
        signal_id=f"sig-{signal_type}-{ticker}",
        detected_at=datetime(2026, 12, 20, 7, 0, tzinfo=UTC),
        instrument_id=f"{ticker}_{class_code}",
        ticker=ticker,
        class_code=class_code,
        alias=ticker.lower(),
        source_event_type="test",
        signal_type=signal_type,
        severity=1,
        metric_value=0.0,
        baseline_value=0.0,
        z_score=0.0,
        window_seconds=60,
        summary="Test alert",
        payload=payload or {"telegram_html": "<b>Test</b>"},
    )


def test_session_and_informational_alerts_never_attach_action_keyboard() -> None:
    client = _RecordingClient()
    sink = TelegramAlertSink(bot_token="tok", chat_id="123", client=client)

    sink.send(_make_signal(signal_type="market_session_open", ticker="SESSIONS", class_code="SESSION"))
    sink.send(_make_signal(signal_type="market_session_close", ticker="MOEX", class_code="TQBR"))
    sink.send(
        _make_signal(
            signal_type="daily_futures_position_report",
            ticker="SIH7",
            class_code="SPBFUT",
            payload={
                "trading_day": "2026-12-18",
                "previous_day": "2026-12-17",
                "products": [],
                "source_url": "https://www.shfe.com.cn/",
            },
        )
    )
    sink.send(
        _make_signal(
            signal_type="custom_alert",
            ticker="SBER",
            class_code="TQBR",
            payload={"delivery_channel": "session", "telegram_html": "<b>Session</b>"},
        )
    )

    assert len(client.payloads) == 4
    for body in client.payloads:
        assert "reply_markup" not in body


def test_attach_action_keyboard_flag_and_real_trading_signal_preserved() -> None:
    disabled_client = _RecordingClient()
    disabled_sink = TelegramAlertSink(
        bot_token="tok",
        chat_id="123",
        client=disabled_client,
        attach_action_keyboard=False,
    )
    assert disabled_sink.attach_action_keyboard is False
    disabled_sink.send(_make_signal(signal_type="bull_trap_short", ticker="SBER", class_code="TQBR"))
    assert "reply_markup" not in disabled_client.payloads[0]

    enabled_client = _RecordingClient()
    enabled_sink = TelegramAlertSink(
        bot_token="tok",
        chat_id="123",
        client=enabled_client,
        attach_action_keyboard=True,
    )
    assert enabled_sink.attach_action_keyboard is True
    enabled_sink.send(_make_signal(signal_type="bull_trap_short", ticker="SBER", class_code="TQBR"))
    markup = enabled_client.payloads[0].get("reply_markup")
    assert isinstance(markup, dict)
    callbacks = [
        btn["callback_data"]
        for row in markup["inline_keyboard"]
        for btn in row
    ]
    assert "sig:chart:SBER" in callbacks
    assert "sig:pivot:SBER" in callbacks
    assert "sig:atr:SBER" in callbacks


def test_delivery_sender_disables_keyboard_only_for_session_alerts(monkeypatch: Any) -> None:
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.load_secret",
        lambda *_args, **_kwargs: None,
    )
    settings = RuntimeSettings.from_env()
    sender = ConfiguredDeliverySender(settings)
    try:
        session_sink = sender._current_telegram_sink(session_alert=True)  # noqa: SLF001
        main_sink = sender._current_telegram_sink(session_alert=False)  # noqa: SLF001
        try:
            assert session_sink.attach_action_keyboard is False
            assert main_sink.attach_action_keyboard is True
        finally:
            session_sink.close()
            main_sink.close()
    finally:
        sender.close()


def test_non_tradable_tickers_return_no_action_keyboard() -> None:
    for ticker in ("SESSIONS", "SESSION", "MARKET", "ALL", "DAILY", "REPORT"):
        assert build_signal_action_keyboard(ticker) is None
    assert build_signal_action_keyboard("SBER") is not None


def test_breaking_news_uses_russian_category_labels() -> None:
    assert news_category_label_ru(NewsEventCategory.M_AND_A_SPO) == "Сделки / SPO"
    assert news_category_label_ru("CBR_RATE_FX") == "ЦБ и ставка"
    assert news_category_label_ru("UNKNOWN_ENUM") == "Рынок"

    now = datetime(2026, 12, 20, 7, 32, tzinfo=UTC)
    cluster = NewsCluster(
        cluster_id="mna-1",
        title="МТС одобрил сделку свыше 30 млрд рублей",
        summary="",
        published_at=now,
        category=NewsEventCategory.M_AND_A_SPO,
        sentiment="MIXED",
        impact_score=90,
        tickers=("MTSS",),
        sources=("Interfax", "Prime"),
    )
    selected = select_breaking_news_alerts(
        [cluster],
        moex_prices={},
        trader_profile=TraderProfile(),
        already_sent_ids=set(),
        hourly_sent_count=0,
        now=now,
    )
    assert len(selected) == 1
    msg = selected[0].message_html
    assert msg.startswith("<b>МТС одобрил сделку свыше 30 млрд рублей</b>\n")
    assert "Срочная новость" not in msg
    assert "Высокая важность" not in msg
    assert "M_AND_A_SPO" not in msg
