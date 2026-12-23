"""Unit tests for H-002 1-tap signal feedback inline buttons (zero LLM, spam-guarded)."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

from tinvest_signal_engine.adapters.delivery_senders import ConfiguredDeliverySender
from tinvest_signal_engine.adapters.redis_audience_analytics import (
    RedisAudienceAnalyticsStore,
)
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.domain.audience_analytics import aggregate_audience_dashboard
from tinvest_signal_engine.domain.signal_horizon import SwingCandidate
from tinvest_signal_engine.domain.telegram_callbacks import (
    build_signal_action_keyboard,
    parse_callback_data,
)
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.services import swing_scanner_service as swing_svc
from tinvest_signal_engine.services import trader_copilot_service as copilot_svc
from tinvest_signal_engine.sinks import TelegramAlertSink


class _FakePipeline:
    def __init__(self, redis_obj: _FakeRedis) -> None:
        self._r = redis_obj
        self._ops: list[Any] = []

    def lpush(self, key: str, val: str) -> _FakePipeline:
        self._ops.append(("lpush", key, val))
        return self

    def ltrim(self, key: str, start: int, end: int) -> _FakePipeline:
        self._ops.append(("ltrim", key, start, end))
        return self

    def execute(self) -> list[Any]:
        out: list[Any] = []
        for op in self._ops:
            if op[0] == "lpush":
                lst = self._r.lists.setdefault(op[1], [])
                lst.insert(0, op[2].encode("utf-8"))
                out.append(len(lst))
            elif op[0] == "ltrim":
                lst = self._r.lists.get(op[1], [])
                self._r.lists[op[1]] = lst[op[2] : op[3] + 1]
                out.append(True)
        self._ops.clear()
        return out


class _FakeRedis:
    def __init__(self) -> None:
        self.kv: dict[str, bytes] = {}
        self.lists: dict[str, list[bytes]] = {}
        self.hashes: dict[str, dict[str, bytes]] = {}
        self.ttls: dict[str, int | None] = {}

    def get(self, key: str) -> bytes | None:
        return self.kv.get(key)

    def set(self, key: str, value: str, *, ex: int | None = None, nx: bool = False) -> bool:
        if nx and key in self.kv:
            return False
        self.kv[key] = value.encode("utf-8")
        self.ttls[key] = ex
        return True

    def expire_key(self, key: str) -> None:
        self.kv.pop(key, None)
        self.ttls.pop(key, None)

    def lrange(self, key: str, start: int, end: int) -> list[bytes]:
        lst = self.lists.get(key, [])
        return lst[start:] if end < 0 else lst[start : end + 1]

    def hgetall(self, key: str) -> dict[bytes, bytes]:
        return {k.encode("utf-8"): v for k, v in self.hashes.get(key, {}).items()}

    def pipeline(self) -> _FakePipeline:
        return _FakePipeline(self)

    def scard(self, _key: str) -> int:
        return 0

    def scan_iter(self, match: str = "*", count: int = 100):  # noqa: ARG002
        return iter(())


class _RecordingTelegramClient:
    def __init__(self) -> None:
        self.payloads: list[dict[str, Any]] = []

    def post(self, url: str, *, json: dict[str, Any]) -> Any:  # noqa: A002
        assert url.endswith("/sendMessage")
        self.payloads.append(json)
        return SimpleNamespace(
            status_code=200,
            text='{"ok": true, "result": {"message_id": 777}}',
            json=lambda: {"ok": True, "result": {"message_id": 777}},
            raise_for_status=lambda: None,
        )

    def close(self) -> None:
        return None


def _make_signal(
    *,
    signal_type: str,
    ticker: str = "GDH7",
    class_code: str = "SPBFUT",
    payload: dict[str, Any] | None = None,
) -> TriggerSignal:
    return TriggerSignal(
        signal_id=f"sig-{signal_type}-{ticker}",
        detected_at=datetime(2026, 12, 23, 18, 0, tzinfo=UTC),
        instrument_id=f"{ticker}_{class_code}",
        ticker=ticker,
        class_code=class_code,
        alias=ticker.lower(),
        source_event_type="candle",
        signal_type=signal_type,
        severity=2,
        metric_value=1.0,
        baseline_value=0.5,
        z_score=3.1,
        window_seconds=300,
        summary="test",
        payload=payload or {"telegram_html": "<b>Signal</b>", "price": 3710.0},
    )


def _make_swing_candidate(ticker: str = "SBER") -> SwingCandidate:
    return SwingCandidate(
        ticker=ticker,
        instrument_id=f"{ticker}_TQBR",
        signal_type="swing_vcp_breakout_short",
        direction="short",
        entry_low=299.0,
        entry_high=301.0,
        entry_mid=300.0,
        stop_price=306.0,
        tp1_price=288.0,
        tp2_price=279.0,
        daily_atr_pct=2.1,
        potential_pct=7.0,
        risk_reward=3.5,
        confluence_score=4,
        confluence_reasons_ru=("VCP",),
        carry_note_ru="Шорт: учтите ставку переноса",
        holding_window_ru="2–5 дн.",
        detected_at=datetime(2026, 12, 23, 18, 0, tzinfo=UTC),
    )


def test_feedback_callback_protocol_roundtrip_and_64_byte_guard() -> None:
    for vote in ("take", "watch", "noise"):
        for ticker, expected in (
            ("SBER", "SBER"),
            ("GDH7", "GDH7"),
            ("BTCUSDPERPA", "BTCUSDPERPA"),
            ("A" * 80, "A" * 16),
        ):
            kb = build_signal_action_keyboard(ticker, "long", include_feedback=True)
            assert kb is not None
            rows = kb["inline_keyboard"]
            assert isinstance(rows, list)
            assert len(rows) == 3
            fb_row = rows[2]
            assert [b["text"] for b in fb_row] == ["👍 Взял", "👀 Слежу", "👎 Шум"]
            cb_data = next(b["callback_data"] for b in fb_row if b["callback_data"].startswith(f"sig:fb:{vote}:"))
            assert len(cb_data.encode("utf-8")) <= 64
            parsed = parse_callback_data(cb_data)
            assert parsed is not None
            assert parsed.kind == "sig"
            assert parsed.action == "fb"
            assert parsed.arg1 == vote
            assert parsed.arg2 == expected

    # Default layout stays strictly 2 rows (no feedback row unless enabled)
    kb_default = build_signal_action_keyboard("SBER", "long")
    assert kb_default is not None
    assert len(kb_default["inline_keyboard"]) == 2  # type: ignore[arg-type]

    # Existing sig:* buttons remain intact when feedback row is added
    kb_full = build_signal_action_keyboard("GDH7", "long", include_debrief=True, include_feedback=True)
    assert kb_full is not None
    assert len(kb_full["inline_keyboard"]) == 3  # type: ignore[arg-type]
    flat_cbs = [b["callback_data"] for row in kb_full["inline_keyboard"] for b in row]  # type: ignore[index]
    for expected_cb in (
        "sig:chart:GDH7",
        "sig:ask:GDH7",
        "sig:watch:GDH7",
        "sig:pivot:GDH7",
        "sig:atr:GDH7",
        "sig:debrief:GDH7",
        "sig:fb:take:GDH7",
        "sig:fb:watch:GDH7",
        "sig:fb:noise:GDH7",
    ):
        assert expected_cb in flat_cbs

    # Non-tradable and invalid tickers return None even with include_feedback=True
    for bad_ticker in ("SESSIONS", "SESSION", "MARKET", "ALL", "DAILY", "REPORT", "СБЕР"):
        assert build_signal_action_keyboard(bad_ticker, include_feedback=True) is None

    # Invalid / oversized callbacks rejected
    assert parse_callback_data("sig:fb:take:" + "A" * 60) is None
    assert parse_callback_data("sig:fb:like:SBER") is None
    assert parse_callback_data("sig:fb:take:") is None
    assert parse_callback_data("sig:fb:take:!!!") is None
    assert parse_callback_data("sig:fb:take") is None


def test_sink_and_delivery_sender_respect_flag_and_skip_session_alerts(monkeypatch: Any) -> None:
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.load_secret",
        lambda *_args, **_kwargs: None,
    )
    monkeypatch.delenv("SIGNAL_FEEDBACK_BUTTONS_ENABLED", raising=False)
    assert RuntimeSettings.from_env().signal_feedback_buttons_enabled is False

    monkeypatch.setenv("SIGNAL_FEEDBACK_BUTTONS_ENABLED", "true")
    settings = RuntimeSettings.from_env()
    assert settings.signal_feedback_buttons_enabled is True

    sender = ConfiguredDeliverySender(settings)
    try:
        main_sink = sender._current_telegram_sink(session_alert=False)  # noqa: SLF001
        session_sink = sender._current_telegram_sink(session_alert=True)  # noqa: SLF001
        try:
            assert main_sink.attach_feedback_buttons is True
            assert session_sink.attach_feedback_buttons is False
        finally:
            main_sink.close()
            session_sink.close()
    finally:
        sender.close()

    client = _RecordingTelegramClient()
    sink = TelegramAlertSink(
        bot_token="tok",
        chat_id="-1001",
        client=client,
        attach_action_keyboard=True,
        attach_feedback_buttons=True,
    )
    sink.send(_make_signal(signal_type="bull_trap_short", ticker="GDH7", class_code="SPBFUT"))
    sink.send(_make_signal(signal_type="market_session_open", ticker="SESSIONS", class_code="SESSION"))
    sink.send(_make_signal(signal_type="market_session_close", ticker="MOEX", class_code="TQBR"))
    sink.send(
        _make_signal(
            signal_type="custom_alert",
            ticker="SBER",
            class_code="TQBR",
            payload={"delivery_channel": "session", "telegram_html": "<b>Session</b>"},
        )
    )

    assert len(client.payloads) == 4
    rows = client.payloads[0]["reply_markup"]["inline_keyboard"]
    assert len(rows) == 3
    assert [b["callback_data"] for b in rows[2]] == [
        "sig:fb:take:GDH7",
        "sig:fb:watch:GDH7",
        "sig:fb:noise:GDH7",
    ]
    for session_payload in client.payloads[1:]:
        assert "reply_markup" not in session_payload


def test_swing_alert_attaches_feedback_row_when_flag_enabled(monkeypatch: Any) -> None:
    client_on = _RecordingTelegramClient()
    monkeypatch.setenv("SIGNAL_FEEDBACK_BUTTONS_ENABLED", "true")
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        lambda: client_on,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.redis_audience_analytics.track_published_topic_post",
        lambda **_kw: None,
    )
    mid = swing_svc._send_swing_alert(  # noqa: SLF001
        _make_swing_candidate("SBER"),
        token="tok",
        chat_id="-1001",
        thread_id=5367,
    )
    assert mid == 777
    rows_on = client_on.payloads[0]["reply_markup"]["inline_keyboard"]
    assert len(rows_on) == 3
    assert [b["callback_data"] for b in rows_on[2]] == [
        "sig:fb:take:SBER",
        "sig:fb:watch:SBER",
        "sig:fb:noise:SBER",
    ]
    assert any(b["callback_data"] == "sig:debrief:SBER" for row in rows_on for b in row)

    client_off = _RecordingTelegramClient()
    monkeypatch.setenv("SIGNAL_FEEDBACK_BUTTONS_ENABLED", "false")
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        lambda: client_off,
    )
    swing_svc._send_swing_alert(  # noqa: SLF001
        _make_swing_candidate("SBER"),
        token="tok",
        chat_id="-1001",
        thread_id=5367,
    )
    rows_off = client_off.payloads[0]["reply_markup"]["inline_keyboard"]
    assert len(rows_off) == 2


def test_feedback_callback_handler_zero_llm_analytics_and_spam_guard(monkeypatch: Any) -> None:
    rc = _FakeRedis()
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        lambda: rc,
    )
    toasts: list[tuple[str, str | None, bool]] = []

    def _answer(_client: Any, _token: str, cb_id: str, *, text: str | None = None, show_alert: bool = False) -> bool:
        toasts.append((cb_id, text, show_alert))
        return True

    class _NoLlmUseCase:
        def answer_query(self, *_args: Any, **_kwargs: Any) -> Any:
            raise AssertionError("LLM must never be called for sig:fb callbacks")

    def _invoke(cb_id: str, data: str, user_id: int, msg_id: int, thread_id: int) -> None:
        copilot_svc._handle_callback_query(  # noqa: SLF001
            client=object(),
            token="tok",
            cb_query={
                "id": cb_id,
                "data": data,
                "from": {"id": user_id, "first_name": "Alex"},
                "message": {
                    "message_id": msg_id,
                    "message_thread_id": thread_id,
                    "chat": {"id": -1001, "type": "supergroup"},
                },
            },
            use_case=_NoLlmUseCase(),
            answer_callback_query=_answer,
            edit_message_text=lambda *_a, **_k: None,
            send_command_reply=lambda *_a, **_k: None,
        )

    # 1. User 101 taps "take" on Intraday GDH7 -> recorded
    _invoke("cb1", "sig:fb:take:GDH7", user_id=101, msg_id=500, thread_id=3476)
    assert toasts[-1] == ("cb1", "👍 Взял · GDH7 — учтено", False)

    # 2. User 101 double-taps "take" on same message -> deduplicated
    _invoke("cb2", "sig:fb:take:GDH7", user_id=101, msg_id=500, thread_id=3476)
    assert toasts[-1] == ("cb2", "Уже учтено: 👍 Взял", False)

    # 3. User 101 rapidly switches to "watch" inside 3s cooldown -> throttled
    _invoke("cb3", "sig:fb:watch:GDH7", user_id=101, msg_id=500, thread_id=3476)
    assert toasts[-1] == ("cb3", "Слишком часто — подождите пару секунд", False)

    # 4. After cooldown expires, user 101 updates vote to "watch" -> recorded once
    cd_keys = [k for k in rc.kv if k.startswith("tg:sig_fb:cd:v1:")]
    assert len(cd_keys) == 1
    rc.expire_key(cd_keys[0])
    _invoke("cb4", "sig:fb:watch:GDH7", user_id=101, msg_id=500, thread_id=3476)
    assert toasts[-1] == ("cb4", "👀 Слежу · GDH7 — учтено", False)

    # 5. User 202 taps "noise" on SWING SBER -> recorded separately
    _invoke("cb5", "sig:fb:noise:SBER", user_id=202, msg_id=900, thread_id=5367)
    assert toasts[-1] == ("cb5", "👎 Шум · SBER — учтено", False)

    bundle = RedisAudienceAnalyticsStore(rc).load_all()
    assert len(bundle["events"]) == 3
    summary = aggregate_audience_dashboard(
        presence_points=bundle["presence"],
        events=bundle["events"],
        meta={"chat_type": "supergroup", "is_forum": True},
    )
    assert summary.buttons_24h == 3
    assert summary.dau == 2
    assert summary.wau == 2
    assert summary.mau == 2
    top_btn_map = {row["name"]: row["count"] for row in summary.top_buttons}
    assert top_btn_map == {
        "sig:fb:take": 1,
        "sig:fb:watch": 1,
        "sig:fb:noise": 1,
    }
    top_ticker_map = {row["name"]: row["count"] for row in summary.top_tickers}
    assert top_ticker_map == {"GDH7": 2, "SBER": 1}
    by_topic_map = {row["label"]: (row["events"], row["unique_users"]) for row in summary.by_topic}
    assert by_topic_map == {"Интрадей": (2, 1), "SWING": (1, 1)}

    # Ensure raw Telegram user IDs never appear in Redis keys
    assert all("101" not in k and "202" not in k for k in rc.kv)

    # Redis unavailable degrades cleanly without LLM call
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        lambda: None,
    )
    _invoke("cb6", "sig:fb:take:LKOH", user_id=303, msg_id=901, thread_id=3476)
    assert toasts[-1] == ("cb6", "Кэш временно недоступен", False)
