"""Unit tests for H-004: 09:45 MSK 'План дня' template & configurable night quiet hours."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from tinvest_signal_engine.adapters.delivery_senders import ConfiguredDeliverySender
from tinvest_signal_engine.adapters.redis_audience_analytics import (
    RedisAudienceAnalyticsStore,
)
from tinvest_signal_engine.config import (
    RuntimeSettings,
    load_quiet_hours_policy_from_env,
)
from tinvest_signal_engine.delivery_policy import DeliveryPolicy
from tinvest_signal_engine.domain.audience_analytics import (
    AudienceEvent,
    aggregate_audience_dashboard,
    hash_telegram_user_id,
)
from tinvest_signal_engine.domain.market_regime import GlobalQuote
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
)
from tinvest_signal_engine.domain.preopen_gap_predictor import (
    DEFAULT_MORNING_PLAN_TICKERS,
    PreopenGapForecast,
    format_morning_plan_html,
    select_morning_plan_tickers,
)
from tinvest_signal_engine.domain.quiet_hours import (
    DEFAULT_QUIET_HOURS_SOUND_ALLOWLIST,
    QuietHoursPolicy,
    parse_quiet_hours_allowlist,
)
from tinvest_signal_engine.domain.reliable_processing import DeliveryTask
from tinvest_signal_engine.domain.telegram_callbacks import (
    build_morning_plan_keyboard,
    parse_callback_data,
)
from tinvest_signal_engine.domain.trader_profile import (
    ManualPosition,
    TraderProfile,
    format_profile_setup_html,
)
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.services import preopen_gap_service
from tinvest_signal_engine.services import shadow_evaluator as se
from tinvest_signal_engine.services import trader_copilot_service as copilot
from tinvest_signal_engine.sinks import TelegramAlertSink


class _FakeResponse:
    def __init__(self, status_code: int = 200, payload: dict[str, Any] | None = None) -> None:
        self.status_code = status_code
        self._payload = payload or {"ok": True, "result": {"message_id": 77}}
        self.text = json.dumps(self._payload)

    def json(self) -> dict[str, Any]:
        return self._payload

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class _RecordingHttp:
    def __init__(self, responses: list[_FakeResponse] | None = None) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._responses = list(responses or [])

    def post(
        self,
        url: str,
        *,
        json: dict[str, Any] | None = None,  # noqa: A002
        data: dict[str, Any] | None = None,
        files: dict[str, Any] | None = None,
    ) -> _FakeResponse:
        del files
        self.calls.append((url, json if json is not None else (data or {})))
        if self._responses:
            return self._responses.pop(0)
        return _FakeResponse()

    def close(self) -> None:
        return None


class _FakePipeline:
    def __init__(self, store: _FakeRedis) -> None:
        self._store = store
        self._ops: list[tuple[Any, ...]] = []

    def lpush(self, key: str, value: str) -> _FakePipeline:
        self._ops.append(("lpush", key, value))
        return self

    def ltrim(self, key: str, start: int, end: int) -> _FakePipeline:
        self._ops.append(("ltrim", key, start, end))
        return self

    def execute(self) -> list[Any]:
        for op in self._ops:
            if op[0] == "lpush":
                self._store.lists.setdefault(op[1], []).insert(0, op[2].encode("utf-8"))
            elif op[0] == "ltrim":
                lst = self._store.lists.get(op[1], [])
                self._store.lists[op[1]] = lst[op[2] : op[3] + 1]
        self._ops.clear()
        return []


class _FakeRedis:
    def __init__(self) -> None:
        self.kv: dict[str, bytes] = {}
        self.lists: dict[str, list[bytes]] = {}
        self.hashes: dict[str, dict[str, bytes]] = {}
        self.sets: dict[str, set[str]] = {}

    def get(self, key: str) -> bytes | None:
        return self.kv.get(key)

    def set(self, key: str, value: str, *, ex: int | None = None, nx: bool = False) -> bool:
        del ex
        if nx and key in self.kv:
            return False
        self.kv[key] = value.encode("utf-8")
        return True

    def lrange(self, key: str, start: int, end: int) -> list[bytes]:
        lst = self.lists.get(key, [])
        return lst[start:] if end == -1 else lst[start : end + 1]

    def hgetall(self, key: str) -> dict[bytes, bytes]:
        return {k.encode("utf-8"): v for k, v in self.hashes.get(key, {}).items()}

    def hset(self, key: str, field: str, value: str) -> int:
        self.hashes.setdefault(key, {})[field] = value.encode("utf-8")
        return 1

    def smembers(self, key: str) -> set[str]:
        return set(self.sets.get(key, set()))

    def sadd(self, key: str, value: str) -> None:
        self.sets.setdefault(key, set()).add(value)

    def expire(self, *_args: Any) -> None:
        return None

    def incr(self, key: str) -> int:
        cur = int((self.kv.get(key) or b"0").decode("utf-8")) + 1
        self.kv[key] = str(cur).encode("utf-8")
        return cur

    def pipeline(self) -> _FakePipeline:
        return _FakePipeline(self)


def _signal(
    *,
    signal_type: str = "confirmed_impulse_long",
    detected_at: datetime | None = None,
    payload: dict[str, Any] | None = None,
) -> TriggerSignal:
    base_payload: dict[str, Any] = {
        "quality_score": 85,
        "window_notional": 100_000_000.0,
        "telegram_html": "<b>Signal</b>",
    }
    if payload:
        base_payload.update(payload)
    return TriggerSignal(
        signal_id="00000000-0000-4000-8000-00000000h004",
        detected_at=detected_at or datetime(2026, 12, 23, 22, 0, tzinfo=UTC),  # 01:00 MSK
        instrument_id="GDH7_SPBFUT",
        ticker="GDH7",
        class_code="SPBFUT",
        alias="gdh7",
        source_event_type="trade",
        signal_type=signal_type,
        severity=2,
        metric_value=1.0,
        baseline_value=0.5,
        z_score=5.0,
        window_seconds=60,
        summary="Test",
        payload=base_payload,
    )


def _settings(monkeypatch: pytest.MonkeyPatch, **env: str) -> RuntimeSettings:
    for key in (
        "QUIET_HOURS_ENABLED",
        "QUIET_HOURS_START_MSK",
        "QUIET_HOURS_END_MSK",
        "QUIET_HOURS_SOUND_ALLOWLIST",
        "QUIET_HOURS_MIN_BREAKING_IMPACT",
    ):
        monkeypatch.delenv(key, raising=False)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    return RuntimeSettings.from_env()


def test_quiet_hours_policy_boundaries_wraparound_and_validation() -> None:
    disabled = QuietHoursPolicy(enabled=False, start_hour_msk=0, end_hour_msk=8)
    assert disabled.is_quiet_time(datetime(2026, 12, 23, 22, 0, tzinfo=UTC)) is False
    assert (
        disabled.should_disable_notification(
            signal_type="volume_spike",
            at_utc=datetime(2026, 12, 23, 22, 0, tzinfo=UTC),
        )
        is False
    )

    policy = QuietHoursPolicy(enabled=True, start_hour_msk=0, end_hour_msk=8)
    # 23:59 MSK -> loud, 00:00 MSK -> quiet, 07:59 MSK -> quiet, 08:00 MSK -> loud
    assert policy.is_quiet_time(datetime(2026, 12, 23, 20, 59, tzinfo=UTC)) is False
    assert policy.is_quiet_time(datetime(2026, 12, 23, 21, 0, tzinfo=UTC)) is True
    assert policy.is_quiet_time(datetime(2026, 12, 24, 4, 59, tzinfo=UTC)) is True
    assert policy.is_quiet_time(datetime(2026, 12, 24, 5, 0, tzinfo=UTC)) is False
    # Naive datetime is treated as UTC (22:30 UTC == 01:30 MSK)
    assert policy.is_quiet_time(datetime(2026, 12, 23, 22, 30, tzinfo=UTC).replace(tzinfo=None)) is True

    # Wrap-around window 23:00..08:00 MSK
    wrap = QuietHoursPolicy(enabled=True, start_hour_msk=23, end_hour_msk=8)
    assert wrap.is_quiet_time(datetime(2026, 12, 23, 19, 59, tzinfo=UTC)) is False  # 22:59 MSK
    assert wrap.is_quiet_time(datetime(2026, 12, 23, 20, 0, tzinfo=UTC)) is True  # 23:00 MSK
    assert wrap.is_quiet_time(datetime(2026, 12, 24, 1, 0, tzinfo=UTC)) is True  # 04:00 MSK
    assert wrap.is_quiet_time(datetime(2026, 12, 24, 5, 0, tzinfo=UTC)) is False  # 08:00 MSK

    # Equal start/end means inactive window (avoid accidental 24/7 mute)
    assert QuietHoursPolicy(enabled=True, start_hour_msk=8, end_hour_msk=8).is_quiet_time(
        datetime(2026, 12, 24, 5, 0, tzinfo=UTC)
    ) is False

    with pytest.raises(ValueError, match="start_hour_msk"):
        QuietHoursPolicy(enabled=True, start_hour_msk=24, end_hour_msk=8)
    with pytest.raises(ValueError, match="end_hour_msk"):
        QuietHoursPolicy(enabled=True, start_hour_msk=0, end_hour_msk=-1)

    night_utc = datetime(2026, 12, 23, 22, 0, tzinfo=UTC)  # 01:00 MSK
    assert policy.should_disable_notification(signal_type="obi_dynamics", at_utc=night_utc) is True
    assert policy.should_disable_notification(signal_type="trading_status_changed", at_utc=night_utc) is False
    assert policy.should_disable_notification(signal_type="market_access_changed", at_utc=night_utc) is False
    assert (
        policy.should_disable_notification(
            signal_type="breaking_news", at_utc=night_utc, impact_score=90
        )
        is False
    )
    assert (
        policy.should_disable_notification(
            signal_type="breaking_news", at_utc=night_utc, impact_score=70
        )
        is True
    )
    assert (
        policy.should_disable_notification(
            signal_type="breaking_news", at_utc=night_utc, impact_score=70, priority="critical"
        )
        is False
    )
    assert (
        policy.should_disable_notification(
            signal_type="breaking_news", at_utc=night_utc, impact_score=None, priority="medium"
        )
        is True
    )
    assert (
        policy.should_disable_notification(
            signal_type="breaking_news", at_utc=night_utc, impact_score=None, priority=None
        )
        is False
    )

    assert parse_quiet_hours_allowlist(None) == DEFAULT_QUIET_HOURS_SOUND_ALLOWLIST
    assert parse_quiet_hours_allowlist("none") == frozenset()
    assert parse_quiet_hours_allowlist("breaking_news, custom_type ") == frozenset(
        {"breaking_news", "custom_type"}
    )


def test_load_quiet_hours_policy_from_env_defaults_and_overrides() -> None:
    default_pol = load_quiet_hours_policy_from_env({})
    assert default_pol.enabled is False
    assert default_pol.start_hour_msk == 0
    assert default_pol.end_hour_msk == 8
    assert default_pol.min_breaking_impact_for_sound == 85

    custom = load_quiet_hours_policy_from_env(
        {
            "QUIET_HOURS_ENABLED": "true",
            "QUIET_HOURS_START_MSK": "23",
            "QUIET_HOURS_END_MSK": "7",
            "QUIET_HOURS_SOUND_ALLOWLIST": "breaking_news,confirmed_impulse_long",
            "QUIET_HOURS_MIN_BREAKING_IMPACT": "80",
        }
    )
    assert custom.enabled is True
    assert custom.start_hour_msk == 23
    assert custom.end_hour_msk == 7
    assert custom.sound_allowlist == frozenset({"breaking_news", "confirmed_impulse_long"})
    assert custom.min_breaking_impact_for_sound == 80


def test_load_quiet_hours_policy_from_env_invalid_ints_fallback_with_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level("WARNING", logger="tinvest_signal_engine.config"):
        pol = load_quiet_hours_policy_from_env(
            {
                "QUIET_HOURS_ENABLED": "true",
                "QUIET_HOURS_START_MSK": "abc",
                "QUIET_HOURS_END_MSK": "7.5",
                "QUIET_HOURS_MIN_BREAKING_IMPACT": "high",
            }
        )
    assert pol.enabled is True
    assert pol.start_hour_msk == 0
    assert pol.end_hour_msk == 8
    assert pol.min_breaking_impact_for_sound == 85
    messages = [rec.getMessage() for rec in caplog.records]
    assert any("QUIET_HOURS_START_MSK" in msg for msg in messages)
    assert any("QUIET_HOURS_END_MSK" in msg for msg in messages)
    assert any("QUIET_HOURS_MIN_BREAKING_IMPACT" in msg for msg in messages)


def test_delivery_policy_sender_and_sink_apply_quiet_hours(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.redis_audience_analytics.track_published_topic_post",
        lambda **_kw: None,
    )
    night_utc = datetime(2026, 12, 23, 22, 15, tzinfo=UTC)  # 01:15 MSK
    day_utc = datetime(2026, 12, 24, 7, 15, tzinfo=UTC)  # 10:15 MSK

    settings_on = _settings(monkeypatch, QUIET_HOURS_ENABLED="true")
    policy_on = DeliveryPolicy(settings_on)
    night_out = policy_on.apply(_signal(detected_at=night_utc))
    assert night_out.payload["disable_notification"] is True
    day_out = policy_on.apply(_signal(detected_at=day_utc))
    assert day_out.payload["disable_notification"] is False
    status_out = policy_on.apply(
        _signal(signal_type="trading_status_changed", detected_at=night_utc)
    )
    assert status_out.payload["disable_notification"] is False

    settings_off = _settings(monkeypatch, QUIET_HOURS_ENABLED="false")
    assert DeliveryPolicy(settings_off).apply(_signal(detected_at=night_utc)).payload[
        "disable_notification"
    ] is False

    # Sink propagates disable_notification on primary and HTTP 500 plain fallback
    http_ok = _RecordingHttp()
    sink = TelegramAlertSink(bot_token="tok", chat_id="-1001", client=http_ok)
    sink.send(_signal(detected_at=night_utc), disable_notification=True)
    assert http_ok.calls[0][1]["disable_notification"] is True
    sink.send(_signal(detected_at=day_utc), disable_notification=False)
    assert "disable_notification" not in http_ok.calls[1][1]
    # Payload flag from DeliveryPolicy.apply() triggers silent mode without explicit kwarg
    sink.send(_signal(detected_at=day_utc, payload={"disable_notification": True}))
    assert http_ok.calls[2][1]["disable_notification"] is True
    sink.send(_signal(detected_at=day_utc, payload={"disable_notification": False}))
    assert "disable_notification" not in http_ok.calls[3][1]
    sink.send(_signal(detected_at=day_utc, payload={"disable_notification": "true"}))
    assert "disable_notification" not in http_ok.calls[4][1]
    sink.send_message(
        "<b>План</b>",
        disable_notification=True,
        reply_markup=build_morning_plan_keyboard(),
    )
    assert http_ok.calls[5][1]["disable_notification"] is True
    assert "reply_markup" in http_ok.calls[5][1]

    http_fb = _RecordingHttp([_FakeResponse(500, {"ok": False}), _FakeResponse(200)])
    sink_fb = TelegramAlertSink(bot_token="tok", chat_id="-1001", client=http_fb)
    sink_fb.send(_signal(detected_at=night_utc), disable_notification=True)
    assert len(http_fb.calls) == 2
    assert http_fb.calls[0][1]["disable_notification"] is True
    assert http_fb.calls[1][1]["disable_notification"] is True

    http_fb_payload = _RecordingHttp([_FakeResponse(500, {"ok": False}), _FakeResponse(200)])
    sink_fb_payload = TelegramAlertSink(bot_token="tok", chat_id="-1001", client=http_fb_payload)
    sink_fb_payload.send(_signal(detected_at=day_utc, payload={"disable_notification": True}))
    assert len(http_fb_payload.calls) == 2
    assert http_fb_payload.calls[0][1]["disable_notification"] is True
    assert http_fb_payload.calls[1][1]["disable_notification"] is True

    # ConfiguredDeliverySender evaluates quiet hours at send clock
    sender_http = _RecordingHttp()
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.load_secret",
        lambda *_a, **_kw: None,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        lambda: sender_http,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        lambda: None,
    )
    settings_sender = replace(
        settings_on,
        telegram_bot_token="tok",
        telegram_chat_id="-1001",
        telegram_message_thread_id=3476,
    )
    sender = ConfiguredDeliverySender(settings_sender, clock=lambda: night_utc)
    try:
        task_micro = DeliveryTask(
            outbox_id="00000000-0000-4000-8000-000000000011",
            signal_id="00000000-0000-4000-8000-000000000001",
            destination_type="telegram",
            payload=_signal(signal_type="confirmed_impulse_long", detected_at=night_utc).to_dict(),
            attempt_count=1,
        )
        sender.send(task_micro)
        assert sender_http.calls[0][1]["disable_notification"] is True

        task_status = DeliveryTask(
            outbox_id="00000000-0000-4000-8000-000000000012",
            signal_id="00000000-0000-4000-8000-000000000002",
            destination_type="telegram",
            payload=_signal(signal_type="trading_status_changed", detected_at=night_utc).to_dict(),
            attempt_count=1,
        )
        sender.send(task_status)
        assert "disable_notification" not in sender_http.calls[1][1]
    finally:
        sender.close()


def test_dispatch_breaking_news_night_priority_sound_gating(monkeypatch: pytest.MonkeyPatch) -> None:
    night_utc = datetime(2026, 12, 23, 23, 0, tzinfo=UTC)  # 02:00 MSK
    high_cluster = NewsCluster(
        cluster_id="bn-high",
        title="ЦБ РФ экстренно повысил ключевую ставку",
        summary="",
        published_at=night_utc - timedelta(minutes=10),
        category=NewsEventCategory.CBR_RATE_FX,
        sentiment="NEGATIVE",
        impact_score=92,
        tickers=("IMOEX",),
        sources=("CBR", "Interfax"),
    )
    med_cluster = NewsCluster(
        cluster_id="bn-med",
        title="Сбербанк сообщил о запуске пилота расчётов",
        summary="",
        published_at=night_utc - timedelta(minutes=10),
        category=NewsEventCategory.GENERAL_MARKET,
        sentiment="POSITIVE",
        impact_score=72,
        tickers=("SBER",),
        sources=("Interfax",),
    )
    pos_cluster = NewsCluster(
        cluster_id="bn-pos",
        title="Полюс обновил ориентир добычи на 2027 год",
        summary="",
        published_at=night_utc - timedelta(minutes=10),
        category=NewsEventCategory.EARNINGS_RSBU_IFRS,
        sentiment="POSITIVE",
        impact_score=74,
        tickers=("PLZL",),
        sources=("Interfax",),
    )

    class _FakeHub:
        def __init__(self, _rc: Any) -> None:
            return None

        def recent_clusters(self, **_kw: Any) -> tuple[NewsCluster, ...]:
            return (high_cluster, pos_cluster, med_cluster)

    class _FakeProfStore:
        def __init__(self, _rc: Any) -> None:
            return None

        def load(self) -> TraderProfile:
            return TraderProfile(
                positions=(
                    ManualPosition(
                        ticker="PLZL",
                        side="long",
                        entry_price=1500.0,
                        opened_at=night_utc.isoformat(),
                    ),
                )
            )

    http = _RecordingHttp()
    monkeypatch.setattr(se, "RedisNewsHubStore", _FakeHub)
    monkeypatch.setattr(se, "RedisTraderProfileStore", _FakeProfStore)
    monkeypatch.setattr(
        se,
        "_resolve_breaking_news_telegram_target",
        lambda: ("tok", "-1001", 3477),
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        lambda: http,
    )
    monkeypatch.setenv("BREAKING_NEWS_LLM_ENABLED", "false")
    monkeypatch.setenv("QUIET_HOURS_ENABLED", "true")
    monkeypatch.setenv("QUIET_HOURS_START_MSK", "0")
    monkeypatch.setenv("QUIET_HOURS_END_MSK", "8")

    rc = _FakeRedis()
    rc.kv[se.KEY_MOEX_PRICES] = json.dumps({"SBER_TQBR": {"change_5m_pct": 1.2}}).encode("utf-8")
    sent = se.dispatch_breaking_news_once(rc, now_utc=night_utc)
    assert sent == 3
    assert len(http.calls) == 3
    # High-impact CBR news & open-position news stay loud; medium-impact news is silenced
    assert "disable_notification" not in http.calls[0][1]
    assert "disable_notification" not in http.calls[1][1]
    assert http.calls[2][1]["disable_notification"] is True

    # Rollback flag disables silencing immediately
    monkeypatch.setenv("QUIET_HOURS_ENABLED", "false")
    http2 = _RecordingHttp()
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        lambda: http2,
    )
    rc2 = _FakeRedis()
    rc2.kv[se.KEY_MOEX_PRICES] = json.dumps({"SBER_TQBR": {"change_5m_pct": 1.2}}).encode("utf-8")
    assert se.dispatch_breaking_news_once(rc2, now_utc=night_utc) == 3
    assert all("disable_notification" not in body for _, body in http2.calls)


def test_morning_plan_domain_keyboard_and_profile_html() -> None:
    assert select_morning_plan_tickers() == DEFAULT_MORNING_PLAN_TICKERS
    assert select_morning_plan_tickers(dynamic_tickers=("NGZ6", "SESSIONS", "ngz6", "GDH7")) == (
        "NGZ6",
        "GDH7",
        "CRH7",
        "MXH7",
    )
    assert select_morning_plan_tickers(
        dynamic_tickers=("GDH7", "3D", "MXH7", "1D", "7D", "4H", "15M", "CRH7", "EUH7")
    ) == ("GDH7", "MXH7", "CRH7", "EUH7")

    now_ts = datetime.now(tz=UTC).timestamp()
    polluted_events = (
        AudienceEvent(ts=now_ts - 60, event_type="button", user_hash="u1", name="top:3d", ticker="3D", count=5),
        AudienceEvent(ts=now_ts - 60, event_type="button", user_hash="u1", name="top:1d", ticker="1D", count=4),
        AudienceEvent(ts=now_ts - 60, event_type="button", user_hash="u1", name="top:7d", ticker="7D", count=3),
        AudienceEvent(ts=now_ts - 60, event_type="button", user_hash="u1", name="top:4h", ticker="4H", count=2),
        AudienceEvent(ts=now_ts - 60, event_type="button", user_hash="u1", name="top:15m", ticker="15M", count=2),
        AudienceEvent(ts=now_ts - 60, event_type="button", user_hash="u1", name="sig:chart", ticker="GDH7", count=2),
        AudienceEvent(ts=now_ts - 60, event_type="button", user_hash="u1", name="sig:chart", ticker="MXH7", count=1),
    )
    summary = aggregate_audience_dashboard(
        presence_points=(),
        events=polluted_events,
        meta={},
        post_views=(),
        post_views_channel="",
        post_views_updated_at="",
        post_impacts=(),
    )
    assert [row["name"] for row in summary.top_tickers] == ["GDH7", "MXH7"]

    forecasts = (
        PreopenGapForecast("BR", "Brent (ICE)", 1.45, "UP", 10, 60.0, 40.0, "fade"),
    )
    text = format_morning_plan_html(
        trading_date_str="2026-12-24",
        tickers=DEFAULT_MORNING_PLAN_TICKERS,
        forecasts=forecasts,
    )
    assert "План дня · 2026-12-24" in text
    assert "09:45 МСК" in text
    assert "BR" in text
    assert "<code>/watch</code>" in text
    assert "`" not in text
    assert "0 LLM-токенов" not in text
    assert "0 токенов" not in text
    assert len(text) < 4096

    kb = build_morning_plan_keyboard(("GDH7", "CRH7", "MXH7", "SiH7"))
    btns = [btn for row in kb["inline_keyboard"] for btn in row]  # type: ignore[index]
    cbs = [b["callback_data"] for b in btns]
    assert cbs == ["plan:t:GDH7", "plan:t:CRH7", "plan:t:MXH7", "plan:t:SIH7", "plan:profile"]
    for cb in cbs:
        assert len(cb.encode("utf-8")) <= 64
        assert parse_callback_data(cb) is not None
    assert parse_callback_data("plan:unknown") is None
    assert parse_callback_data("plan:t:") is None
    assert parse_callback_data("plan:t:A:B") is None

    prof_html = format_profile_setup_html(
        TraderProfile(watchlist=("GDH7", "CRH7"), risk_rub=10000.0),
        bot_username="@ost_ap_bot",
    )
    assert "GDH7" in prof_html
    assert "10 000" in prof_html
    assert "/connect" in prof_html
    assert "0 LLM-токенов" not in prof_html
    assert "0 токенов" not in prof_html


def test_run_morning_plan_briefing_flag_holiday_dynamic_tickers_and_gap_attach(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    weekday_utc = datetime(2026, 12, 24, 6, 45, tzinfo=UTC)  # Thu 09:45 MSK
    rc = _FakeRedis()
    store = RedisAudienceAnalyticsStore(rc)
    now_ts = weekday_utc.timestamp()
    for t in ("BRG7", "BRG7", "NGZ6"):
        store.record_event(
            AudienceEvent(
                ts=now_ts - 60,
                event_type="button",
                user_hash="abc123",
                thread_id=3476,
                name="sig:chart",
                ticker=t,
            )
        )

    http = _RecordingHttp()
    tracked_posts: list[dict[str, Any]] = []
    monkeypatch.setattr("tinvest_signal_engine.services.market_pulse.build_redis_client", lambda: rc)
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        lambda: http,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.redis_audience_analytics.track_published_topic_post",
        lambda **kw: tracked_posts.append(kw),
    )
    monkeypatch.setattr(
        preopen_gap_service,
        "_load_fresh_global_quotes",
        lambda _rc, **_kw: (
            GlobalQuote("BZ=F", "Brent (ICE)", 85.0, 1.5, "USD", "yahoo", weekday_utc),
        ),
    )
    monkeypatch.setattr(
        preopen_gap_service,
        "_load_or_refresh_hist_gap_stats",
        lambda _rc, **_kw: {},
    )
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "tok")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "-1004267529507")
    monkeypatch.setenv("TELEGRAM_MESSAGE_THREAD_ID", "3476")
    monkeypatch.delenv("MORNING_PLAN_TOP_TICKERS", raising=False)

    # Default / rollback off -> no-op
    monkeypatch.setenv("MORNING_PLAN_ENABLED", "false")
    assert preopen_gap_service.run_morning_plan_briefing(send=True, now_utc=weekday_utc) is None
    assert http.calls == []

    # Enabled -> posts to existing topic with dynamic tickers + fallback + reply_markup
    monkeypatch.setenv("MORNING_PLAN_ENABLED", "true")
    rendered = preopen_gap_service.run_morning_plan_briefing(send=True, now_utc=weekday_utc)
    assert rendered is not None
    assert len(http.calls) == 1
    body = http.calls[0][1]
    assert body["chat_id"] == "-1004267529507"
    assert body["message_thread_id"] == 3476
    btns = [btn["callback_data"] for row in body["reply_markup"]["inline_keyboard"] for btn in row]
    assert btns == ["plan:t:BRG7", "plan:t:NGZ6", "plan:t:GDH7", "plan:t:CRH7", "plan:profile"]
    assert tracked_posts == [
        {"thread_id": 3476, "category": "briefing", "label": "План дня", "message_id": 77}
    ]

    # Holiday skipped
    holiday_utc = datetime(2026, 1, 1, 6, 45, tzinfo=UTC)
    assert preopen_gap_service.run_morning_plan_briefing(send=True, now_utc=holiday_utc) is None
    assert len(http.calls) == 1

    # Gap briefing sends Variant B PNG and attaches keyboard when MORNING_PLAN_ATTACH_TO_GAPS=true
    monkeypatch.setenv("MORNING_PLAN_ATTACH_TO_GAPS", "true")
    monkeypatch.setenv("MORNING_PLAN_TOP_TICKERS", "GDH7,CRH7,MXH7,SiH7")
    monkeypatch.setattr(preopen_gap_service, "is_moex_holiday", lambda _d: False)
    monkeypatch.setattr(preopen_gap_service, "_load_moex_prev_closes", lambda _rc, **_kw: {})
    monkeypatch.setattr(preopen_gap_service, "_load_overnight_spot_moves", lambda _rc, **_kw: ({}, {}))
    gap_html = preopen_gap_service.run_preopen_gap_briefing(send=True)
    assert gap_html is not None
    assert http.calls[1][0].endswith("/sendPhoto")
    raw_gap_markup = http.calls[1][1]["reply_markup"]
    gap_markup = json.loads(raw_gap_markup) if isinstance(raw_gap_markup, str) else raw_gap_markup
    gap_btns = [btn["callback_data"] for row in gap_markup["inline_keyboard"] for btn in row]
    assert gap_btns == ["plan:t:GDH7", "plan:t:CRH7", "plan:t:MXH7", "plan:t:SIH7", "plan:profile"]


def test_copilot_plan_callbacks_and_audience_analytics_recording(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rc = _FakeRedis()
    store = RedisAudienceAnalyticsStore(rc)
    now_ts = datetime.now(tz=UTC).timestamp()
    monkeypatch.setattr("tinvest_signal_engine.services.market_pulse.build_redis_client", lambda: rc)

    photos: list[dict[str, Any]] = []
    replies_sent: list[dict[str, Any]] = []
    answers: list[str] = []

    monkeypatch.setattr(
        "tinvest_signal_engine.services.visual_card_service.build_ticker_chart_card",
        lambda t: (b"PNG", f"Chart {t}", None) if t == "GDH7" else None,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.telegram_command_replies.send_photo_bytes",
        lambda _c, _tok, **kw: photos.append(kw),
    )

    def _answer(_c: Any, _tok: str, _cb_id: str, text: str = "") -> bool:
        answers.append(text)
        return True

    def _send_reply(_c: Any, _url: str, payload: dict[str, Any]) -> Any:
        replies_sent.append(payload)
        return SimpleNamespace(status_code=200)

    # 1. plan:t:GDH7 builds chart (0 LLM tokens)
    copilot._handle_callback_query(  # noqa: SLF001
        client=object(),
        token="tok",
        cb_query={
            "id": "cb1",
            "data": "plan:t:GDH7",
            "from": {"id": 1001, "username": "alice"},
            "message": {"chat": {"id": -1001, "type": "supergroup"}, "message_id": 55, "message_thread_id": 3476},
        },
        use_case=object(),
        answer_callback_query=_answer,
        edit_message_text=lambda *_a, **_kw: True,
        send_command_reply=_send_reply,
        bot_username="ost_ap_bot",
    )
    assert len(photos) == 1
    assert photos[0]["caption"] == "Chart GDH7"

    # 2. plan:t:MISSING falls back cleanly
    copilot._handle_callback_query(  # noqa: SLF001
        client=object(),
        token="tok",
        cb_query={
            "id": "cb2",
            "data": "plan:t:MXH7",
            "from": {"id": 1002, "username": "bob"},
            "message": {"chat": {"id": -1001, "type": "supergroup"}, "message_id": 56, "message_thread_id": 3476},
        },
        use_case=object(),
        answer_callback_query=_answer,
        edit_message_text=lambda *_a, **_kw: True,
        send_command_reply=_send_reply,
        bot_username="ost_ap_bot",
    )
    assert "Нет свежих свечей" in replies_sent[0]["text"]

    # 3. plan:profile returns onboarding + DM deep-link
    copilot._handle_callback_query(  # noqa: SLF001
        client=object(),
        token="tok",
        cb_query={
            "id": "cb3",
            "data": "plan:profile",
            "from": {"id": 1003, "username": "carol"},
            "message": {"chat": {"id": -1001, "type": "supergroup"}, "message_id": 57, "message_thread_id": 3476},
        },
        use_case=object(),
        answer_callback_query=_answer,
        edit_message_text=lambda *_a, **_kw: True,
        send_command_reply=_send_reply,
        bot_username="ost_ap_bot",
    )
    profile_reply = replies_sent[1]
    assert "Настройка профиля трейдера" in profile_reply["text"]
    assert profile_reply["reply_markup"]["inline_keyboard"][0][0]["url"] == (
        "https://t.me/ost_ap_bot?start=profile"
    )

    # 4. Audience analytics aggregates plan:t:* and plan:profile clicks cleanly
    for uid, label, ticker in ((1001, "plan:t", "GDH7"), (1003, "plan:profile", "")):
        store.record_event(
            AudienceEvent(
                ts=now_ts,
                event_type="button",
                user_hash=hash_telegram_user_id(uid),
                chat_scope="group",
                thread_id=3476,
                name=label,
                ticker=ticker,
            )
        )
    data = store.load_all()
    summary = aggregate_audience_dashboard(
        presence_points=data["presence"],
        events=data["events"],
        now_ts=now_ts + 1,
    )
    assert summary.buttons_24h == 2
    assert {r["name"] for r in summary.top_buttons} == {"plan:t", "plan:profile"}
    assert {r["name"] for r in summary.top_tickers} == {"GDH7"}


def test_morning_plan_dagster_schedule_registered_without_breaking_preopen() -> None:
    from tinvest_signal_engine import futures_orchestration_defs, orchestration_defs

    for defs in (futures_orchestration_defs.defs, orchestration_defs.defs):
        jobs = {j.name for j in defs.jobs}  # type: ignore[union-attr]
        scheds = {s.name: s for s in defs.schedules}  # type: ignore[union-attr]
        assert "morning_plan_job" in jobs
        assert scheds["morning_plan"].cron_schedule == "45 9 * * 1-5"
        assert scheds["morning_plan"].execution_timezone == "Europe/Moscow"
        assert scheds["preopen_gap_predictor"].cron_schedule == "45 6 * * 1-5"
