"""Batch 212 tests (Stages 855-858): session-alert delivery purity & 29-family Ruff lock."""

from __future__ import annotations

import shutil
import subprocess
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import httpx

from tinvest_signal_engine.adapters.delivery_senders import ConfiguredDeliverySender
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.domain.reliable_processing import DeliveryTask
from tinvest_signal_engine.domain.session_open import SESSION_SIGNAL_TYPES

_ROOT = Path(__file__).resolve().parents[1]
_RUFF_29_FAMILIES = (
    "PERF,RUF007,C4,FURB,B905,SIM,PIE,RET,RSE,T10,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,"
    "G,FA,A,PYI,INT,NPY,PD,AIR,DJ,ERA,PGH"
)


def _mock_settings(monkeypatch) -> RuntimeSettings:
    for prefix in ("", "SESSION_ALERT_"):
        for suffix in ("BOT_TOKEN", "CHAT_ID", "MESSAGE_THREAD_ID"):
            name = f"{prefix}TELEGRAM_{suffix}"
            monkeypatch.delenv(name, raising=False)
            monkeypatch.delenv(f"{name}_FILE", raising=False)
    return replace(
        RuntimeSettings.from_env(service_name="delivery_worker"),
        telegram_bot_token="signals-token",
        telegram_chat_id="-100100",
        telegram_message_thread_id=20,
        session_alert_telegram_enabled=True,
        session_alert_telegram_bot_token="macro-token",
        session_alert_telegram_chat_id="-100200",
        session_alert_telegram_message_thread_id=30,
    )


def _base_payload(signal_type: str) -> dict[str, object]:
    return {
        "signal_id": f"b212-{signal_type}",
        "detected_at": datetime(2026, 12, 20, 4, 0, tzinfo=UTC).isoformat(),
        "instrument_id": "BBG004730N88",
        "ticker": "SBER",
        "class_code": "TQBR",
        "alias": "Сбербанк",
        "source_event_type": "candle",
        "signal_type": signal_type,
        "severity": 1,
        "metric_value": 1.0,
        "baseline_value": 0.5,
        "z_score": 2.0,
        "window_seconds": 60,
        "summary": "Тестовый сигнал",
        "payload": {"window_notional": 100_000_000},
    }


def test_session_calendar_signal_skips_cluster_tracker_and_redis_enrichment(monkeypatch) -> None:
    sent: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 10}})

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        lambda: httpx.Client(transport=httpx.MockTransport(respond)),
    )
    sender = ConfiguredDeliverySender(_mock_settings(monkeypatch))
    calls: list[str] = []

    def record_observe(**_kwargs: object) -> None:
        calls.append("observe")

    def record_attach(_signal: object) -> None:
        calls.append("attach")

    def record_lifecycle(_signal: object, _telegram: object) -> None:
        calls.append("lifecycle")

    monkeypatch.setattr(sender._cluster_tracker, "observe", record_observe)
    monkeypatch.setattr(sender, "_attach_trader_and_sizing_context", record_attach)
    monkeypatch.setattr(sender, "_register_signal_lifecycle", record_lifecycle)

    session_type = sorted(SESSION_SIGNAL_TYPES)[0]
    sender.send(DeliveryTask("outbox", "b212-sess", "telegram", _base_payload(session_type), 1))
    assert calls == []
    assert len(sent) == 1
    assert sent[0].url.path == "/botmacro-token/sendMessage"


def test_market_signal_still_runs_cluster_tracker_and_enrichment(monkeypatch) -> None:
    sent: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 11}})

    def no_redis() -> None:
        return None

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        lambda: httpx.Client(transport=httpx.MockTransport(respond)),
    )
    monkeypatch.setattr("tinvest_signal_engine.services.market_pulse.build_redis_client", no_redis)
    sender = ConfiguredDeliverySender(_mock_settings(monkeypatch))
    calls: list[str] = []

    def record_observe(**_kwargs: object) -> None:
        calls.append("observe")

    def record_attach(_signal: object) -> None:
        calls.append("attach")

    def record_lifecycle(_signal: object, _telegram: object) -> None:
        calls.append("lifecycle")

    monkeypatch.setattr(sender._cluster_tracker, "observe", record_observe)
    monkeypatch.setattr(sender, "_attach_trader_and_sizing_context", record_attach)
    monkeypatch.setattr(sender, "_register_signal_lifecycle", record_lifecycle)

    sender.send(DeliveryTask("outbox", "b212-mkt", "telegram", _base_payload("price_jump"), 1))
    assert calls == ["observe", "attach", "lifecycle"]
    assert len(sent) == 1
    assert sent[0].url.path == "/botsignals-token/sendMessage"


def test_29_modern_ruff_families_zero_repo_wide() -> None:
    proc = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            f"--select={_RUFF_29_FAMILIES}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Ruff 29-family check failed:\n{proc.stdout}\n{proc.stderr}"
