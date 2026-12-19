from __future__ import annotations

import http.client
import socket
from dataclasses import dataclass, field
from datetime import datetime, timezone

import httpx
import pytest

from tinvest_signal_engine.adapters.telegram_http import (
    RawTelegramHttpResponse,
    ResolvedTelegramAddress,
    SystemTelegramAddressResolver,
    TelegramAddressConnectionError,
    TelegramMultiAddressHttpClient,
)
from tinvest_signal_engine.application.manual_delivery_retry import (
    ManualDeliveryRetry,
)
from tinvest_signal_engine.domain.reliable_processing import (
    DeadLetterDelivery,
    manual_delivery_retry_decision,
)


_FIRST = ResolvedTelegramAddress(socket.AF_INET, ("1.1.1.1", 443))
_SECOND = ResolvedTelegramAddress(socket.AF_INET, ("8.8.8.8", 443))


@dataclass
class FakeResolver:
    addresses: tuple[ResolvedTelegramAddress, ...] = (_FIRST, _SECOND)

    def resolve(self, **_kwargs) -> tuple[ResolvedTelegramAddress, ...]:
        return self.addresses


@dataclass
class FakeRequester:
    outcomes: list[object]
    calls: list[ResolvedTelegramAddress] = field(default_factory=list)

    def post(self, **kwargs) -> RawTelegramHttpResponse:
        self.calls.append(kwargs["address"])
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        assert isinstance(outcome, RawTelegramHttpResponse)
        assert kwargs["hostname"] == "api.telegram.org"
        assert kwargs["path"] == "/botredacted/sendMessage"
        return outcome


def _success() -> RawTelegramHttpResponse:
    return RawTelegramHttpResponse(
        status_code=200,
        headers=(("content-type", "application/json"),),
        content=b'{"ok":true}',
    )


def test_telegram_tries_next_dns_address_after_tcp_connect_failure() -> None:
    requester = FakeRequester(
        [TelegramAddressConnectionError("unreachable"), _success()]
    )
    client = TelegramMultiAddressHttpClient(
        resolver=FakeResolver(),
        requester=requester,
    )

    response = client.post(
        "https://api.telegram.org/botredacted/sendMessage",
        json={"chat_id": "redacted", "text": "test"},
    )

    assert response.status_code == 200
    assert response.json() == {"ok": True}
    assert requester.calls == [_FIRST, _SECOND]


def test_telegram_does_not_fail_over_after_http_exchange_started() -> None:
    requester = FakeRequester(
        [http.client.RemoteDisconnected("ambiguous delivery"), _success()]
    )
    client = TelegramMultiAddressHttpClient(
        resolver=FakeResolver(),
        requester=requester,
    )

    with pytest.raises(httpx.ProtocolError):
        client.post(
            "https://api.telegram.org/botredacted/sendMessage",
            json={"chat_id": "redacted", "text": "test"},
        )

    assert requester.calls == [_FIRST]


def test_telegram_reports_connect_error_after_all_addresses_fail() -> None:
    requester = FakeRequester(
        [
            TelegramAddressConnectionError("first"),
            TelegramAddressConnectionError("second"),
        ]
    )
    client = TelegramMultiAddressHttpClient(
        resolver=FakeResolver(),
        requester=requester,
    )

    with pytest.raises(httpx.ConnectError, match="All resolved"):
        client.post(
            "https://api.telegram.org/botredacted/sendMessage",
            json={"chat_id": "redacted", "text": "test"},
        )

    assert requester.calls == [_FIRST, _SECOND]


def test_system_resolver_deduplicates_and_rejects_non_public_addresses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda *_args, **_kwargs: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", 443)),
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("1.1.1.1", 443)),
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("1.1.1.1", 443)),
            (
                socket.AF_INET6,
                socket.SOCK_STREAM,
                6,
                "",
                ("2606:4700:4700::1111", 443, 0, 0),
            ),
        ],
    )

    addresses = SystemTelegramAddressResolver().resolve(
        hostname="api.telegram.org",
        port=443,
    )

    assert addresses == (
        ResolvedTelegramAddress(socket.AF_INET, ("1.1.1.1", 443)),
        ResolvedTelegramAddress(
            socket.AF_INET6,
            ("2606:4700:4700::1111", 443, 0, 0),
        ),
    )


@dataclass
class FakeDeadLetterQueue:
    delivery: DeadLetterDelivery | None
    changed: bool = True
    requeued: list[tuple[DeadLetterDelivery, datetime]] = field(
        default_factory=list
    )

    def get_for_manual_retry(self, **_kwargs) -> DeadLetterDelivery | None:
        return self.delivery

    def requeue_dead_letter(
        self, delivery: DeadLetterDelivery, *, available_at: datetime
    ) -> bool:
        self.requeued.append((delivery, available_at))
        return self.changed


def _dead_letter(error: str) -> DeadLetterDelivery:
    return DeadLetterDelivery(
        outbox_id="00000000-0000-0000-0000-000000000099",
        destination_type="telegram",
        status="dead_letter",
        attempt_count=8,
        last_error_code=error,
    )


@pytest.mark.parametrize(
    "error",
    [
        "delivery_network_error",
        "delivery_timeout",
        "delivery_http_429",
        "delivery_http_500",
        "delivery_http_503",
        "delivery_http_599",
    ],
)
def test_manual_retry_policy_allows_only_transient_terminal_failures(
    error: str,
) -> None:
    assert manual_delivery_retry_decision(_dead_letter(error)).allowed is True


@pytest.mark.parametrize(
    "error",
    [
        "telegram_not_configured",
        "delivery_http_400",
        "delivery_http_401",
        "delivery_http_404",
        "delivery_error",
        "",
    ],
)
def test_manual_retry_policy_rejects_permanent_or_unknown_failures(
    error: str,
) -> None:
    assert manual_delivery_retry_decision(_dead_letter(error)).allowed is False


def test_manual_retry_requeues_one_exact_dead_letter() -> None:
    delivery = _dead_letter("delivery_network_error")
    queue = FakeDeadLetterQueue(delivery)
    use_case = ManualDeliveryRetry(queue=queue)
    retry_at = datetime(2026, 7, 22, tzinfo=timezone.utc)

    preview = use_case.preview(outbox_id=delivery.outbox_id)
    result = use_case.retry(
        outbox_id=delivery.outbox_id,
        available_at=retry_at,
    )

    assert preview.outcome == "eligible"
    assert result.outcome == "requeued"
    assert queue.requeued == [(delivery, retry_at)]


def test_manual_retry_rejects_permanent_failure_without_queue_write() -> None:
    delivery = _dead_letter("delivery_http_401")
    queue = FakeDeadLetterQueue(delivery)

    result = ManualDeliveryRetry(queue=queue).retry(
        outbox_id=delivery.outbox_id,
        available_at=datetime(2026, 7, 22, tzinfo=timezone.utc),
    )

    assert result.outcome == "ineligible"
    assert queue.requeued == []


def test_manual_retry_detects_concurrent_state_change() -> None:
    delivery = _dead_letter("delivery_network_error")
    queue = FakeDeadLetterQueue(delivery, changed=False)

    result = ManualDeliveryRetry(queue=queue).retry(
        outbox_id=delivery.outbox_id,
        available_at=datetime(2026, 7, 22, tzinfo=timezone.utc),
    )

    assert result.outcome == "conflict"
    assert result.reason_code == "delivery_changed_before_retry"


def test_telegram_caps_per_address_timeout_when_fallback_exists() -> None:
    timeouts: list[float] = []

    class RecordingRequester:
        def post(self, *, address, timeout_seconds, **_kwargs):
            timeouts.append(timeout_seconds)
            if address == _FIRST:
                raise TelegramAddressConnectionError("timed out")
            return _success()

    client = TelegramMultiAddressHttpClient(
        timeout_seconds=10.0,
        resolver=FakeResolver(),
        requester=RecordingRequester(),
    )

    response = client.post(
        "https://api.telegram.org/botredacted/sendMessage",
        json={"chat_id": "redacted", "text": "test"},
    )

    assert response.status_code == 200
    assert len(timeouts) == 2
    assert timeouts[0] <= 4.0
    assert timeouts[1] > 5.0


def test_delivery_sender_logs_timeout_without_bot_token(
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import logging
    from dataclasses import replace
    from tinvest_signal_engine.adapters.delivery_senders import ConfiguredDeliverySender
    from tinvest_signal_engine.application.delivery import DeliveryFailure
    from tinvest_signal_engine.config import RuntimeSettings
    from tinvest_signal_engine.domain.reliable_processing import DeliveryTask

    secret_token = "123456:SECRET_TEST_TOKEN"
    settings = replace(
        RuntimeSettings.from_env(),
        telegram_bot_token=secret_token,
        telegram_chat_id="-100123456",
        session_alert_telegram_enabled=True,
        session_alert_telegram_bot_token=secret_token,
        session_alert_telegram_chat_id="-100123456",
        signal_delivery_default_min_notional_rub=0.0,
    )
    sender = ConfiguredDeliverySender(settings)

    class FailingSink:
        enabled = True
        _client = None
        _bot_token = secret_token
        _chat_id = "-100123456"
        _message_thread_id = None

        def send(self, _signal) -> None:
            raise httpx.ReadTimeout(f"https://api.telegram.org/bot{secret_token}/sendMessage")

        def close(self) -> None:
            return None

    monkeypatch.setattr(sender, "_current_telegram_sink", lambda **_kw: FailingSink())
    task = DeliveryTask(
        outbox_id="00000000-0000-4000-8000-000000000099",
        signal_id="00000000-0000-4000-8000-000000000098",
        destination_type="telegram",
        payload={
            "signal_id": "00000000-0000-4000-8000-000000000098",
            "detected_at": "2026-12-13T12:00:00+00:00",
            "instrument_id": "SESSIONS",
            "ticker": "SESSIONS",
            "class_code": "CALENDAR",
            "alias": "SESSIONS",
            "source_event_type": "market_session_close",
            "signal_type": "market_session_close",
            "severity": 1,
            "metric_value": 1.0,
            "baseline_value": 0.0,
            "z_score": 0.0,
            "window_seconds": 60,
            "summary": "Закрытие торгов",
            "payload": {},
        },
        attempt_count=2,
    )

    with (
        caplog.at_level(logging.WARNING),
        pytest.raises(DeliveryFailure, match="delivery_timeout"),
    ):
        sender.send(task)

    assert "Delivery timeout" in caplog.text
    assert "ReadTimeout" in caplog.text
    assert secret_token not in caplog.text
