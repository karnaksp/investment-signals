"""A secondary delivery worker must not compete for Telegram command updates."""

from unittest.mock import Mock

import pytest

from tinvest_signal_engine.adapters import signal_llm_factory
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.services import delivery_worker


class BootstrapFinished(Exception):
    pass


@pytest.mark.parametrize("enabled", [True, False])
def test_secondary_worker_can_disable_polling_without_disabling_delivery(monkeypatch, enabled):
    monkeypatch.setenv("TELEGRAM_COMMAND_LISTENER_ENABLED", str(enabled).lower())
    monkeypatch.setenv("MARKET_NEWS_PULSE_ENABLED", "false")
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setenv("GEMINI_ENABLED", "true")
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN_FILE", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY_FILE", raising=False)
    settings = RuntimeSettings.from_env(service_name="delivery_worker")
    assert settings.telegram_command_listener_enabled is enabled
    assert settings.gemini_enabled
    monkeypatch.setattr(delivery_worker, "configure_logging", lambda _: None)
    monkeypatch.setattr(delivery_worker, "start_reliability_metrics_server", lambda _: None)
    monkeypatch.setattr(signal_llm_factory, "create_llm_enrichment_service", lambda **_: None)
    monkeypatch.setattr(signal_llm_factory, "set_global_llm_service", lambda _: None)
    thread = Mock()
    monkeypatch.setattr("threading.Thread", thread)
    queue = Mock(side_effect=BootstrapFinished)
    monkeypatch.setattr(delivery_worker, "connect_delivery_queue", queue)
    with pytest.raises(BootstrapFinished):
        delivery_worker.main()
    assert thread.call_count == 2 * int(enabled)
    assert thread.return_value.start.call_count == 2 * int(enabled)
    queue.assert_called_once()


def test_command_listener_remains_enabled_by_default(monkeypatch):
    monkeypatch.delenv("TELEGRAM_COMMAND_LISTENER_ENABLED", raising=False)
    assert RuntimeSettings.from_env().telegram_command_listener_enabled
