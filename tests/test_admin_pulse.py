"""Unit tests for Stage 8 Cockpit /admin/api/pulse endpoint and auth guard."""

from __future__ import annotations

from dataclasses import replace

from fastapi.testclient import TestClient

from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.services.api import create_app


def test_admin_pulse_requires_auth_and_returns_expected_shape(monkeypatch) -> None:
    app = create_app()
    base_settings = replace(
        RuntimeSettings.from_env(service_name="api"),
        admin_api_token="test-secret-token",
    )
    app.state.settings = base_settings
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        lambda: None,
    )
    client = TestClient(app)

    unauth = client.get("/admin/api/pulse")
    assert unauth.status_code in {401, 403}

    ok = client.get("/admin/api/pulse", headers={"X-Admin-Token": "test-secret-token"})
    assert ok.status_code == 200
    assert ok.json()["status"] == "redis_unavailable"
