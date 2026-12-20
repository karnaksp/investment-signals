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


def test_admin_pulse_includes_volatility_breakouts(monkeypatch) -> None:
    import json

    class _FakeRedis:
        def __init__(self) -> None:
            self._kv = {
                "market:moex:prices": json.dumps({"SBER_TQBR": {"last": 310.0, "change_pct": 2.1}}),
                "market:moex:levels": json.dumps({"SBER_TQBR": {"pdh": 305.0, "pdl": 295.0, "prev_close": 300.0}}),
            }

        def get(self, key: str):
            val = self._kv.get(key)
            return val.encode("utf-8") if val is not None else None

        def zcard(self, key: str) -> int:
            del key
            return 0

        def zrevrange(self, *_args, **_kwargs):
            return []

        def hgetall(self, key: str):
            del key
            return {}

        def lrange(self, *_args, **_kwargs):
            return []

    app = create_app()
    app.state.settings = replace(
        RuntimeSettings.from_env(service_name="api"),
        admin_api_token="test-secret-token",
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        _FakeRedis,
    )
    client = TestClient(app)
    resp = client.get("/admin/api/pulse", headers={"X-Admin-Token": "test-secret-token"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert isinstance(body["volatility_breakouts_up"], int)
    assert body["volatility_breakouts_up"] == 1
    assert isinstance(body["volatility_breakouts_down"], int)
    assert body["volatility_breakouts_down"] == 0
    assert isinstance(body["top_breakouts"], list)
    assert body["top_breakouts"][0]["ticker"] == "SBER"
    assert isinstance(body["notes_count"], int)
    assert body["notes_count"] == 0
    assert isinstance(body["breadth"], dict)
    assert body["breadth"]["advancing"] == 1
    assert body["breadth"]["above_pdh"] == 1
