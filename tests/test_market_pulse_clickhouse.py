"""Unit tests for ClickHouseMoexStatsAdapter.fetch_latest_prices fast-path and fallback merge."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from tinvest_signal_engine.services import shadow_evaluator
from tinvest_signal_engine.services.market_pulse import ClickHouseMoexStatsAdapter


def _make_rows(prefix: str, count: int, *, base_price: float = 100.0) -> list[dict[str, object]]:
    return [
        {
            "instrument_id": f"{prefix}{i}_TQBR",
            "first_px": base_price,
            "last_px": base_price + 1.0,
            "px_5m_ago": base_price + 0.5,
        }
        for i in range(count)
    ]


def test_fetch_latest_prices_uses_fast_path_only_when_enough_instruments() -> None:
    adapter = ClickHouseMoexStatsAdapter(base_url="http://localhost:8123", password="x")
    calls: list[str] = []

    def fake_query(sql: str, *, timeout_seconds: float | None = None) -> list[dict[str, object]]:
        calls.append(sql)
        return _make_rows("SBER", 65, base_price=300.0)

    adapter._query_json = fake_query  # type: ignore[method-assign]
    now = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    result = adapter.fetch_latest_prices(at=now, min_instruments=60)

    assert len(calls) == 1
    assert "Europe/Moscow" in calls[0]
    assert "toDate(event_at) >=" in calls[0]
    assert len(result) == 65
    assert result["SBER0_TQBR"]["last"] == 301.0


def test_fetch_latest_prices_merges_fallback_without_overwriting_today() -> None:
    adapter = ClickHouseMoexStatsAdapter(base_url="http://localhost:8123", password="x")
    calls: list[str] = []

    def fake_query(sql: str, *, timeout_seconds: float | None = None) -> list[dict[str, object]]:
        calls.append(sql)
        if len(calls) == 1:
            return [
                {"instrument_id": "SBER_TQBR", "first_px": 300.0, "last_px": 306.0, "px_5m_ago": 305.0},
            ]
        return [
            {"instrument_id": "SBER_TQBR", "first_px": 290.0, "last_px": 299.0, "px_5m_ago": 298.0},
            {"instrument_id": "MXH7_SPBFUT", "first_px": 280000.0, "last_px": 282800.0, "px_5m_ago": 282000.0},
        ]

    adapter._query_json = fake_query  # type: ignore[method-assign]
    now = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
    result = adapter.fetch_latest_prices(at=now, min_instruments=60)

    assert len(calls) == 2
    assert "toDate(event_at) >=" in calls[1]
    assert "SBER_TQBR" in result
    assert "MXH7_SPBFUT" in result
    # Today's live tick must win over fallback
    assert result["SBER_TQBR"]["last"] == 306.0
    assert result["SBER_TQBR"]["change_pct"] == 2.0
    assert result["MXH7_SPBFUT"]["last"] == 282800.0


def test_query_json_passes_cancel_and_max_execution_time_and_override_timeout() -> None:
    captured: list[tuple[dict[str, str], float | None, str]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        timeout_ext = request.extensions.get("timeout", {})
        read_timeout = timeout_ext.get("read") if isinstance(timeout_ext, dict) else None
        captured.append((params, read_timeout, request.content.decode("utf-8")))
        return httpx.Response(
            200,
            text=json.dumps({"instrument_id": "SBER_TQBR", "d": "2026-12-27", "hi": 280.0, "lo": 270.0, "cl": 275.0}) + "\n",
        )

    adapter = ClickHouseMoexStatsAdapter(base_url="http://ch.local:8123", password="p")
    adapter._client.close()
    adapter._client = httpx.Client(transport=httpx.MockTransport(_handler))
    try:
        adapter.fetch_prev_day_levels(at=datetime(2026, 12, 28, 12, 0, tzinfo=UTC))
    finally:
        adapter.close()

    assert len(captured) == 1
    params, read_timeout, sql = captured[0]
    assert params["cancel_http_readonly_queries_on_client_close"] == "1"
    assert params["max_execution_time"] == "45"
    assert read_timeout == 45.0
    assert "features_trade_bar_1m" in sql
    assert "toDate(bucket) >=" in sql


def test_fetch_prev_day_levels_falls_back_to_reference_ticks_when_bars_empty() -> None:
    queries: list[str] = []
    responses = [
        "",
        json.dumps(
            {
                "instrument_id": "SBER_TQBR",
                "d": "2026-12-27",
                "hi": 280.0,
                "lo": 270.0,
                "cl": 275.0,
                "op": 271.0,
                "main_cl": 274.0,
            }
        )
        + "\n",
    ]

    def _handler(request: httpx.Request) -> httpx.Response:
        queries.append(request.content.decode("utf-8"))
        return httpx.Response(200, text=responses.pop(0))

    adapter = ClickHouseMoexStatsAdapter(base_url="http://ch.local:8123", password="p")
    adapter._client.close()
    adapter._client = httpx.Client(transport=httpx.MockTransport(_handler))
    try:
        levels = adapter.fetch_prev_day_levels(at=datetime(2026, 12, 28, 12, 0, tzinfo=UTC))
    finally:
        adapter.close()

    assert len(queries) == 2
    assert "features_trade_bar_1m" in queries[0]
    assert "market_reference_ticks" in queries[1]
    assert levels["SBER_TQBR"]["pdh"] == 280.0


def test_refresh_moex_caches_prices_first_and_backs_off_failed_levels(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _MemRedis:
        def __init__(self) -> None:
            self.data: dict[str, str] = {}
            self.ttls: dict[str, int] = {}

        def get(self, key: str) -> str | None:
            return self.data.get(key)

        def set(self, key: str, value: str, ex: int | None = None) -> None:
            self.data[key] = value
            if ex is not None:
                self.ttls[key] = ex

        def ttl(self, key: str) -> int:
            return self.ttls.get(key, -2)

    order: list[str] = []
    levels_result: dict[str, dict[str, float]] = {}

    class _FakeAdapter:
        def __init__(self, **kwargs: Any) -> None:
            assert kwargs["timeout_seconds"] == 15.0

        def fetch_latest_prices(self) -> dict[str, dict[str, float]]:
            order.append("prices")
            return {"SBER_TQBR": {"last": 273.5, "change_pct": -1.2}}

        def fetch_prev_day_levels(self) -> dict[str, dict[str, float]]:
            order.append("levels")
            return dict(levels_result)

        def close(self) -> None:
            return None

    monkeypatch.setenv("CLICKHOUSE_HTTP_URL", "http://ch.local:8123")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "p")
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.ClickHouseMoexStatsAdapter",
        _FakeAdapter,
    )
    monkeypatch.setattr(shadow_evaluator, "_MOEX_LEVELS_RETRY_AFTER_MONO", 0.0)

    rc = _MemRedis()
    prices, levels = shadow_evaluator.refresh_moex_caches_in_redis(rc)
    assert order == ["prices", "levels"]
    assert "SBER_TQBR" in prices
    assert rc.ttls[shadow_evaluator.KEY_MOEX_PRICES] == 3600
    assert levels == {}
    assert shadow_evaluator._MOEX_LEVELS_RETRY_AFTER_MONO > 0.0

    # Immediate second cycle must NOT hammer ClickHouse for levels while in backoff.
    order.clear()
    shadow_evaluator.refresh_moex_caches_in_redis(rc)
    assert order == ["prices"]

    # After backoff clears and levels succeed, store with 6h TTL and backfill missing price keys.
    monkeypatch.setattr(shadow_evaluator, "_MOEX_LEVELS_RETRY_AFTER_MONO", 0.0)
    levels_result = {
        "SBER_TQBR": {"pdh": 278.0, "pdl": 272.0, "prev_close": 276.0, "last": 273.5},
        "GAZP_TQBR": {"pdh": 95.0, "pdl": 90.0, "prev_close": 93.0, "last": 91.2},
    }
    prices, levels = shadow_evaluator.refresh_moex_caches_in_redis(rc)
    assert rc.ttls[shadow_evaluator.KEY_MOEX_LEVELS] == 21600
    assert "SBER_TQBR" in levels
    assert "GAZP_TQBR" in prices
    assert shadow_evaluator._MOEX_LEVELS_RETRY_AFTER_MONO == 0.0
