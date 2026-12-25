"""Tests for resilient MOEX/global Redis TTLs and single-ticker ClickHouse fallback."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from tinvest_signal_engine.adapters.redis_global_venues import (
    DEFAULT_GLOBAL_VENUES_TTL_SECONDS,
)
from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
from tinvest_signal_engine.services import trader_copilot_service as tcs
from tinvest_signal_engine.services.market_pulse import ClickHouseMoexStatsAdapter


def test_default_redis_cache_ttls_are_900_seconds() -> None:
    store = RedisMarketRegimeStore(None)
    assert store._regime_ttl == 900
    assert store._quotes_ttl == 900
    assert DEFAULT_GLOBAL_VENUES_TTL_SECONDS == 900


def test_resolve_ticker_price_hits_redis_without_clickhouse_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    called = False

    def _unexpected_fallback(raw_ticker: str) -> tuple[str, float] | None:
        nonlocal called
        called = True
        return raw_ticker, 1.0

    monkeypatch.setattr(tcs, "_fetch_single_ticker_price_fallback", _unexpected_fallback)
    res = tcs._resolve_ticker_price_for_cmd(
        "RIH7", {"RIH7_SPBFUT": {"last": 86340.0}}
    )
    assert res == ("RIH7", 86340.0)
    assert called is False


def test_resolve_ticker_price_falls_back_on_redis_miss(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []

    def _fake_fallback(raw_ticker: str) -> tuple[str, float] | None:
        seen.append(raw_ticker)
        return "RIH7", 86340.0

    monkeypatch.setattr(tcs, "_fetch_single_ticker_price_fallback", _fake_fallback)
    assert tcs._resolve_ticker_price_for_cmd("RIH7", {}) == ("RIH7", 86340.0)
    assert seen == ["RIH7"]


def test_clickhouse_fetch_latest_price_for_ticker_sanitizes_and_parses() -> None:
    captured_sql: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        captured_sql.append(request.content.decode("utf-8"))
        row: dict[str, Any] = {"instrument_id": "RIH7_SPBFUT", "last_px": 86340.0}
        return httpx.Response(200, text=json.dumps(row) + "\n")

    adapter = ClickHouseMoexStatsAdapter(
        base_url="http://ch.local:8123",
        database="signal_engine",
        username="u",
        password="p",
    )
    adapter._client.close()
    adapter._client = httpx.Client(transport=httpx.MockTransport(_handler))
    try:
        assert adapter.fetch_latest_price_for_ticker("RIH7") == ("RIH7", 86340.0)
        adapter.fetch_latest_price_for_ticker("RIH7; DROP TABLE x")
        assert adapter.fetch_latest_price_for_ticker("!!!") is None
    finally:
        adapter.close()
    assert len(captured_sql) == 2
    assert "'RIH7_SPBFUT'" in captured_sql[0]
    assert "DROP TABLE" not in captured_sql[1]
    assert ";" not in captured_sql[1]
