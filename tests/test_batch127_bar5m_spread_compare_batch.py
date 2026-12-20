"""Batch 127 tests: features_trade_bar_5m fast path & batched /spread + /compare fetching."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import TYPE_CHECKING

from tinvest_signal_engine.services.market_pulse import ClickHouseMoexStatsAdapter
import tinvest_signal_engine.services.visual_card_service as vcs

if TYPE_CHECKING:
    import pytest


def _make_adapter() -> ClickHouseMoexStatsAdapter:
    return ClickHouseMoexStatsAdapter(
        base_url="http://127.0.0.1:8123",
        database="signal_engine",
        username="u",
        password="p",
    )


def test_multi_5m_uses_bar5m_fast_path_in_single_query() -> None:
    adapter = _make_adapter()
    queries: list[str] = []

    def fake_query(sql: str) -> list[dict[str, object]]:
        queries.append(sql)
        return [
            {"instrument_id": "SBER_TQBR", "bucket_utc": "2026-12-18 15:55:00", "close_px": 271.0},
            {"instrument_id": "GAZP_TQBR", "bucket_utc": "2026-12-18 15:55:00", "close_px": 130.5},
        ]

    adapter._query_json = fake_query  # type: ignore[method-assign]
    try:
        res = adapter.fetch_intraday_series_multi(
            ("SBER", "GAZP"),
            hours=6,
            bucket_minutes=5,
            limit=72,
            at=datetime(2026, 12, 18, 16, 0, tzinfo=timezone.utc),
        )
    finally:
        adapter.close()

    assert len(queries) == 1
    assert "features_trade_bar_5m" in queries[0]
    assert "HAVING sum(sum_qty) > 0" in queries[0]
    assert "LIMIT 72 BY instrument_id" in queries[0]
    assert "market_reference_ticks" not in queries[0]
    assert res["SBER"][0] == "SBER_TQBR"
    assert res["GAZP"][0] == "GAZP_TQBR"


def test_multi_5m_falls_back_to_ticks_when_bar5m_raises() -> None:
    adapter = _make_adapter()
    queries: list[str] = []

    def fake_query(sql: str) -> list[dict[str, object]]:
        queries.append(sql)
        if len(queries) == 1:
            raise RuntimeError("bar_5m unavailable")
        return [{"instrument_id": "SBER_TQBR", "bucket_utc": "2026-12-18 15:55:00", "close_px": 270.0}]

    adapter._query_json = fake_query  # type: ignore[method-assign]
    try:
        res = adapter.fetch_intraday_series_multi(
            ("SBER", "GAZP"),
            hours=6,
            bucket_minutes=5,
            limit=72,
            at=datetime(2026, 12, 18, 16, 0, tzinfo=timezone.utc),
        )
    finally:
        adapter.close()

    assert len(queries) == 2
    assert "features_trade_bar_5m" in queries[0]
    assert "market_reference_ticks" in queries[1]
    assert "toDate(event_at) >= toDate('2026-12-18')" in queries[1]
    assert res["SBER"][0] == "SBER_TQBR"


def test_spread_and_compare_use_batched_fetch(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[list[str]] = []
    closed = 0

    rows_a = [
        {"bucket_utc": f"2026-12-18 15:{m:02d}:00", "close_px": 270.0 + i * 0.4}
        for i, m in enumerate(range(0, 50, 5))
    ]
    rows_b = [
        {"bucket_utc": f"2026-12-18 15:{m:02d}:00", "close_px": 268.0 + i * 0.25}
        for i, m in enumerate(range(0, 50, 5))
    ]

    class _MultiStub:
        def fetch_intraday_series_multi(self, tickers, **_):
            calls.append(list(tickers))
            return {
                t: (f"{t}_TQBR", rows_a if idx == 0 else rows_b)
                for idx, t in enumerate(tickers)
            }

        def fetch_intraday_series(self, ticker, **_):
            return f"{ticker}_TQBR", rows_a

        def close(self) -> None:
            nonlocal closed
            closed += 1

    monkeypatch.setattr(vcs, "build_redis_client", lambda: None)
    monkeypatch.setattr(vcs, "_build_ch_adapter", _MultiStub)

    spread = vcs.build_spread_chart_card("SBER", "SBERP")
    compare = vcs.build_compare_chart_card("SBER", "GAZP", timeframe="4h")
    compare_same = vcs.build_compare_chart_card("SBER", "SBER", timeframe="4h")

    assert spread is not None and spread[0].startswith(b"\x89PNG\r\n\x1a\n")
    assert compare is not None and compare[0].startswith(b"\x89PNG\r\n\x1a\n")
    assert compare_same is not None and compare_same[0].startswith(b"\x89PNG\r\n\x1a\n")
    assert calls == [["SBER", "SBERP"], ["SBER", "GAZP"]]
    assert closed == 3
