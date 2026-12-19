"""Batch 126 tests: ClickHouse features_trade_bar_15m fast path & toDate(event_at) PK pruning."""

from __future__ import annotations

from datetime import datetime, timezone

from tinvest_signal_engine.services.market_pulse import ClickHouseMoexStatsAdapter


def _make_adapter() -> ClickHouseMoexStatsAdapter:
    return ClickHouseMoexStatsAdapter(
        base_url="http://127.0.0.1:8123",
        database="signal_engine",
        username="u",
        password="p",
    )


def test_multi_30m_uses_bar15m_fast_path_in_single_query() -> None:
    adapter = _make_adapter()
    queries: list[str] = []

    def fake_query(sql: str) -> list[dict[str, object]]:
        queries.append(sql)
        return [
            {"instrument_id": "SBER_TQBR", "bucket_utc": "2026-12-18 15:30:00", "close_px": 271.0},
            {"instrument_id": "GAZP_TQBR", "bucket_utc": "2026-12-18 15:30:00", "close_px": 130.5},
        ]

    adapter._query_json = fake_query  # type: ignore[method-assign]
    try:
        res = adapter.fetch_intraday_series_multi(
            ("SBER", "GAZP"),
            hours=84,
            bucket_minutes=30,
            limit=140,
            at=datetime(2026, 12, 18, 16, 0, tzinfo=timezone.utc),
        )
    finally:
        adapter.close()

    assert len(queries) == 1
    assert "features_trade_bar_15m" in queries[0]
    assert "HAVING sum(sum_qty) > 0" in queries[0]
    assert "LIMIT 140 BY instrument_id" in queries[0]
    assert "market_reference_ticks" not in queries[0]
    assert res["SBER"][0] == "SBER_TQBR"
    assert res["GAZP"][0] == "GAZP_TQBR"


def test_multi_1m_skips_preagg_bars_and_prunes_todate_pk() -> None:
    adapter = _make_adapter()
    queries: list[str] = []

    def fake_query(sql: str) -> list[dict[str, object]]:
        queries.append(sql)
        return [{"instrument_id": "SBER_TQBR", "bucket_utc": "2026-12-18 15:59:00", "close_px": 271.2}]

    adapter._query_json = fake_query  # type: ignore[method-assign]
    try:
        adapter.fetch_intraday_series_multi(
            ("SBER", "LKOH"),
            hours=6,
            bucket_minutes=1,
            limit=72,
            at=datetime(2026, 12, 18, 16, 0, tzinfo=timezone.utc),
        )
    finally:
        adapter.close()

    assert len(queries) == 1
    assert "features_trade_bar_" not in queries[0]
    assert "market_reference_ticks" in queries[0]
    assert "toDate(event_at) >= toDate('2026-12-18')" in queries[0]


def test_multi_15m_falls_back_to_ticks_when_bar15m_fails_or_empty() -> None:
    adapter = _make_adapter()
    queries: list[str] = []

    def fake_query_raise_first(sql: str) -> list[dict[str, object]]:
        queries.append(sql)
        if len(queries) == 1:
            raise RuntimeError("bar_15m unavailable")
        return [{"instrument_id": "SBER_TQBR", "bucket_utc": "2026-12-18 15:45:00", "close_px": 270.0}]

    adapter._query_json = fake_query_raise_first  # type: ignore[method-assign]
    try:
        res = adapter.fetch_intraday_series_multi(
            ("SBER", "GAZP"),
            hours=28,
            bucket_minutes=15,
            limit=96,
            at=datetime(2026, 12, 18, 16, 0, tzinfo=timezone.utc),
        )
    finally:
        adapter.close()

    assert len(queries) == 2
    assert "features_trade_bar_15m" in queries[0]
    assert "market_reference_ticks" in queries[1]
    assert "toDate(event_at) >= toDate('2026-12-17')" in queries[1]
    assert res["SBER"][0] == "SBER_TQBR"


def test_single_fetch_intraday_series_prunes_todate_pk() -> None:
    adapter = _make_adapter()
    queries: list[str] = []

    def fake_query(sql: str) -> list[dict[str, object]]:
        queries.append(sql)
        return [{"instrument_id": "SBER_TQBR", "bucket_utc": "2026-12-18 15:55:00", "close_px": 270.5}]

    adapter._query_json = fake_query  # type: ignore[method-assign]
    try:
        inst, rows = adapter.fetch_intraday_series(
            "SBER",
            hours=6,
            bucket_minutes=5,
            limit=72,
            at=datetime(2026, 12, 18, 16, 0, tzinfo=timezone.utc),
        )
    finally:
        adapter.close()

    assert inst == "SBER_TQBR" and len(rows) == 1
    assert len(queries) == 1
    assert "toDate(event_at) >= toDate('2026-12-18')" in queries[0]
