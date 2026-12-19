"""Unit tests for ClickHouseMoexStatsAdapter.fetch_latest_prices fast-path and fallback merge."""

from __future__ import annotations

from datetime import datetime, timezone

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

    def fake_query(sql: str) -> list[dict[str, object]]:
        calls.append(sql)
        return _make_rows("SBER", 65, base_price=300.0)

    adapter._query_json = fake_query  # type: ignore[method-assign]
    now = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)
    result = adapter.fetch_latest_prices(at=now, min_instruments=60)

    assert len(calls) == 1
    assert "Europe/Moscow" in calls[0]
    assert len(result) == 65
    assert result["SBER0_TQBR"]["last"] == 301.0


def test_fetch_latest_prices_merges_fallback_without_overwriting_today() -> None:
    adapter = ClickHouseMoexStatsAdapter(base_url="http://localhost:8123", password="x")
    calls: list[str] = []

    def fake_query(sql: str) -> list[dict[str, object]]:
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
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    result = adapter.fetch_latest_prices(at=now, min_instruments=60)

    assert len(calls) == 2
    assert "SBER_TQBR" in result and "MXH7_SPBFUT" in result
    # Today's live tick must win over fallback
    assert result["SBER_TQBR"]["last"] == 306.0
    assert result["SBER_TQBR"]["change_pct"] == 2.0
    assert result["MXH7_SPBFUT"]["last"] == 282800.0
