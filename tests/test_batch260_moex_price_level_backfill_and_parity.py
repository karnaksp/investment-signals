"""Batch 260 tests: backfill missing FORTS prices from levels and /breadth + /vol PDH/PDL parity."""

from __future__ import annotations

import json
from datetime import date

import pytest

from tinvest_signal_engine.domain.chart_models import build_breadth_summary_data
from tinvest_signal_engine.services import shadow_evaluator as se


def test_backfill_missing_prices_from_levels_preserves_live_and_skips_expired() -> None:
    prices = {
        "SBER_TQBR": {"last": 270.5, "change_pct": 1.2, "change_5m_pct": 0.1},
        "SIH7_SPBFUT": {"last": 85040.0, "change_pct": 0.3, "change_5m_pct": 0.05},
    }
    levels = {
        "SBER_TQBR": {"last": 265.0, "prev_close": 264.0, "pdh": 268.0, "pdl": 262.0},
        "CRH7_SPBFUT": {"last": 12.6565, "prev_close": 12.50, "pdh": 12.673, "pdl": 12.577},
        "GLH7_SPBFUT": {"last": 10217.0, "prev_close": 10150.0, "pdh": 10309.9, "pdl": 10122.7},
        "NAH7_SPBFUT": {"last": 28181.5, "prev_close": 28000.0, "pdh": 27996.5, "pdl": 27302.0},
        "CRZ5_SPBFUT": {"last": 13.1, "prev_close": 13.0, "pdh": 13.2, "pdl": 12.9},
        "BAD_SPBFUT": {"last": 0.0, "prev_close": 10.0, "pdh": 11.0, "pdl": 9.0},
    }
    merged = se._backfill_missing_prices_from_levels(prices, levels, today=date(2026, 12, 20))
    assert merged["SBER_TQBR"] == prices["SBER_TQBR"]
    assert merged["SIH7_SPBFUT"] == prices["SIH7_SPBFUT"]
    assert merged["CRH7_SPBFUT"]["last"] == pytest.approx(12.6565)
    assert merged["CRH7_SPBFUT"]["change_pct"] == pytest.approx(round((12.6565 - 12.50) / 12.50 * 100.0, 3))
    assert merged["CRH7_SPBFUT"]["change_5m_pct"] == 0.0
    assert merged["GLH7_SPBFUT"]["last"] == pytest.approx(10217.0)
    assert merged["NAH7_SPBFUT"]["last"] == pytest.approx(28181.5)
    assert "CRZ5_SPBFUT" not in merged
    assert "BAD_SPBFUT" not in merged


def test_refresh_moex_caches_backfills_prices_from_refreshed_levels(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}

        def get(self, key: str) -> str | None:
            return self.kv.get(key)

        def ttl(self, key: str) -> int:
            del key
            return -2

        def set(self, key: str, value: str, ex: int | None = None) -> None:
            del ex
            self.kv[key] = value

    class _FakeAdapter:
        def __init__(self, **kwargs: object) -> None:
            del kwargs

        def fetch_latest_prices(self) -> dict[str, dict[str, float]]:
            return {"SIH7_SPBFUT": {"last": 85040.0, "change_pct": 0.2, "change_5m_pct": 0.0}}

        def fetch_prev_day_levels(self) -> dict[str, dict[str, float]]:
            return {
                "SIH7_SPBFUT": {"last": 85000.0, "prev_close": 84900.0, "pdh": 85200.0, "pdl": 84700.0},
                "CRH7_SPBFUT": {"last": 12.6565, "prev_close": 12.6, "pdh": 12.673, "pdl": 12.577},
                "GLH7_SPBFUT": {"last": 10217.0, "prev_close": 10200.0, "pdh": 10309.9, "pdl": 10122.7},
            }

        def close(self) -> None:
            pass

    monkeypatch.setenv("CLICKHOUSE_HTTP_URL", "http://ch:8123")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "secret")
    import tinvest_signal_engine.services.market_pulse as mp

    monkeypatch.setattr(mp, "ClickHouseMoexStatsAdapter", _FakeAdapter)
    rc = _FakeRedis()
    prices, levels = se.refresh_moex_caches_in_redis(rc)
    stored_prices = json.loads(rc.kv[se.KEY_MOEX_PRICES])
    assert set(stored_prices.keys()) == {"SIH7_SPBFUT", "CRH7_SPBFUT", "GLH7_SPBFUT"}
    assert set(prices.keys()) == {"SIH7_SPBFUT", "CRH7_SPBFUT", "GLH7_SPBFUT"}
    assert set(levels.keys()) == {"SIH7_SPBFUT", "CRH7_SPBFUT", "GLH7_SPBFUT"}


def test_build_breadth_summary_rejects_degenerate_pdh_le_pdl() -> None:
    prices = {
        "SBER_TQBR": {"last": 270.0, "change_pct": 0.5},
        "FLAT_TQBR": {"last": 101.0, "change_pct": 0.0},
    }
    levels = {
        "SBER_TQBR": {"last": 270.0, "pdh": 272.0, "pdl": 268.0},
        "FLAT_TQBR": {"last": 101.0, "pdh": 100.0, "pdl": 100.0},
    }
    data = build_breadth_summary_data(prices, levels)
    assert data is not None
    assert data.levels_total == 1
    assert data.above_pdh == 0
    assert data.inside_range == 1
