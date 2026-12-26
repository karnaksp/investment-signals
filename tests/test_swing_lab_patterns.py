"""Tests for empty and populated Swing Pattern Lab detector registry."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
    SWING_LAB_DETECTORS,
    SWING_LAB_SHADOW_SIGNAL_TYPES,
    detect_swing_lab_candidates,
)
from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar


def _bars(n: int = 40) -> list[DailyBar]:
    base = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    return [
        DailyBar(
            ts=base + timedelta(days=i),
            open=100.0 + i * 0.2,
            high=101.0 + i * 0.2,
            low=99.0 + i * 0.2,
            close=100.5 + i * 0.2,
            volume=1000.0,
        )
        for i in range(n)
    ]


def test_swing_lab_registry_defaults_empty() -> None:
    assert isinstance(SWING_LAB_SHADOW_SIGNAL_TYPES, frozenset)
    assert isinstance(SWING_LAB_DETECTORS, tuple)
    assert detect_swing_lab_candidates("SBER", "SBER_TQBR", _bars()) == []
