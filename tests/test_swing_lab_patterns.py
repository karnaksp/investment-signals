"""Tests for Swing Pattern Lab detector registry and discovered Track 1+3 detectors."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from itertools import pairwise

from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
    SWING_LAB_DETECTORS,
    SWING_LAB_SHADOW_SIGNAL_TYPES,
    detect_swing_id_nr4_expansion_short,
    detect_swing_lab_candidates,
    detect_swing_nr7_context_break_short,
    detect_swing_sym_triangle_breakout_long,
    detect_swing_tight_3bar_coil_short,
)
from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
from tinvest_signal_engine.domain.signal_horizon import (
    SWING_SIGNAL_LABELS_RU,
    SWING_SIGNAL_TYPES,
)


def _weekdays(count: int, *, start: datetime | None = None) -> list[datetime]:
    cur = start or datetime(2026, 1, 5, 10, 0, tzinfo=UTC)  # Monday
    out: list[datetime] = []
    while len(out) < count:
        if cur.weekday() < 5:
            out.append(cur)
        cur += timedelta(days=1)
    return out


def _bars(n: int = 40) -> list[DailyBar]:
    dates = _weekdays(n)
    return [
        DailyBar(
            ts=dates[i],
            open=100.0 + i * 0.2,
            high=101.0 + i * 0.2,
            low=99.0 + i * 0.2,
            close=100.5 + i * 0.2,
            volume=1000.0,
        )
        for i in range(n)
    ]


def test_swing_lab_registry_metadata_and_monotonic_silence() -> None:
    expected = frozenset(
        {
            "swing_tight_3bar_coil_short",
            "swing_sym_triangle_breakout_long",
            "swing_nr7_context_break_short",
            "swing_id_nr4_expansion_short",
        }
    )
    assert expected == SWING_LAB_SHADOW_SIGNAL_TYPES
    assert len(SWING_LAB_DETECTORS) == 4
    for sig in expected:
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU
    assert detect_swing_lab_candidates("SBER", "SBER_TQBR", _bars()) == []


def test_tight_3bar_coil_short_triggers_and_ignores_weekends() -> None:
    dates = _weekdays(30)
    bars: list[DailyBar] = []
    for i in range(26):
        px = 100.0 + (2.0 if i % 2 == 0 else -2.0)
        bars.append(DailyBar(dates[i], px, px + 2.5, px - 2.5, px + 0.5, 1000.0))
    # Tight 3-bar coil (width 2.0 vs ATR20 ~5.0)
    bars.extend(DailyBar(dates[i], 100.0, 101.0, 99.0, 100.0, 800.0) for i in range(26, 29))
    # Expansion thrust breakdown with volume >= 1.25x and close near low
    bars.append(DailyBar(dates[29], 100.0, 100.5, 92.0, 92.5, 1600.0))

    cand = detect_swing_tight_3bar_coil_short("SBER", "SBER_TQBR", bars)
    assert cand is not None
    assert cand.signal_type == "swing_tight_3bar_coil_short"
    assert cand.direction == "short"

    # Weekend last bar must return None
    saturday = datetime(2026, 2, 14, 10, 0, tzinfo=UTC)
    assert saturday.weekday() == 5
    bars_sat = [*bars[:-1], DailyBar(saturday, 100.0, 100.5, 92.0, 92.5, 1600.0)]
    assert detect_swing_tight_3bar_coil_short("SBER", "SBER_TQBR", bars_sat) is None


def test_sym_triangle_breakout_long_triggers_and_ignores_weekends() -> None:
    dates = _weekdays(35)
    # Piecewise-linear zigzag inside a 28-bar triangle window:
    # peaks at idx 3 (112), 11 (109.5), 19 (107); troughs at idx 7 (90), 15 (92.5), 23 (95)
    anchors = [(0, 101.0), (3, 112.0), (7, 90.0), (11, 109.5), (15, 92.5), (19, 107.0), (23, 95.0), (27, 102.0)]
    win_prices: list[tuple[float, float, float, float]] = []
    for i in range(28):
        val = 102.0
        for (x0, y0), (x1, y1) in pairwise(anchors):
            if x0 <= i <= x1:
                val = y0 + (y1 - y0) * ((i - x0) / (x1 - x0))
                break
        win_prices.append((val - 0.3, val + 0.5, val - 0.5, val))

    warmup = [DailyBar(dates[i], 100.0, 101.5, 98.5, 100.0, 1000.0) for i in range(6)]
    triangle = [
        DailyBar(dates[6 + i], o, h, lo, c, 1000.0) for i, (o, h, lo, c) in enumerate(win_prices)
    ]
    bars = [*warmup, *triangle]
    # Upside expansion breakout above projected upper ~104.69 with TR >= 1.05 * ATR14 and volume >= 1.15x
    bars.append(DailyBar(dates[34], 102.5, 112.0, 102.0, 111.0, 1500.0))

    cand = detect_swing_sym_triangle_breakout_long("LKOH", "LKOH_TQBR", bars)
    assert cand is not None
    assert cand.signal_type == "swing_sym_triangle_breakout_long"
    assert cand.direction == "long"

    sunday = datetime(2026, 2, 22, 10, 0, tzinfo=UTC)
    assert sunday.weekday() == 6
    bars_sun = [*bars[:-1], DailyBar(sunday, 102.5, 112.0, 102.0, 111.0, 1500.0)]
    assert detect_swing_sym_triangle_breakout_long("LKOH", "LKOH_TQBR", bars_sun) is None


def test_nr7_context_break_short_triggers() -> None:
    base = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    bars: list[DailyBar] = []
    for i in range(23):
        px = 110.0 - i * 0.4
        bars.append(DailyBar(base + timedelta(days=i), px, px + 2.5, px - 2.5, px - 0.3, 1000.0))
    # NR7 bar (range 1.0 < prior 6 bars range 5.0)
    bars.append(DailyBar(base + timedelta(days=23), 100.0, 100.5, 99.5, 100.0, 900.0))
    # Breakdown bar below NR7 low and below 20d midpoint with volume >= 1.2x and close near low
    bars.append(DailyBar(base + timedelta(days=24), 99.8, 100.0, 94.0, 94.5, 1500.0))

    cand = detect_swing_nr7_context_break_short("SiH7", "SiH7_SPBFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_nr7_context_break_short"
    assert cand.direction == "short"


def test_id_nr4_expansion_short_triggers() -> None:
    base = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    bars: list[DailyBar] = []
    for i in range(18):
        px = 120.0 - i * 0.5
        bars.append(DailyBar(base + timedelta(days=i), px, px + 4.0, px - 4.0, px - 0.5, 1000.0))
    # Cooling ATR5 vs ATR20 with narrow bars
    for i in range(18, 22):
        px = 104.0 - (i - 18) * 0.2
        bars.append(DailyBar(base + timedelta(days=i), px, px + 1.8, px - 1.8, px, 900.0))
    # Mother bar
    bars.append(DailyBar(base + timedelta(days=22), 103.0, 105.0, 101.0, 102.5, 900.0))
    # Inside Day + NR4 bar
    bars.append(DailyBar(base + timedelta(days=23), 102.4, 102.9, 101.9, 102.1, 800.0))
    # Breakdown below ID/NR4 low and below 20d midpoint with close_pos <= 0.35
    bars.append(DailyBar(base + timedelta(days=24), 102.0, 102.2, 97.0, 97.5, 1000.0))

    cand = detect_swing_id_nr4_expansion_short("BRH7", "BRH7_SPBFUT", bars)
    assert cand is not None
    assert cand.signal_type == "swing_id_nr4_expansion_short"
    assert cand.direction == "short"
