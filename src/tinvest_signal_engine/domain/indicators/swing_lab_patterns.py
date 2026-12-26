"""Registry for Swing Pattern Lab discovered multi-day detectors (pure stdlib only).

All detectors added here start in SHADOW automatically via Swing Pattern Lab audit;
they are never part of the static baseline allowlist.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

SwingLabDetectorFn = Callable[[str, str, "Sequence[DailyBar]"], "SwingCandidate | None"]

SWING_LAB_SHADOW_SIGNAL_TYPES: frozenset[str] = frozenset()

SWING_LAB_DETECTORS: tuple[SwingLabDetectorFn, ...] = ()


def detect_swing_lab_candidates(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    *,
    benchmark_bars: Sequence[DailyBar] = (),
) -> list[SwingCandidate]:
    """Run all registered Swing Pattern Lab detectors on ``bars``."""
    _ = benchmark_bars
    if not SWING_LAB_DETECTORS:
        return []
    out: list[SwingCandidate] = []
    for detector in SWING_LAB_DETECTORS:
        cand = detector(ticker, instrument_id, bars)
        if cand is not None:
            out.append(cand)
    return out
