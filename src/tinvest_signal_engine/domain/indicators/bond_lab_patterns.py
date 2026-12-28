"""Pure stdlib Bond Pattern Lab module (LONG-ONLY, medium-term 5-20d MOEX TQOB/TQCB)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import datetime

    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

BOND_LAB_CLASSES: tuple[str, ...] = ("TQOB", "TQCB")
BOND_DEFAULT_FEE_BPS_TQOB = 15.0
BOND_DEFAULT_FEE_BPS_TQCB = 25.0


@dataclass(frozen=True, slots=True)
class BondDailyBar:
    """Normalized daily OHLC + yield/duration bar for MOEX bond swing research."""

    ts: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    value_rub: float = 0.0
    yield_close: float | None = None
    duration_days: float | None = None
    coupon_pct: float | None = None
    days_to_maturity: int | None = None

    def to_daily_bar(self) -> DailyBar:
        from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

        return DailyBar(
            ts=self.ts,
            open=self.open,
            high=self.high,
            low=self.low,
            close=self.close,
            volume=self.volume,
        )


class BondLabDetectorFn(Protocol):
    """Callable signature for every Bond Pattern Lab detector."""

    def __call__(
        self,
        ticker: str,
        instrument_id: str,
        bars: Sequence[BondDailyBar],
        *,
        rgbi_bars: Sequence[DailyBar] = (),
        alias: str = "",
        coupon_pct: float | None = None,
        duration_days: float | None = None,
        days_to_maturity: int | None = None,
    ) -> SwingCandidate | None: ...


def simulate_bond_swing_trade(
    cand: SwingCandidate,
    future_bars: Sequence[BondDailyBar],
    *,
    fee_bps: float = BOND_DEFAULT_FEE_BPS_TQOB,
    coupon_pct: float = 0.0,
) -> tuple[float, bool, float]:
    """Simulate a LONG-ONLY spot bond swing trade with coupon accrual and stop-priority tie-break.

    Returns ``(net_return_pct, tp1_hit, mfe_pct)``.
    """
    entry = float(cand.entry_mid or 0.0)
    if entry <= 0.0 or not future_bars:
        return 0.0, False, 0.0
    stop = float(cand.stop_price or 0.0)
    tp1 = float(cand.tp1_price or 0.0)
    tp2 = float(cand.tp2_price or 0.0)

    tp1_hit = False
    mfe_pct = 0.0
    exit_price = float(future_bars[-1].close)
    exit_ts = future_bars[-1].ts

    for bar in future_bars:
        bar_mfe = ((bar.high - entry) / entry) * 100.0
        if bar_mfe > mfe_pct:
            mfe_pct = bar_mfe

        active_stop = entry if tp1_hit else stop
        # Conservative tie-break: stop checked BEFORE targets inside the same daily bar.
        if active_stop > 0.0 and bar.low <= active_stop:
            exit_price = active_stop
            exit_ts = bar.ts
            break
        if tp2 > 0.0 and bar.high >= tp2:
            tp1_hit = True
            exit_price = tp2
            exit_ts = bar.ts
            break
        if not tp1_hit and tp1 > 0.0 and bar.high >= tp1:
            tp1_hit = True

    gross_price_pct = ((exit_price - entry) / entry) * 100.0
    held_days = max(0, (exit_ts.date() - cand.detected_at.date()).days)
    accrued_coupon_pct = (max(0.0, float(coupon_pct)) * held_days) / 365.0
    fee_pct = max(0.0, float(fee_bps)) / 100.0
    net_pct = gross_price_pct + accrued_coupon_pct - fee_pct
    return net_pct, tp1_hit, mfe_pct


# Bond Pattern Lab registry (populated by autonomous nightly R&D iterations once OOS-gated).
BOND_LAB_DETECTORS: tuple[BondLabDetectorFn, ...] = ()
BOND_LAB_SHADOW_SIGNAL_TYPES: frozenset[str] = frozenset()
BOND_SIGNAL_LABELS_RU: dict[str, str] = {}


def detect_bond_lab_candidates(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BondDailyBar],
    *,
    rgbi_bars: Sequence[DailyBar] = (),
    alias: str = "",
    coupon_pct: float | None = None,
    duration_days: float | None = None,
    days_to_maturity: int | None = None,
) -> tuple[SwingCandidate, ...]:
    """Run all registered Bond Pattern Lab detectors; strictly enforce LONG-ONLY."""
    if not BOND_LAB_DETECTORS or not bars:
        return ()
    seen: set[str] = set()
    out: list[SwingCandidate] = []
    for detector in BOND_LAB_DETECTORS:
        cand = detector(
            ticker,
            instrument_id,
            bars,
            rgbi_bars=rgbi_bars,
            alias=alias,
            coupon_pct=coupon_pct,
            duration_days=duration_days,
            days_to_maturity=days_to_maturity,
        )
        if cand is None:
            continue
        if str(cand.direction or "").strip().lower() != "long":
            continue
        if cand.signal_type in seen:
            continue
        seen.add(cand.signal_type)
        out.append(cand)
    return tuple(out)
