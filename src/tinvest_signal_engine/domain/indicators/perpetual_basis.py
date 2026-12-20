"""MOEX perpetual futures funding & spot-perp basis dislocation shadow detectors."""

from __future__ import annotations

import math
from dataclasses import dataclass
from statistics import fmean
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from collections.abc import Sequence

PERPETUAL_BASIS_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "perpetual_funding_extreme_long",
        "perpetual_funding_extreme_short",
        "spot_perp_basis_dislocation_long",
        "spot_perp_basis_dislocation_short",
    }
)

MOEX_PERPETUAL_TICKERS: tuple[str, ...] = (
    "USDRUBF",
    "CNYRUBF",
    "EURRUBF",
    "IMOEXF",
    "GLDRUBF",
    "SBERF",
    "GAZPF",
)


@dataclass(frozen=True, slots=True)
class PerpetualFundingSignal:
    signal_type: Literal[
        "perpetual_funding_extreme_long",
        "perpetual_funding_extreme_short",
    ]
    perp_ticker: str
    annualized_funding_pct: float
    baseline_funding_pct: float
    z_score: float


def detect_perpetual_funding_extreme(
    *,
    perp_ticker: str,
    annualized_funding_pct: float,
    funding_history_pct: Sequence[float],
    min_baseline_points: int = 14,
    z_threshold: float = 2.5,
    min_abs_funding_pct: float = 18.0,
) -> PerpetualFundingSignal | None:
    """Flag crowded retail positioning on MOEX perpetuals via funding extremes."""
    if not math.isfinite(annualized_funding_pct) or len(funding_history_pct) < min_baseline_points:
        return None
    if abs(annualized_funding_pct) < min_abs_funding_pct:
        return None
    base = fmean(funding_history_pct)
    std = math.sqrt(fmean((x - base) ** 2 for x in funding_history_pct))
    z = (annualized_funding_pct - base) / max(std, 2.0)
    if abs(z) < z_threshold:
        return None
    # Extremely positive funding = crowded longs -> squeeze risk SHORT
    sig_type: Literal["perpetual_funding_extreme_long", "perpetual_funding_extreme_short"] = (
        "perpetual_funding_extreme_short" if z > 0 else "perpetual_funding_extreme_long"
    )
    return PerpetualFundingSignal(
        signal_type=sig_type,
        perp_ticker=perp_ticker,
        annualized_funding_pct=round(annualized_funding_pct, 2),
        baseline_funding_pct=round(base, 2),
        z_score=round(z, 2),
    )


@dataclass(frozen=True, slots=True)
class SpotPerpBasisSignal:
    signal_type: Literal[
        "spot_perp_basis_dislocation_long",
        "spot_perp_basis_dislocation_short",
    ]
    perp_ticker: str
    basis_bps: float
    baseline_basis_bps: float
    z_score: float


def detect_spot_perp_basis_dislocation(
    *,
    perp_ticker: str,
    perp_price: float,
    spot_price: float,
    basis_history_bps: Sequence[float],
    min_baseline_points: int = 20,
    z_threshold: float = 2.5,
    min_deviation_bps: float = 20.0,
) -> SpotPerpBasisSignal | None:
    if perp_price <= 0 or spot_price <= 0 or len(basis_history_bps) < min_baseline_points:
        return None
    basis_bps = ((perp_price - spot_price) / spot_price) * 10_000.0
    base = fmean(basis_history_bps)
    std = math.sqrt(fmean((x - base) ** 2 for x in basis_history_bps))
    dev = basis_bps - base
    if abs(dev) < min_deviation_bps:
        return None
    z = dev / max(std, 4.0)
    if abs(z) < z_threshold:
        return None
    sig_type: Literal["spot_perp_basis_dislocation_long", "spot_perp_basis_dislocation_short"] = (
        "spot_perp_basis_dislocation_short" if z > 0 else "spot_perp_basis_dislocation_long"
    )
    return SpotPerpBasisSignal(
        signal_type=sig_type,
        perp_ticker=perp_ticker,
        basis_bps=round(basis_bps, 2),
        baseline_basis_bps=round(base, 2),
        z_score=round(z, 2),
    )
