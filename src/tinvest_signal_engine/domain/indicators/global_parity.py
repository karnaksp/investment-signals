"""Cross-contour Russian-market parity & global-lead/MOEX-lag shadow detectors."""

from __future__ import annotations

from dataclasses import dataclass
import math
from statistics import fmean
from typing import Literal, TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

GLOBAL_PARITY_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "global_commodity_lead_moex_lag_long",
        "global_commodity_lead_moex_lag_short",
        "contour_premium_dislocation_long",
        "contour_premium_dislocation_short",
    }
)


@dataclass(frozen=True, slots=True)
class GlobalLeadLagConfig:
    min_global_move_bps: float = 28.0
    min_lag_bps: float = 20.0
    beta: float = 1.0
    max_follower_move_bps: float = 18.0


@dataclass(frozen=True, slots=True)
class GlobalLeadLagSignal:
    signal_type: Literal[
        "global_commodity_lead_moex_lag_long",
        "global_commodity_lead_moex_lag_short",
    ]
    global_symbol: str
    moex_ticker: str
    global_move_bps: float
    moex_move_bps: float
    expected_moex_move_bps: float
    lag_bps: float


def detect_global_commodity_lead_moex_lag(
    *,
    global_symbol: str,
    moex_ticker: str,
    global_move_bps: float,
    moex_move_bps: float,
    config: GlobalLeadLagConfig | None = None,
) -> GlobalLeadLagSignal | None:
    """Detect when global commodity (COMEX/ICE) moved sharply while MOEX lagged."""
    if config is None:
        config = GlobalLeadLagConfig()
    if not (math.isfinite(global_move_bps) and math.isfinite(moex_move_bps)):
        return None
    if abs(global_move_bps) < config.min_global_move_bps:
        return None
    expected = global_move_bps * config.beta
    lag = expected - moex_move_bps
    if global_move_bps > 0 and moex_move_bps <= config.max_follower_move_bps and lag >= config.min_lag_bps:
        return GlobalLeadLagSignal(
            signal_type="global_commodity_lead_moex_lag_long",
            global_symbol=global_symbol,
            moex_ticker=moex_ticker,
            global_move_bps=round(global_move_bps, 2),
            moex_move_bps=round(moex_move_bps, 2),
            expected_moex_move_bps=round(expected, 2),
            lag_bps=round(lag, 2),
        )
    if global_move_bps < 0 and moex_move_bps >= -config.max_follower_move_bps and lag <= -config.min_lag_bps:
        return GlobalLeadLagSignal(
            signal_type="global_commodity_lead_moex_lag_short",
            global_symbol=global_symbol,
            moex_ticker=moex_ticker,
            global_move_bps=round(global_move_bps, 2),
            moex_move_bps=round(moex_move_bps, 2),
            expected_moex_move_bps=round(expected, 2),
            lag_bps=round(lag, 2),
        )
    return None


@dataclass(frozen=True, slots=True)
class ContourPremiumConfig:
    z_threshold: float = 2.5
    min_baseline_points: int = 20
    min_deviation_bps: float = 25.0


@dataclass(frozen=True, slots=True)
class ContourPremiumSignal:
    signal_type: Literal[
        "contour_premium_dislocation_long",
        "contour_premium_dislocation_short",
    ]
    moex_ticker: str
    synthetic_rub_price: float
    moex_rub_price: float
    premium_bps: float
    baseline_premium_bps: float
    z_score: float


def detect_contour_premium_dislocation(
    *,
    moex_ticker: str,
    global_usd_price: float,
    usd_rub_rate: float,
    moex_rub_price: float,
    premium_history_bps: Sequence[float],
    unit_scale: float = 1.0,
    config: ContourPremiumConfig | None = None,
) -> ContourPremiumSignal | None:
    """Detect closed-Russian-contour premium/discount extremes vs synthetic global RUB price."""
    if config is None:
        config = ContourPremiumConfig()
    if (
        global_usd_price <= 0
        or usd_rub_rate <= 0
        or moex_rub_price <= 0
        or unit_scale <= 0
        or len(premium_history_bps) < config.min_baseline_points
    ):
        return None
    synthetic = (global_usd_price * usd_rub_rate) / unit_scale
    if synthetic <= 0:
        return None
    premium_bps = ((moex_rub_price - synthetic) / synthetic) * 10_000.0
    baseline = fmean(premium_history_bps)
    var = fmean((x - baseline) ** 2 for x in premium_history_bps)
    std = math.sqrt(var)
    deviation = premium_bps - baseline
    if abs(deviation) < config.min_deviation_bps:
        return None
    z_score = deviation / max(std, 5.0)
    if abs(z_score) < config.z_threshold:
        return None
    # If local contour is abnormally expensive -> SHORT mean-reversion; abnormally cheap -> LONG
    sig_type: Literal["contour_premium_dislocation_long", "contour_premium_dislocation_short"] = (
        "contour_premium_dislocation_short"
        if z_score > 0
        else "contour_premium_dislocation_long"
    )
    return ContourPremiumSignal(
        signal_type=sig_type,
        moex_ticker=moex_ticker,
        synthetic_rub_price=round(synthetic, 4),
        moex_rub_price=round(moex_rub_price, 4),
        premium_bps=round(premium_bps, 2),
        baseline_premium_bps=round(baseline, 2),
        z_score=round(z_score, 2),
    )
