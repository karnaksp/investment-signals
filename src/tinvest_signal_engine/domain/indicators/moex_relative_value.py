"""MOEX dual-class (ordinary/preferred) and sector leader-follower shadow detectors."""

from __future__ import annotations

import math
from dataclasses import dataclass
from statistics import fmean
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from collections.abc import Sequence

MOEX_RV_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "dual_class_spread_dislocation_long_common",
        "dual_class_spread_dislocation_long_pref",
        "sector_leader_follower_lag_long",
        "sector_leader_follower_lag_short",
        "cross_asset_catchup_long",
        "cross_asset_catchup_short",
        "gold_miner_catchup_long",
        "gold_miner_catchup_short",
        "energy_fx_exporter_catchup_long",
        "energy_fx_exporter_catchup_short",
    }
)

DUAL_CLASS_PAIRS: tuple[tuple[str, str], ...] = (
    ("SBER", "SBERP"),
    ("TATN", "TATNP"),
    ("SNGS", "SNGSP"),
    ("MTLR", "MTLRP"),
)

SECTOR_LEADER_PAIRS: tuple[tuple[str, str], ...] = (
    ("SBER_TQBR", "VTBR_TQBR"),
    ("SBER_TQBR", "T_TQBR"),
    ("LKOH_TQBR", "ROSN_TQBR"),
    ("LKOH_TQBR", "TATN_TQBR"),
    ("LKOH_TQBR", "NVTK_TQBR"),
    ("CHMF_TQBR", "MAGN_TQBR"),
)

CROSS_ASSET_CATCHUP_PAIRS: tuple[tuple[str, str], ...] = (
    ("GDH7_SPBFUT", "PLZL_TQBR"),
    ("GDZ6_SPBFUT", "PLZL_TQBR"),
    ("GDH7_SPBFUT", "SELG_TQBR"),
    ("GDZ6_SPBFUT", "SELG_TQBR"),
    ("SVH7_SPBFUT", "GMKN_TQBR"),
    ("SVZ6_SPBFUT", "GMKN_TQBR"),
    ("BMF7_SPBFUT", "LKOH_TQBR"),
    ("BMG7_SPBFUT", "LKOH_TQBR"),
    ("BMF7_SPBFUT", "ROSN_TQBR"),
    ("BMG7_SPBFUT", "ROSN_TQBR"),
    ("BMF7_SPBFUT", "TATN_TQBR"),
    ("BMG7_SPBFUT", "TATN_TQBR"),
    ("NGZ6_SPBFUT", "NVTK_TQBR"),
    ("NGF7_SPBFUT", "NVTK_TQBR"),
    ("NGZ6_SPBFUT", "GAZP_TQBR"),
    ("NGF7_SPBFUT", "GAZP_TQBR"),
    ("SIH7_SPBFUT", "SNGSP_TQBR"),
    ("SIZ6_SPBFUT", "SNGSP_TQBR"),
    ("SIH7_SPBFUT", "CHMF_TQBR"),
    ("CRH7_SPBFUT", "LKOH_TQBR"),
    ("CRZ6_SPBFUT", "LKOH_TQBR"),
    ("CRH7_SPBFUT", "ROSN_TQBR"),
)

GOLD_MINER_CATCHUP_PAIRS: tuple[tuple[str, str], ...] = (
    ("GDH7_SPBFUT", "PLZL_TQBR"),
    ("GDZ6_SPBFUT", "PLZL_TQBR"),
    ("GDH7_SPBFUT", "SELG_TQBR"),
    ("GDZ6_SPBFUT", "SELG_TQBR"),
)

ENERGY_FX_EXPORTER_PAIRS: tuple[tuple[str, str], ...] = (
    ("BMF7_SPBFUT", "LKOH_TQBR"),
    ("BMG7_SPBFUT", "LKOH_TQBR"),
    ("BMF7_SPBFUT", "ROSN_TQBR"),
    ("BMG7_SPBFUT", "ROSN_TQBR"),
    ("BMF7_SPBFUT", "TATN_TQBR"),
    ("BMG7_SPBFUT", "TATN_TQBR"),
    ("CRH7_SPBFUT", "LKOH_TQBR"),
    ("CRZ6_SPBFUT", "LKOH_TQBR"),
    ("CRH7_SPBFUT", "ROSN_TQBR"),
    ("NGZ6_SPBFUT", "NVTK_TQBR"),
    ("NGF7_SPBFUT", "NVTK_TQBR"),
)


@dataclass(frozen=True, slots=True)
class DualClassSpreadSignal:
    signal_type: Literal[
        "dual_class_spread_dislocation_long_common",
        "dual_class_spread_dislocation_long_pref",
    ]
    common_ticker: str
    pref_ticker: str
    ratio: float
    baseline_ratio: float
    z_score: float


def detect_dual_class_spread_dislocation(
    *,
    common_ticker: str,
    pref_ticker: str,
    common_price: float,
    pref_price: float,
    ratio_history: Sequence[float],
    has_dividend_news: bool = False,
    min_baseline_points: int = 30,
    z_threshold: float = 2.1,
) -> DualClassSpreadSignal | None:
    """Detect abnormal ordinary/preferred spread without a dividend news catalyst."""
    if has_dividend_news or common_price <= 0 or pref_price <= 0:
        return None
    if len(ratio_history) < min_baseline_points:
        return None
    ratio = common_price / pref_price
    base = fmean(ratio_history)
    std = math.sqrt(fmean((x - base) ** 2 for x in ratio_history))
    if std <= 1e-6:
        return None
    z = (ratio - base) / std
    if abs(z) < z_threshold:
        return None
    # ratio high -> common expensive relative to pref -> long pref; ratio low -> long common
    sig_type: Literal[
        "dual_class_spread_dislocation_long_common",
        "dual_class_spread_dislocation_long_pref",
    ] = (
        "dual_class_spread_dislocation_long_pref"
        if z > 0
        else "dual_class_spread_dislocation_long_common"
    )
    return DualClassSpreadSignal(
        signal_type=sig_type,
        common_ticker=common_ticker,
        pref_ticker=pref_ticker,
        ratio=round(ratio, 5),
        baseline_ratio=round(base, 5),
        z_score=round(z, 2),
    )


@dataclass(frozen=True, slots=True)
class SectorLeadLagSignal:
    signal_type: Literal[
        "sector_leader_follower_lag_long",
        "sector_leader_follower_lag_short",
    ]
    leader_ticker: str
    follower_ticker: str
    leader_move_bps: float
    follower_move_bps: float
    lag_bps: float


def detect_sector_leader_follower_lag(
    *,
    leader_ticker: str,
    follower_ticker: str,
    leader_move_bps: float,
    follower_move_bps: float,
    leader_volume_ratio: float,
    min_leader_move_bps: float = 40.0,
    min_volume_ratio: float = 1.6,
    min_lag_bps: float = 28.0,
) -> SectorLeadLagSignal | None:
    if leader_volume_ratio < min_volume_ratio:
        return None
    if abs(leader_move_bps) < min_leader_move_bps:
        return None
    lag = leader_move_bps - follower_move_bps
    if leader_move_bps > 0 and lag >= min_lag_bps and follower_move_bps <= leader_move_bps * 0.35:
        return SectorLeadLagSignal(
            signal_type="sector_leader_follower_lag_long",
            leader_ticker=leader_ticker,
            follower_ticker=follower_ticker,
            leader_move_bps=round(leader_move_bps, 2),
            follower_move_bps=round(follower_move_bps, 2),
            lag_bps=round(lag, 2),
        )
    if leader_move_bps < 0 and lag <= -min_lag_bps and follower_move_bps >= leader_move_bps * 0.35:
        return SectorLeadLagSignal(
            signal_type="sector_leader_follower_lag_short",
            leader_ticker=leader_ticker,
            follower_ticker=follower_ticker,
            leader_move_bps=round(leader_move_bps, 2),
            follower_move_bps=round(follower_move_bps, 2),
            lag_bps=round(lag, 2),
        )
    return None


@dataclass(frozen=True, slots=True)
class CrossAssetCatchupSignal:
    signal_type: str
    leader_ticker: str
    follower_ticker: str
    leader_move_bps: float
    follower_move_bps: float
    lag_bps: float


def detect_cross_asset_catchup(
    *,
    leader_ticker: str,
    follower_ticker: str,
    leader_move_bps: float,
    follower_move_bps: float,
    leader_volume_ratio: float,
    min_leader_move_bps: float = 35.0,
    min_volume_ratio: float = 1.4,
    min_lag_bps: float = 25.0,
) -> CrossAssetCatchupSignal | None:
    """Detect MOEX equity lagging a sharp move in metals or FX futures."""
    if leader_volume_ratio < min_volume_ratio:
        return None
    if abs(leader_move_bps) < min_leader_move_bps:
        return None
    lag = leader_move_bps - follower_move_bps
    if leader_move_bps > 0 and lag >= min_lag_bps and follower_move_bps <= leader_move_bps * 0.35:
        return CrossAssetCatchupSignal(
            signal_type="cross_asset_catchup_long",
            leader_ticker=leader_ticker,
            follower_ticker=follower_ticker,
            leader_move_bps=round(leader_move_bps, 2),
            follower_move_bps=round(follower_move_bps, 2),
            lag_bps=round(lag, 2),
        )
    if leader_move_bps < 0 and lag <= -min_lag_bps and follower_move_bps >= leader_move_bps * 0.35:
        return CrossAssetCatchupSignal(
            signal_type="cross_asset_catchup_short",
            leader_ticker=leader_ticker,
            follower_ticker=follower_ticker,
            leader_move_bps=round(leader_move_bps, 2),
            follower_move_bps=round(follower_move_bps, 2),
            lag_bps=round(lag, 2),
        )
    return None


def detect_gold_miner_catchup(
    *,
    leader_ticker: str,
    follower_ticker: str,
    leader_move_bps: float,
    follower_move_bps: float,
    leader_volume_ratio: float,
    min_leader_move_bps: float = 35.0,
    min_volume_ratio: float = 1.4,
    min_lag_bps: float = 25.0,
) -> CrossAssetCatchupSignal | None:
    """Detect MOEX gold miner lagging a gold futures impulse."""
    sig = detect_cross_asset_catchup(
        leader_ticker=leader_ticker,
        follower_ticker=follower_ticker,
        leader_move_bps=leader_move_bps,
        follower_move_bps=follower_move_bps,
        leader_volume_ratio=leader_volume_ratio,
        min_leader_move_bps=min_leader_move_bps,
        min_volume_ratio=min_volume_ratio,
        min_lag_bps=min_lag_bps,
    )
    if sig is None:
        return None
    suffix = "long" if sig.signal_type.endswith("_long") else "short"
    return CrossAssetCatchupSignal(
        signal_type=f"gold_miner_catchup_{suffix}",
        leader_ticker=sig.leader_ticker,
        follower_ticker=sig.follower_ticker,
        leader_move_bps=sig.leader_move_bps,
        follower_move_bps=sig.follower_move_bps,
        lag_bps=sig.lag_bps,
    )


def detect_energy_fx_exporter_catchup(
    *,
    leader_ticker: str,
    follower_ticker: str,
    leader_move_bps: float,
    follower_move_bps: float,
    leader_volume_ratio: float,
    min_leader_move_bps: float = 35.0,
    min_volume_ratio: float = 1.4,
    min_lag_bps: float = 25.0,
) -> CrossAssetCatchupSignal | None:
    """Detect Russian energy exporter lagging Brent, gas, or CNY/RUB futures."""
    sig = detect_cross_asset_catchup(
        leader_ticker=leader_ticker,
        follower_ticker=follower_ticker,
        leader_move_bps=leader_move_bps,
        follower_move_bps=follower_move_bps,
        leader_volume_ratio=leader_volume_ratio,
        min_leader_move_bps=min_leader_move_bps,
        min_volume_ratio=min_volume_ratio,
        min_lag_bps=min_lag_bps,
    )
    if sig is None:
        return None
    suffix = "long" if sig.signal_type.endswith("_long") else "short"
    return CrossAssetCatchupSignal(
        signal_type=f"energy_fx_exporter_catchup_{suffix}",
        leader_ticker=sig.leader_ticker,
        follower_ticker=sig.follower_ticker,
        leader_move_bps=sig.leader_move_bps,
        follower_move_bps=sig.follower_move_bps,
        lag_bps=sig.lag_bps,
    )
