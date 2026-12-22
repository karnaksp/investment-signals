"""Pure domain pre-entry alignment gate for intraday directional signals (C5 system)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from tinvest_signal_engine.domain.shadow_evaluation import (
    MAIN_SESSION_ONLY_STRUCTURAL_SIGNALS,
)

# Thin-market, gap, weekend, crypto, and cross-venue specialists are intentionally
# exempt from main-session and 1h/session-VWAP trend alignment blocks.
THIN_MARKET_SPECIALIST_SIGNALS: frozenset[str] = frozenset(
    {
        "evening_thin_dislocation_long",
        "evening_thin_dislocation_short",
        "morning_open_gap_play_long",
        "morning_open_gap_play_short",
        "morning_gap_continuation_long",
        "morning_gap_continuation_short",
        "clearing_trap_rebound_long",
        "clearing_trap_rebound_short",
        "clearing_momentum_long",
        "clearing_momentum_short",
        "prev_day_dump_open_bounce_long",
        "prev_day_pump_open_fade_short",
        "weekend_neo_anchor_fade_long",
        "weekend_neo_anchor_fade_short",
        "asia_eu_handover_long",
        "asia_eu_handover_short",
        "us_premarket_neo_lead_lag_long",
        "us_premarket_neo_lead_lag_short",
        "us_close_anchor_reversion_long",
        "us_close_anchor_reversion_short",
        "global_crypto_lead_lag_long",
        "global_crypto_lead_lag_short",
        "local_crypto_venue_spread_long",
        "local_crypto_venue_spread_short",
        "okx_funding_crowding_fade_long",
        "okx_funding_crowding_fade_short",
        "post_clearing_us_catchup_long",
        "post_clearing_us_catchup_short",
    }
)

# Directional intraday signals guarded by the C5 1h-trend + session-VWAP alignment gate.
DIRECTIONAL_ALIGNMENT_GUARDED_SIGNALS: frozenset[str] = (
    frozenset(
        {
            "price_jump",
            "confirmed_impulse_long",
            "confirmed_impulse_short",
            "aggressive_trade_burst",
            "futures_positioning",
        }
    )
    | MAIN_SESSION_ONLY_STRUCTURAL_SIGNALS
)


@dataclass(frozen=True, slots=True)
class AlignmentVerdict:
    allowed: bool
    reason: str
    pre_60m_pct: float | None = None
    dist_vwap_pct: float | None = None


def evaluate_pre_entry_alignment(
    *,
    signal_type: str,
    direction: str | None,
    entry_price: float,
    px_60m_ago: float | None,
    session_vwap: float | None,
    at_utc: datetime,
) -> AlignmentVerdict:
    """Block counter-trend intraday entries that oppose 1h momentum or session VWAP."""
    st = (signal_type or "").strip().lower()
    if (
        st not in DIRECTIONAL_ALIGNMENT_GUARDED_SIGNALS
        or st in THIN_MARKET_SPECIALIST_SIGNALS
        or direction not in {"long", "short"}
        or entry_price <= 0
    ):
        return AlignmentVerdict(allowed=True, reason="exempt")

    msk = at_utc + timedelta(hours=3)
    if msk.weekday() >= 5 or msk.hour < 10 or msk.hour >= 19:
        return AlignmentVerdict(allowed=False, reason="outside_main_session")

    sign = 1.0 if direction == "long" else -1.0
    pre_60m_pct = (
        ((entry_price - px_60m_ago) / px_60m_ago) * 100.0 * sign
        if px_60m_ago is not None and px_60m_ago > 0
        else None
    )
    dist_vwap_pct = (
        ((entry_price - session_vwap) / session_vwap) * 100.0 * sign
        if session_vwap is not None and session_vwap > 0
        else None
    )

    if pre_60m_pct is not None and pre_60m_pct < 0.0:
        return AlignmentVerdict(
            allowed=False,
            reason="counter_trend_60m",
            pre_60m_pct=round(pre_60m_pct, 4),
            dist_vwap_pct=round(dist_vwap_pct, 4) if dist_vwap_pct is not None else None,
        )
    if dist_vwap_pct is not None and dist_vwap_pct < 0.0:
        return AlignmentVerdict(
            allowed=False,
            reason="counter_session_vwap",
            pre_60m_pct=round(pre_60m_pct, 4) if pre_60m_pct is not None else None,
            dist_vwap_pct=round(dist_vwap_pct, 4),
        )
    return AlignmentVerdict(
        allowed=True,
        reason="aligned",
        pre_60m_pct=round(pre_60m_pct, 4) if pre_60m_pct is not None else None,
        dist_vwap_pct=round(dist_vwap_pct, 4) if dist_vwap_pct is not None else None,
    )
