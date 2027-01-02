"""Pure domain regime-aware pattern statistics and auto-dampening policy."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

DAMPEN_MIN_SAMPLES = 10
DAMPEN_MAX_WIN_RATE_PCT = 35.0
DAMPEN_NOTIONAL_MULTIPLIER = 1.75
DAMPEN_RANGE_NEGATIVE_EV_MIN_SAMPLES = 20
MIN_REGIME_SAMPLES = 10
MIN_DISPLAY_SAMPLES = 10


VOLATILITY_CONTEXT_DETECTOR_TYPES: frozenset[str] = frozenset(
    {
        "volume_spike",
        "trade_rate_spike",
        "price_jump",
        "aggressive_trade_burst",
        "obi_dynamics",
        "spread_widening",
        "orderbook_imbalance",
        "liquidity_vacuum",
        "futures_positioning",
    }
)


def is_directional_pattern_type(signal_type: str) -> bool:
    """Return True only for explicit directional setups ending in _long or _short."""
    return (signal_type or "").strip().lower().endswith(("_long", "_short"))


def is_volatility_context_detector(signal_type: str) -> bool:
    """Return True for base volatility/microstructure/activity detectors (non-directional)."""
    return (signal_type or "").strip().lower() in VOLATILITY_CONTEXT_DETECTOR_TYPES


def normalize_market_regime_bucket(
    *,
    equity_regime: str = "",
    session_phase: str = "",
) -> str:
    """Map live MarketRegimeSnapshot fields into TREND | RANGE | THIN_SESSION | WEEKEND."""
    sp = (session_phase or "").upper()
    if "WEEKEND" in sp:
        return "WEEKEND"
    if "THIN" in sp or "EVENING" in sp or "MORNING" in sp:
        return "THIN_SESSION"
    eq = (equity_regime or "").upper()
    if eq in {"TREND_UP", "TREND_DOWN", "RISK_OFF_STRESS"}:
        return "TREND"
    if eq == "THIN_SESSION":
        return "THIN_SESSION"
    return "RANGE"


@dataclass(frozen=True, slots=True)
class RegimePatternStats:
    """Rolling pattern performance metrics scoped to a market regime (or ALL)."""

    signal_type: str
    regime: str
    n: int
    win_rate_pct: float
    net_avg_bps: float
    median_minutes: float
    dampened: bool
    notional_multiplier: float

    def to_dict(self) -> dict[str, float | int | bool | str]:
        return {
            "signal_type": self.signal_type,
            "regime": self.regime,
            "n": self.n,
            "win_rate_pct": round(self.win_rate_pct, 1),
            "net_avg_bps": round(self.net_avg_bps, 2),
            "median_minutes": round(self.median_minutes, 0),
            "dampened": self.dampened,
            "notional_multiplier": round(self.notional_multiplier, 2),
        }

    @classmethod
    def from_dict(cls, raw: dict[str, object]) -> RegimePatternStats:
        return cls(
            signal_type=str(raw.get("signal_type") or ""),
            regime=str(raw.get("regime") or "ALL"),
            n=int(raw.get("n") or 0),  # type: ignore[arg-type]
            win_rate_pct=float(raw.get("win_rate_pct") or 0.0),  # type: ignore[arg-type]
            net_avg_bps=float(raw.get("net_avg_bps") or 0.0),  # type: ignore[arg-type]
            median_minutes=float(raw.get("median_minutes") or 0.0),  # type: ignore[arg-type]
            dampened=bool(raw.get("dampened")),
            notional_multiplier=float(raw.get("notional_multiplier") or 1.0),  # type: ignore[arg-type]
        )


def evaluate_pattern_dampening(
    *,
    signal_type: str,
    regime: str,
    n: int,
    win_rate_pct: float,
    net_avg_bps: float,
    median_minutes: float,
) -> RegimePatternStats:
    """Flag underperforming patterns so delivery raises their notional filter to 1.75x."""
    dampened = (
        (
            n >= DAMPEN_MIN_SAMPLES
            and win_rate_pct < DAMPEN_MAX_WIN_RATE_PCT
            and net_avg_bps < 0.0
        )
        or (
            regime == "RANGE"
            and n >= DAMPEN_RANGE_NEGATIVE_EV_MIN_SAMPLES
            and net_avg_bps < 0.0
        )
    )
    return RegimePatternStats(
        signal_type=signal_type,
        regime=regime,
        n=n,
        win_rate_pct=win_rate_pct,
        net_avg_bps=net_avg_bps,
        median_minutes=median_minutes,
        dampened=dampened,
        notional_multiplier=DAMPEN_NOTIONAL_MULTIPLIER if dampened else 1.0,
    )


def select_regime_pattern_stats(
    stats_payload: dict[str, object] | None,
    *,
    signal_type: str,
    current_regime: str,
) -> RegimePatternStats | None:
    """Pick (signal_type, current_regime) stats when n>=10, else fall back to ALL (n>=10)."""
    if not is_directional_pattern_type(signal_type):
        return None
    if not isinstance(stats_payload, dict):
        return None
    bucket = stats_payload.get(signal_type)
    if not isinstance(bucket, dict):
        return None
    reg_raw = bucket.get(current_regime)
    if isinstance(reg_raw, dict):
        reg_stats = RegimePatternStats.from_dict(reg_raw)
        if reg_stats.n >= MIN_REGIME_SAMPLES:
            return reg_stats
    all_raw = bucket.get("ALL")
    if isinstance(all_raw, dict):
        all_stats = RegimePatternStats.from_dict(all_raw)
        if all_stats.n >= MIN_DISPLAY_SAMPLES:
            return all_stats
    return None


def format_regime_confidence_badge_ru(stats: RegimePatternStats) -> str:
    """Render concise Russian win-rate line for Telegram signal cards."""
    return f"📊 Винрейт: {stats.win_rate_pct:.0f}%"


def _extract_dict_wr_pct(entry: object, *, min_samples: int) -> float | None:
    if not isinstance(entry, dict):
        return None
    try:
        n = int(entry.get("n") or 0)
    except (TypeError, ValueError):
        return None
    if n < max(1, min_samples):
        return None
    raw_wr = entry.get("win_rate_pct")
    if raw_wr is None:
        raw_wr = entry.get("net_win_rate_pct")
    if raw_wr is None:
        raw_wr = entry.get("positive_rate_pct")
    if raw_wr is None:
        return None
    try:
        val = float(raw_wr)
    except (TypeError, ValueError):
        return None
    if not (0.0 <= val <= 100.0):
        return None
    return val


def resolve_signal_win_rate_pct(
    *,
    signal_type: str,
    current_regime: str = "RANGE",
    regime_stats_payload: Mapping[str, object] | None = None,
    stats_14d_payload: Mapping[str, object] | None = None,
    shadow_audit_payload: Mapping[str, object] | None = None,
    min_samples: int = 1,
) -> float | None:
    """Resolve best available win rate across regime, 14d/outcomes, and Shadow Lab audit."""
    st = (signal_type or "").strip()
    if not st:
        return None

    # 1. Regime-scoped directional stats when n >= 10
    if is_directional_pattern_type(st) and isinstance(regime_stats_payload, dict):
        chosen = select_regime_pattern_stats(
            regime_stats_payload,
            signal_type=st,
            current_regime=current_regime,
        )
        if chosen is not None and 0.0 <= chosen.win_rate_pct <= 100.0:
            return float(chosen.win_rate_pct)

    # 2. Combined 14d/30d live delivered & signal_outcomes stats
    if isinstance(stats_14d_payload, Mapping):
        wr = _extract_dict_wr_pct(stats_14d_payload.get(st), min_samples=min_samples)
        if wr is not None:
            return wr

    # 3. Regime stats ALL bucket fallback (even when 1 <= n < 10)
    if isinstance(regime_stats_payload, Mapping):
        bucket = regime_stats_payload.get(st)
        if isinstance(bucket, dict):
            wr = _extract_dict_wr_pct(bucket.get("ALL"), min_samples=min_samples)
            if wr is not None:
                return wr

    # 4. Shadow / Alpha Lab audit fallback for newly promoted or sparse detectors
    if isinstance(shadow_audit_payload, Mapping):
        dets = shadow_audit_payload.get("detectors")
        if isinstance(dets, list):
            for det in dets:
                if isinstance(det, dict) and str(det.get("signal_type") or "").strip() == st:
                    wr = _extract_dict_wr_pct(det, min_samples=min_samples)
                    if wr is not None:
                        return wr
        elif isinstance(dets, Mapping):
            wr = _extract_dict_wr_pct(dets.get(st), min_samples=min_samples)
            if wr is not None:
                return wr

    return None
