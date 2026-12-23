"""Pure domain cost-aware Shadow Lab evaluation, regime breakdown, and auto-promotion gates."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.number_format import signed_float

if TYPE_CHECKING:
    from collections.abc import Sequence

# Automatic lifecycle gate thresholds (strict after MOEX costs + half-spread).
AUTO_DISABLE_MIN_SAMPLES = 20
AUTO_DISABLE_MAX_NET_AVG_BPS = -5.0
AUTO_PROMOTE_MIN_SAMPLES = 20
AUTO_PROMOTE_MIN_NET_AVG_BPS = 15.0
AUTO_PROMOTE_MIN_WIN_RATE_PCT = 52.0
AUTO_PROMOTE_MIN_ACTIVE_DAYS = 3
MAX_SINGLE_DAY_PNL_SHARE = 0.60

# General intraday 5m structural patterns that perform poorly during thin sessions
# (07:00-10:00, 19:00-24:00 MSK, and weekends). Thin-market specialist detectors
# (evening_thin_dislocation_*, morning_open_gap_*, prev_day_*, weekend_neo_*,
# global/local crypto, okx_funding_*, etc.) are intentionally excluded here.
MAIN_SESSION_ONLY_STRUCTURAL_SIGNALS: frozenset[str] = frozenset(
    {
        "bull_trap_short",
        "bear_trap_long",
        "ib_sweep_long",
        "ib_sweep_short",
        "impulse_shelf_long",
        "impulse_shelf_short",
        "absorption_pinbar_long",
        "absorption_pinbar_short",
        "oi_squeeze_breakout_long",
        "oi_squeeze_breakout_short",
        "pdh_sweep_short",
        "pdl_sweep_long",
        "trapped_aggressor_long",
        "trapped_aggressor_short",
        "fvg_retest_long",
        "fvg_retest_short",
        "cross_metal_lead_lag_long",
        "cross_metal_lead_lag_short",
    }
)


def shadow_promotion_criteria_dict() -> dict[str, float | int]:
    """Single source of truth for Shadow Lab auto-promotion and auto-disable gates."""
    return {
        "auto_promote_min_samples": AUTO_PROMOTE_MIN_SAMPLES,
        "auto_promote_min_net_avg_bps": AUTO_PROMOTE_MIN_NET_AVG_BPS,
        "auto_promote_min_win_rate_pct": AUTO_PROMOTE_MIN_WIN_RATE_PCT,
        "auto_promote_min_active_days": AUTO_PROMOTE_MIN_ACTIVE_DAYS,
        "max_single_day_pnl_share": MAX_SINGLE_DAY_PNL_SHARE,
        "auto_disable_min_samples": AUTO_DISABLE_MIN_SAMPLES,
        "auto_disable_max_net_avg_bps": AUTO_DISABLE_MAX_NET_AVG_BPS,
    }


def is_quiet_hours_msk(
    at_utc: datetime,
    *,
    start_hour_msk: int = 0,
    end_hour_msk: int = 7,
) -> bool:
    """Return True when ``at_utc`` falls inside the configured MSK quiet-hours window."""
    if start_hour_msk == end_hour_msk:
        return False
    ref = at_utc.replace(tzinfo=UTC) if at_utc.tzinfo is None else at_utc.astimezone(UTC)
    hour_msk = (ref + timedelta(hours=3)).hour
    if start_hour_msk < end_hour_msk:
        return start_hour_msk <= hour_msk < end_hour_msk
    return hour_msk >= start_hour_msk or hour_msk < end_hour_msk


def is_thin_session_blocked_signal(signal_type: str, at_utc: datetime) -> bool:
    """Return True when a general intraday 5m structural signal fires outside 10:00-19:00 MSK."""
    if signal_type not in MAIN_SESSION_ONLY_STRUCTURAL_SIGNALS:
        return False
    ref = at_utc.replace(tzinfo=UTC) if at_utc.tzinfo is None else at_utc.astimezone(UTC)
    base = ref + timedelta(hours=3)
    if base.weekday() >= 5:
        return True
    return base.hour < 10 or base.hour >= 19


def simulate_shadow_bar_path_bps(
    *,
    entry_price: float,
    is_long: bool,
    forward_bars: Sequence[tuple[float, float, float]],
    target_price: float | None = None,
    stop_price: float | None = None,
    default_tp_bps: float = 60.0,
    default_sl_bps: float = 50.0,
    cap_multiplier: float = 1.8,
    max_cap_bps: float = 150.0,
    recovery_bars: int = 9,
) -> float:
    """Simulate chronological (high, low, close) bar path with Smart Recovery cap (gross bps)."""
    if entry_price <= 0 or not forward_bars:
        return 0.0
    sign = 1.0 if is_long else -1.0
    if target_price is not None and target_price > 0:
        tp_valid = target_price > entry_price if is_long else target_price < entry_price
        tp_px = target_price if tp_valid else entry_price * (1.0 + sign * default_tp_bps / 10_000.0)
    else:
        tp_px = entry_price * (1.0 + sign * default_tp_bps / 10_000.0)
    if stop_price is not None and stop_price > 0:
        sl_valid = stop_price < entry_price if is_long else stop_price > entry_price
        sl_px = stop_price if sl_valid else entry_price * (1.0 - sign * default_sl_bps / 10_000.0)
    else:
        sl_px = entry_price * (1.0 - sign * default_sl_bps / 10_000.0)

    sl_dist = abs(entry_price - sl_px)
    cap_dist = min(entry_price * (max_cap_bps / 10_000.0), sl_dist * cap_multiplier)
    cap_px = entry_price - sign * cap_dist
    in_recovery = False
    rec_age = 0
    last_close = entry_price

    for high, low, close in forward_bars:
        if close <= 0:
            continue
        last_close = close
        eff_high = max(high, close) if high > 0 else close
        eff_low = min(low, close) if low > 0 else close
        hit_cap = eff_low <= cap_px if is_long else eff_high >= cap_px
        if hit_cap:
            return ((cap_px - entry_price) / entry_price) * 10_000.0 * sign
        if not in_recovery:
            hit_tp = eff_high >= tp_px if is_long else eff_low <= tp_px
            hit_sl = eff_low <= sl_px if is_long else eff_high >= sl_px
            if hit_sl:
                in_recovery = True
                rec_age = 0
                continue
            if hit_tp:
                return ((tp_px - entry_price) / entry_price) * 10_000.0 * sign
        else:
            rec_age += 1
            hit_be = eff_high >= entry_price if is_long else eff_low <= entry_price
            if hit_be:
                return 0.0
            if rec_age >= recovery_bars:
                return ((close - entry_price) / entry_price) * 10_000.0 * sign

    return ((last_close - entry_price) / entry_price) * 10_000.0 * sign


@dataclass(frozen=True, slots=True)
class ShadowCostModel:
    """Round-trip transaction cost model in basis points (1 bps = 0.01%)."""

    futures_round_trip_bps: float = 8.0
    equity_round_trip_bps: float = 12.0
    default_half_spread_bps: float = 2.0

    def round_trip_cost_bps(
        self,
        *,
        is_futures: bool,
        observed_spread_bps: float | None = None,
    ) -> float:
        base_fee = self.futures_round_trip_bps if is_futures else self.equity_round_trip_bps
        half_spread = (
            max(0.0, min(60.0, float(observed_spread_bps) * 0.5))
            if observed_spread_bps is not None and observed_spread_bps >= 0
            else self.default_half_spread_bps
        )
        return round(base_fee + half_spread, 2)


@dataclass(frozen=True, slots=True)
class ShadowObservation:
    """Single evaluated shadow event with gross directional return and regime."""

    signal_type: str
    ticker: str
    day_utc: str
    regime: str  # TREND | RANGE | THIN_SESSION | WEEKEND
    gross_return_bps: float
    cost_bps: float
    horizon_minutes: int = 30

    @property
    def net_return_bps(self) -> float:
        return self.gross_return_bps - self.cost_bps


@dataclass(frozen=True, slots=True)
class ShadowDetectorVerdict:
    """Aggregated cost-adjusted verdict for one shadow detector."""

    signal_type: str
    n: int
    active_days: int
    gross_avg_bps: float
    net_avg_bps: float
    avg_cost_bps: float
    gross_win_rate_pct: float
    net_win_rate_pct: float
    max_single_day_share: float
    gate_status: str  # AUTO_PROMOTED | SHADOW | DISABLE_NEGATIVE
    reason_ru: str
    by_regime: dict[str, dict[str, float | int]] = field(default_factory=dict)
    horizon_minutes: int = 30
    net_avg_30m_bps: float | None = None
    net_avg_60m_bps: float | None = None
    net_avg_120m_bps: float | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "signal_type": self.signal_type,
            "n": self.n,
            "active_days": self.active_days,
            "horizon_minutes": self.horizon_minutes,
            "gross_avg_bps": round(self.gross_avg_bps, 2),
            "net_avg_bps": round(self.net_avg_bps, 2),
            "net_avg_30m_bps": round(self.net_avg_30m_bps, 2) if self.net_avg_30m_bps is not None else round(self.net_avg_bps, 2),
            "net_avg_60m_bps": round(self.net_avg_60m_bps, 2) if self.net_avg_60m_bps is not None else None,
            "net_avg_120m_bps": round(self.net_avg_120m_bps, 2) if self.net_avg_120m_bps is not None else None,
            "avg_return_bps": round(self.net_avg_bps, 2),  # backward-compatible alias
            "avg_cost_bps": round(self.avg_cost_bps, 2),
            "positive_rate_pct": round(self.net_win_rate_pct, 1),
            "gross_win_rate_pct": round(self.gross_win_rate_pct, 1),
            "net_win_rate_pct": round(self.net_win_rate_pct, 1),
            "max_single_day_share": round(self.max_single_day_share, 2),
            "gate_status": self.gate_status,
            "reason_ru": self.reason_ru,
            "by_regime": self.by_regime,
        }


def evaluate_shadow_detector(
    signal_type: str,
    observations: Sequence[ShadowObservation],
) -> ShadowDetectorVerdict:
    """Compute net-of-cost metrics, stability checks, and automatic gate decision."""
    n = len(observations)
    if n == 0:
        return ShadowDetectorVerdict(
            signal_type=signal_type,
            n=0,
            active_days=0,
            gross_avg_bps=0.0,
            net_avg_bps=0.0,
            avg_cost_bps=0.0,
            gross_win_rate_pct=0.0,
            net_win_rate_pct=0.0,
            max_single_day_share=0.0,
            gate_status="SHADOW",
            reason_ru="Нет наблюдений",
        )

    gross_vals = [o.gross_return_bps for o in observations]
    net_vals = [o.net_return_bps for o in observations]
    cost_vals = [o.cost_bps for o in observations]

    gross_avg = sum(gross_vals) / n
    net_avg = sum(net_vals) / n
    avg_cost = sum(cost_vals) / n
    gross_wr = (sum(1 for v in gross_vals if v > 0) / n) * 100.0
    net_wr = (sum(1 for v in net_vals if v > 0) / n) * 100.0

    pnl_by_day: dict[str, float] = {}
    reg_buckets: dict[str, list[ShadowObservation]] = {}
    for o in observations:
        pnl_by_day[o.day_utc] = pnl_by_day.get(o.day_utc, 0.0) + o.net_return_bps
        reg_buckets.setdefault(o.regime, []).append(o)

    active_days = len(pnl_by_day)
    total_pos_day_pnl = sum(v for v in pnl_by_day.values() if v > 0)
    max_pos_day = max((v for v in pnl_by_day.values() if v > 0), default=0.0)
    max_day_share = (max_pos_day / total_pos_day_pnl) if total_pos_day_pnl > 0 else 1.0

    by_regime: dict[str, dict[str, float | int]] = {}
    for reg, items in sorted(reg_buckets.items()):
        rn = len(items)
        r_net = sum(i.net_return_bps for i in items) / rn
        r_wr = (sum(1 for i in items if i.net_return_bps > 0) / rn) * 100.0
        by_regime[reg] = {
            "n": rn,
            "net_avg_bps": round(r_net, 2),
            "net_win_rate_pct": round(r_wr, 1),
        }

    if n >= AUTO_DISABLE_MIN_SAMPLES and net_avg < AUTO_DISABLE_MAX_NET_AVG_BPS:
        status = "DISABLE_NEGATIVE"
        reason = f"Авто-отключён: net {signed_float(net_avg, 1)} б.п. после издержек (n={n})"
    elif (
        n >= AUTO_PROMOTE_MIN_SAMPLES
        and net_avg > AUTO_PROMOTE_MIN_NET_AVG_BPS
        and net_wr >= AUTO_PROMOTE_MIN_WIN_RATE_PCT
        and active_days >= AUTO_PROMOTE_MIN_ACTIVE_DAYS
        and (active_days < 4 or max_day_share <= MAX_SINGLE_DAY_PNL_SHARE)
    ):
        status = "AUTO_PROMOTED"
        reason = (
            f"Авто-промоушен в live: net {signed_float(net_avg, 1)} б.п., "
            f"винрейт {net_wr:.0f}%, {active_days} дн. (n={n})"
        )
    else:
        status = "SHADOW"
        if n < AUTO_PROMOTE_MIN_SAMPLES:
            reason = f"Накопление данных ({n}/{AUTO_PROMOTE_MIN_SAMPLES})"
        elif active_days < AUTO_PROMOTE_MIN_ACTIVE_DAYS:
            reason = f"Мало торговых дней ({active_days}/{AUTO_PROMOTE_MIN_ACTIVE_DAYS})"
        elif net_avg <= AUTO_PROMOTE_MIN_NET_AVG_BPS:
            reason = f"Net {signed_float(net_avg, 1)} б.п. ниже порога +{AUTO_PROMOTE_MIN_NET_AVG_BPS:.1f}"
        elif net_wr < AUTO_PROMOTE_MIN_WIN_RATE_PCT:
            reason = f"Винрейт {net_wr:.0f}% ниже {AUTO_PROMOTE_MIN_WIN_RATE_PCT:.0f}%"
        else:
            reason = f"Нестабильно: 1 день дал {max_day_share * 100:.0f}% прибыли"

    return ShadowDetectorVerdict(
        signal_type=signal_type,
        n=n,
        active_days=active_days,
        gross_avg_bps=gross_avg,
        net_avg_bps=net_avg,
        avg_cost_bps=avg_cost,
        gross_win_rate_pct=gross_wr,
        net_win_rate_pct=net_wr,
        max_single_day_share=max_day_share,
        gate_status=status,
        reason_ru=reason,
        by_regime=by_regime,
    )


def classify_bar_regime(dt_utc: datetime, prev_closes: Sequence[float]) -> str:
    """Classify 5m bar context into TREND | RANGE | THIN_SESSION | WEEKEND."""
    msk = dt_utc + timedelta(hours=3)
    if msk.weekday() >= 5:
        return "WEEKEND"
    hm = msk.hour * 60 + msk.minute
    if hm < 10 * 60 or hm >= 19 * 60:
        return "THIN_SESSION"
    if len(prev_closes) >= 6:
        p0 = float(prev_closes[0] or 0.0)
        p1 = float(prev_closes[-1] or 0.0)
        if p0 > 0 and abs((p1 - p0) / p0) >= 0.004:
            return "TREND"
    return "RANGE"


def select_best_horizon_verdict(
    signal_type: str,
    obs_30m: Sequence[ShadowObservation],
    obs_60m: Sequence[ShadowObservation],
    obs_120m: Sequence[ShadowObservation],
) -> ShadowDetectorVerdict:
    """Select the single best whole-detector horizon verdict without per-trade peeking."""
    v30 = evaluate_shadow_detector(signal_type, obs_30m)
    v60 = evaluate_shadow_detector(signal_type, obs_60m)
    v120 = evaluate_shadow_detector(signal_type, obs_120m)
    candidates = [(30, v30), (60, v60), (120, v120)]
    eligible = [(h, v) for h, v in candidates if v.n >= AUTO_PROMOTE_MIN_SAMPLES]
    if eligible:
        best_h, best_v = max(
            eligible,
            key=lambda item: (1 if item[1].gate_status == "AUTO_PROMOTED" else 0, item[1].net_avg_bps),
        )
    else:
        best_h, best_v = max(candidates, key=lambda item: (item[1].n, item[1].net_avg_bps))
    return replace(
        best_v,
        horizon_minutes=best_h,
        net_avg_30m_bps=v30.net_avg_bps if v30.n else None,
        net_avg_60m_bps=v60.net_avg_bps if v60.n else None,
        net_avg_120m_bps=v120.net_avg_bps if v120.n else None,
    )


def build_shadow_policy_state(
    verdicts: Sequence[ShadowDetectorVerdict],
    *,
    audited_at: str,
) -> dict[str, object]:
    """Build persisted automatic promotion/disable policy document."""
    auto_promoted = sorted(v.signal_type for v in verdicts if v.gate_status == "AUTO_PROMOTED")
    disabled = sorted(v.signal_type for v in verdicts if v.gate_status == "DISABLE_NEGATIVE")
    shadow_only = sorted(v.signal_type for v in verdicts if v.gate_status == "SHADOW")
    return {
        "audited_at": audited_at,
        "auto_promoted": auto_promoted,
        "disabled": disabled,
        "shadow": shadow_only,
    }


def resolve_effective_shadow_mode(
    signal_type: str,
    *,
    policy_state: dict[str, object] | None,
    manual_overrides: dict[str, str] | None = None,
) -> str:
    """Resolve effective mode (LIVE | SHADOW | OFF) honoring manual Cockpit overrides first."""
    ov = (manual_overrides or {}).get(signal_type)
    if ov in {"LIVE", "SHADOW", "OFF"}:
        return ov
    ps = policy_state or {}
    disabled = set(ps.get("disabled") or ())  # type: ignore[arg-type]
    if signal_type in disabled:
        return "OFF"
    promoted = set(ps.get("auto_promoted") or ())  # type: ignore[arg-type]
    if signal_type in promoted:
        return "LIVE"
    return "SHADOW"
