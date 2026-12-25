"""Wave-2 5-minute institutional patterns: PDH/PDL Sweep, US Open Judas, Trapped Aggressor, FVG Retest, Cross-Metal Lead-Lag."""

from __future__ import annotations

import math
from dataclasses import dataclass
from statistics import fmean
from typing import TYPE_CHECKING, Literal
from zoneinfo import ZoneInfo

from tinvest_signal_engine.domain.us_market_calendar import is_us_market_trading_day

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence
    from datetime import date

    from .bull_trap import FiveMinuteBar

_MOSCOW = ZoneInfo("Europe/Moscow")

WAVE2_PATTERN_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "cross_metal_lead_lag_long",
        "cross_metal_lead_lag_short",
        "us_judas_long",
        "us_judas_short",
        "pdl_sweep_long",
        "pdh_sweep_short",
        "trapped_aggressor_long",
        "trapped_aggressor_short",
        "fvg_retest_long",
        "fvg_retest_short",
    }
)

# Strictly global/US-session-linked instruments (commodities, FX EUR/USD, US indices, crypto).
# Explicitly excludes domestic Russian equity futures (SR/GZ/LK/RN/VB/AL/CH/NL/PZ/MN/etc.),
# IMOEX/RTS (MX/MM/RI), RUB FX (SI/CR/EU), and all TQBR Russian shares.
US_SESSION_FORTS_ROOTS: frozenset[str] = frozenset(
    {
        "GD",
        "GL",
        "SV",
        "PT",
        "PD",
        "CE",
        "CU",
        "BR",
        "BM",
        "NG",
        "NR",
        "ED",
        "NA",
        "SF",
        "DJ",
        "R2",
        "DX",
        "BT",
    }
)

US_SESSION_EXPLICIT_TICKERS: frozenset[str] = frozenset(
    {
        "GLDRUBF",
        "SLVRUBF",
        "SP500F",
        "QQQF",
        "NASD",
        "SPYF",
        "BTCUSDF",
        "ETHUSDF",
        "SOLUSDF",
        "BTCUSDPERPA",
        "ETHUSDPERPA",
        "SOLUSDPERPA",
        "XRPUSDPERPA",
        "TRXUSDPERPA",
        "NVDAPERPA",
        "TSLAPERPA",
        "AMDPERPA",
        "AAPLPERPA",
        "AMZNPERPA",
        "GOOGLPERPA",
        "MSTRPERPA",
        "COINPERPA",
        "INTCPERPA",
        "MUPERPA",
        "NBISPERPA",
        "HOODPERPA",
        "NFLXPERPA",
        "METAPERPA",
        "MSFTPERPA",
        "PLTRPERPA",
    }
)


GLOBAL_FUTURE_EXTRA_FORTS_ROOTS: frozenset[str] = frozenset(
    {"W4", "CC", "KC", "SB", "OJ", "N2", "HS", "ET"}
)


def is_us_session_linked_ticker(ticker: str, class_code: str = "") -> bool:
    """Return True only when an instrument genuinely trades in US/global sessions."""
    clean = (ticker or "").strip().upper().split("_", maxsplit=1)[0]
    cls = (class_code or "").strip().upper()
    if not clean or cls == "TQBR":
        return False
    if clean in US_SESSION_EXPLICIT_TICKERS:
        return True
    if cls == "SPBDMFUT" and clean.endswith("PERPA"):
        return True
    return (
        len(clean) == 4
        and clean[2] in "FGHJKMNQUVXZ"
        and clean[3].isdigit()
        and clean[:2] in US_SESSION_FORTS_ROOTS
    )


def is_global_future_ticker(ticker: str, class_code: str = "") -> bool:
    """Return True for global/international futures and US/crypto perpetuals."""
    clean = (ticker or "").strip().upper().split("_", maxsplit=1)[0]
    cls = (class_code or "").strip().upper()
    if not clean or cls == "TQBR":
        return False
    if is_us_session_linked_ticker(clean, cls):
        return True
    return (
        len(clean) == 4
        and clean[2] in "FGHJKMNQUVXZ"
        and clean[3].isdigit()
        and clean[:2] in GLOBAL_FUTURE_EXTRA_FORTS_ROOTS
    )


def moscow_date_str(bar: FiveMinuteBar) -> str:
    return bar.bucket_start.astimezone(_MOSCOW).date().isoformat()


def _contiguous_segment(
    bars: Sequence[FiveMinuteBar],
    *,
    max_lookback: int,
    max_gap_seconds: int = 3600,
) -> list[FiveMinuteBar]:
    if not bars:
        return []
    bar_list = list(bars)
    seg: list[FiveMinuteBar] = [bar_list[-1]]
    idx = len(bar_list) - 2
    while idx >= 0 and len(seg) < max_lookback:
        gap = (seg[-1].bucket_start - bar_list[idx].bucket_start).total_seconds()
        if gap <= 0 or gap > max_gap_seconds:
            break
        seg.append(bar_list[idx])
        idx -= 1
    seg.reverse()
    return seg


def _range_z_score(ranges: Sequence[float], excursion: float, avg_range: float) -> float:
    if not ranges or avg_range <= 0:
        return 3.0
    variance = fmean((r - avg_range) ** 2 for r in ranges)
    std_range = math.sqrt(variance)
    raw_z = (
        (excursion - avg_range) / std_range
        if std_range > avg_range * 0.12
        else (excursion / avg_range) * 1.8
    )
    return min(15.0, max(2.5, raw_z))


# ---------------------------------------------------------------------------
# 1. Previous Day High / Low Liquidity Sweep (PDH / PDL SFP)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PdhPdlSweepConfig:
    bar_seconds: int = 300
    min_bar_trades: int = 20
    min_sweep_bps: float = 5.0
    max_sweep_bps: float = 55.0
    min_rejection_atr_multiple: float = 1.5
    min_volume_ratio: float = 1.35
    max_close_fraction: float = 0.35


@dataclass(frozen=True)
class PdhPdlSweepPattern:
    direction: Literal["long", "short"]
    bar_seconds: int
    prev_day_high: float
    prev_day_low: float
    swept_level: float
    sweep_extreme: float
    sweep_bps: float
    rejection_move_bps: float
    rejection_atr_multiple: float
    invalidation_price: float
    target_price: float
    trigger_open: float
    trigger_high: float
    trigger_low: float
    trigger_close: float
    trigger_volume: float
    avg_volume: float
    volume_ratio: float
    trigger_notional: float
    trigger_signed_delta_qty: float
    trigger_trade_count: int
    z_score: float


def _infer_prev_day_hl_from_bars(
    bar_list: list[FiveMinuteBar], today_msk: date
) -> tuple[float, float] | None:
    by_day: dict[date, list[FiveMinuteBar]] = {}
    for b in bar_list:
        d = b.bucket_start.astimezone(_MOSCOW).date()
        if d < today_msk:
            by_day.setdefault(d, []).append(b)
    if not by_day:
        return None
    latest_prev = max(by_day.keys())
    prev_bars = by_day[latest_prev]
    if len(prev_bars) < 4:
        return None
    return max(b.high for b in prev_bars), min(b.low for b in prev_bars)


def detect_pdh_pdl_sweep(
    bars: Sequence[FiveMinuteBar],
    *,
    prev_day_high: float | None = None,
    prev_day_low: float | None = None,
    config: PdhPdlSweepConfig | None = None,
) -> PdhPdlSweepPattern | None:
    """Detect first-of-day liquidity sweep above PDH or below PDL with 5m delta reversal."""
    if config is None:
        config = PdhPdlSweepConfig()

    bar_list = list(bars)
    if len(bar_list) < 12:
        return None
    trig = bar_list[-1]
    if trig.trade_count < config.min_bar_trades or trig.close <= 0:
        return None
    trig_range = trig.high - trig.low
    if trig_range <= 0:
        return None

    today_msk = trig.bucket_start.astimezone(_MOSCOW).date()
    pdh = prev_day_high
    pdl = prev_day_low
    if pdh is None or pdl is None or pdh <= 0 or pdl <= 0 or pdh <= pdl:
        inferred = _infer_prev_day_hl_from_bars(bar_list, today_msk)
        if inferred is None:
            return None
        pdh, pdl = inferred

    seg = _contiguous_segment(bar_list, max_lookback=22, max_gap_seconds=3600)
    if len(seg) < 10:
        return None
    pre = seg[-min(len(seg), 15) : -1]
    pre_ranges = [max(b.high - b.low, 1e-9) for b in pre]
    avg_rng = fmean(pre_ranges)
    avg_vol = fmean(b.volume for b in pre)
    vol_ratio = (trig.volume / avg_vol) if avg_vol > 0 else 1.0
    if avg_vol > 0 and vol_ratio < config.min_volume_ratio:
        return None

    prior_today = [
        b for b in bar_list[:-2] if b.bucket_start.astimezone(_MOSCOW).date() == today_msk
    ]
    sweep_window = (
        seg[-2:]
        if seg[-2].bucket_start.astimezone(_MOSCOW).date() == today_msk
        else [trig]
    )
    close_pos = (trig.close - trig.low) / trig_range

    # PDH Sweep -> SHORT
    sw_hi = max(b.high for b in sweep_window)
    if (
        sw_hi > pdh
        and (not prior_today or max(b.close for b in prior_today) <= pdh * 1.0015)
        and trig.close < pdh
        and trig.close < trig.open
        and trig.signed_delta_qty < 0.0
    ):
        sweep_bps = ((sw_hi - pdh) / pdh) * 10_000.0
        rej_move = sw_hi - trig.close
        rej_atr = rej_move / avg_rng
        if (
            config.min_sweep_bps <= sweep_bps <= config.max_sweep_bps
            and close_pos <= config.max_close_fraction
            and rej_atr >= config.min_rejection_atr_multiple
        ):
            return PdhPdlSweepPattern(
                direction="short",
                bar_seconds=config.bar_seconds,
                prev_day_high=pdh,
                prev_day_low=pdl,
                swept_level=pdh,
                sweep_extreme=sw_hi,
                sweep_bps=sweep_bps,
                rejection_move_bps=(rej_move / sw_hi) * 10_000.0,
                rejection_atr_multiple=rej_atr,
                invalidation_price=sw_hi,
                target_price=trig.close - max(rej_move * 0.85, trig.close * 0.0022),
                trigger_open=trig.open,
                trigger_high=trig.high,
                trigger_low=trig.low,
                trigger_close=trig.close,
                trigger_volume=trig.volume,
                avg_volume=avg_vol,
                volume_ratio=vol_ratio,
                trigger_notional=trig.notional,
                trigger_signed_delta_qty=trig.signed_delta_qty,
                trigger_trade_count=trig.trade_count,
                z_score=_range_z_score(pre_ranges, rej_move, avg_rng),
            )

    # PDL Sweep -> LONG
    sw_lo = min(b.low for b in sweep_window)
    if (
        0 < sw_lo < pdl
        and (not prior_today or min(b.close for b in prior_today) >= pdl * 0.9985)
        and trig.close > pdl
        and trig.close > trig.open
        and trig.signed_delta_qty > 0.0
    ):
        sweep_bps = ((pdl - sw_lo) / pdl) * 10_000.0
        rej_move = trig.close - sw_lo
        rej_atr = rej_move / avg_rng
        if (
            config.min_sweep_bps <= sweep_bps <= config.max_sweep_bps
            and (1.0 - close_pos) <= config.max_close_fraction
            and rej_atr >= config.min_rejection_atr_multiple
        ):
            return PdhPdlSweepPattern(
                direction="long",
                bar_seconds=config.bar_seconds,
                prev_day_high=pdh,
                prev_day_low=pdl,
                swept_level=pdl,
                sweep_extreme=sw_lo,
                sweep_bps=sweep_bps,
                rejection_move_bps=(rej_move / sw_lo) * 10_000.0,
                rejection_atr_multiple=rej_atr,
                invalidation_price=sw_lo,
                target_price=trig.close + max(rej_move * 0.85, trig.close * 0.0022),
                trigger_open=trig.open,
                trigger_high=trig.high,
                trigger_low=trig.low,
                trigger_close=trig.close,
                trigger_volume=trig.volume,
                avg_volume=avg_vol,
                volume_ratio=vol_ratio,
                trigger_notional=trig.notional,
                trigger_signed_delta_qty=trig.signed_delta_qty,
                trigger_trade_count=trig.trade_count,
                z_score=_range_z_score(pre_ranges, rej_move, avg_rng),
            )

    return None


# ---------------------------------------------------------------------------
# 2. US Open Judas Swing (16:30–17:50 MSK Sweep of 13:30–16:25 MSK Range)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class UsOpenJudasConfig:
    bar_seconds: int = 300
    pre_us_start_mins_msk: int = 13 * 60 + 30
    us_open_mins_msk: int = 16 * 60 + 30
    us_active_end_mins_msk: int = 17 * 60 + 50
    min_pre_us_bars: int = 8
    min_pre_us_range_bps: float = 15.0
    min_bar_trades: int = 20
    min_sweep_bps: float = 6.0
    max_sweep_bps: float = 55.0
    min_reentry_fraction: float = 0.15
    min_rejection_atr_multiple: float = 1.5
    min_volume_ratio: float = 1.40
    max_close_fraction: float = 0.35


@dataclass(frozen=True)
class UsOpenJudasPattern:
    direction: Literal["long", "short"]
    bar_seconds: int
    eu_low: float
    eu_high: float
    eu_mid: float
    eu_range_bps: float
    sweep_extreme: float
    sweep_bps: float
    rejection_move_bps: float
    rejection_atr_multiple: float
    reentry_fraction: float
    invalidation_price: float
    target_price: float
    trigger_open: float
    trigger_high: float
    trigger_low: float
    trigger_close: float
    trigger_volume: float
    avg_volume: float
    volume_ratio: float
    trigger_notional: float
    trigger_signed_delta_qty: float
    trigger_trade_count: int
    z_score: float


def detect_us_open_judas_swing(
    bars: Sequence[FiveMinuteBar],
    config: UsOpenJudasConfig | None = None,
) -> UsOpenJudasPattern | None:
    """Detect false NYMEX/COMEX/Nasdaq open breakout (16:30-17:50 MSK) of pre-US range."""
    if config is None:
        config = UsOpenJudasConfig()

    bar_list = list(bars)
    if len(bar_list) < max(4, config.min_pre_us_bars) + 3:
        return None
    trig = bar_list[-1]
    if trig.trade_count < config.min_bar_trades or trig.close <= 0:
        return None
    trig_range = trig.high - trig.low
    if trig_range <= 0:
        return None

    if not is_us_market_trading_day(trig.bucket_start):
        return None
    trig_msk = trig.bucket_start.astimezone(_MOSCOW)
    trig_mins = trig_msk.hour * 60 + trig_msk.minute
    if not (config.us_open_mins_msk <= trig_mins <= config.us_active_end_mins_msk):
        return None

    session_day = trig_msk.date()
    eu_bars: list[FiveMinuteBar] = []
    for b in bar_list[:-1]:
        b_msk = b.bucket_start.astimezone(_MOSCOW)
        if b_msk.date() != session_day:
            continue
        b_mins = b_msk.hour * 60 + b_msk.minute
        if config.pre_us_start_mins_msk <= b_mins < config.us_open_mins_msk:
            eu_bars.append(b)

    if len(eu_bars) < config.min_pre_us_bars:
        return None

    eu_high = max(b.high for b in eu_bars)
    eu_low = min(b.low for b in eu_bars)
    eu_range = eu_high - eu_low
    if eu_range <= 0 or eu_low <= 0:
        return None
    eu_range_bps = (eu_range / eu_low) * 10_000.0
    if eu_range_bps < config.min_pre_us_range_bps:
        return None

    seg = _contiguous_segment(bar_list, max_lookback=20, max_gap_seconds=3600)
    if len(seg) < 10:
        return None
    pre = seg[-min(len(seg), 15) : -1]
    pre_ranges = [max(b.high - b.low, 1e-9) for b in pre]
    avg_rng = fmean(pre_ranges)
    avg_vol = fmean(b.volume for b in pre)
    vol_ratio = (trig.volume / avg_vol) if avg_vol > 0 else 1.0
    if avg_vol > 0 and vol_ratio < config.min_volume_ratio:
        return None

    sweep_slice = [
        b
        for b in seg[-3:]
        if b.bucket_start.astimezone(_MOSCOW).date() == session_day
        and (b.bucket_start.astimezone(_MOSCOW).hour * 60 + b.bucket_start.astimezone(_MOSCOW).minute)
        >= config.us_open_mins_msk
    ] or [trig]
    eu_mid = (eu_high + eu_low) / 2.0
    close_pos = (trig.close - trig.low) / trig_range

    # Upper sweep -> SHORT reversal
    sw_hi = max(b.high for b in sweep_slice)
    if sw_hi > eu_high and trig.close < trig.open and trig.signed_delta_qty < 0.0:
        sweep_bps = ((sw_hi - eu_high) / eu_high) * 10_000.0
        reentry = (eu_high - trig.close) / eu_range
        rej_move = sw_hi - trig.close
        rej_atr = rej_move / avg_rng
        if (
            config.min_sweep_bps <= sweep_bps <= config.max_sweep_bps
            and reentry >= config.min_reentry_fraction
            and trig.close > eu_low
            and close_pos <= config.max_close_fraction
            and rej_atr >= config.min_rejection_atr_multiple
        ):
            return UsOpenJudasPattern(
                direction="short",
                bar_seconds=config.bar_seconds,
                eu_low=eu_low,
                eu_high=eu_high,
                eu_mid=eu_mid,
                eu_range_bps=eu_range_bps,
                sweep_extreme=sw_hi,
                sweep_bps=sweep_bps,
                rejection_move_bps=(rej_move / sw_hi) * 10_000.0,
                rejection_atr_multiple=rej_atr,
                reentry_fraction=reentry,
                invalidation_price=sw_hi,
                target_price=min(eu_mid, trig.close - max(eu_range * 0.40, trig.close * 0.0022)),
                trigger_open=trig.open,
                trigger_high=trig.high,
                trigger_low=trig.low,
                trigger_close=trig.close,
                trigger_volume=trig.volume,
                avg_volume=avg_vol,
                volume_ratio=vol_ratio,
                trigger_notional=trig.notional,
                trigger_signed_delta_qty=trig.signed_delta_qty,
                trigger_trade_count=trig.trade_count,
                z_score=_range_z_score(pre_ranges, rej_move, avg_rng),
            )

    # Lower sweep -> LONG reversal
    sw_lo = min(b.low for b in sweep_slice)
    if 0 < sw_lo < eu_low and trig.close > trig.open and trig.signed_delta_qty > 0.0:
        sweep_bps = ((eu_low - sw_lo) / eu_low) * 10_000.0
        reentry = (trig.close - eu_low) / eu_range
        rej_move = trig.close - sw_lo
        rej_atr = rej_move / avg_rng
        if (
            config.min_sweep_bps <= sweep_bps <= config.max_sweep_bps
            and reentry >= config.min_reentry_fraction
            and trig.close < eu_high
            and (1.0 - close_pos) <= config.max_close_fraction
            and rej_atr >= config.min_rejection_atr_multiple
        ):
            return UsOpenJudasPattern(
                direction="long",
                bar_seconds=config.bar_seconds,
                eu_low=eu_low,
                eu_high=eu_high,
                eu_mid=eu_mid,
                eu_range_bps=eu_range_bps,
                sweep_extreme=sw_lo,
                sweep_bps=sweep_bps,
                rejection_move_bps=(rej_move / sw_lo) * 10_000.0,
                rejection_atr_multiple=rej_atr,
                reentry_fraction=reentry,
                invalidation_price=sw_lo,
                target_price=max(eu_mid, trig.close + max(eu_range * 0.40, trig.close * 0.0022)),
                trigger_open=trig.open,
                trigger_high=trig.high,
                trigger_low=trig.low,
                trigger_close=trig.close,
                trigger_volume=trig.volume,
                avg_volume=avg_vol,
                volume_ratio=vol_ratio,
                trigger_notional=trig.notional,
                trigger_signed_delta_qty=trig.signed_delta_qty,
                trigger_trade_count=trig.trade_count,
                z_score=_range_z_score(pre_ranges, rej_move, avg_rng),
            )

    return None


# ---------------------------------------------------------------------------
# 3. Trapped Aggressor 2-Bar Footprint Engulfing (Long & Short)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class TrappedAggressorConfig:
    bar_seconds: int = 300
    lookback_bars: int = 12
    min_bar_trades: int = 20
    min_trapped_volume_ratio: float = 1.8
    min_engulf_volume_ratio: float = 1.4
    min_trapped_delta_share: float = 0.25
    min_engulf_delta_share: float = 0.15
    min_reversal_atr_multiple: float = 1.8
    max_close_fraction: float = 0.30


@dataclass(frozen=True)
class TrappedAggressorPattern:
    direction: Literal["long", "short"]
    bar_seconds: int
    trapped_bar_volume: float
    trapped_delta_qty: float
    trapped_delta_share: float
    extremum_price: float
    reversal_move_bps: float
    reversal_atr_multiple: float
    invalidation_price: float
    target_price: float
    trigger_open: float
    trigger_high: float
    trigger_low: float
    trigger_close: float
    trigger_volume: float
    avg_volume: float
    volume_ratio: float
    trigger_notional: float
    trigger_signed_delta_qty: float
    trigger_trade_count: int
    z_score: float


def detect_trapped_aggressor_engulfing(
    bars: Sequence[FiveMinuteBar],
    config: TrappedAggressorConfig | None = None,
) -> TrappedAggressorPattern | None:
    """Detect heavy 1-sided delta breakout bar immediately engulfed on the very next 5m bar."""
    if config is None:
        config = TrappedAggressorConfig()

    need = max(8, config.lookback_bars) + 2
    if len(bars) < need:
        return None
    seg = _contiguous_segment(bars, max_lookback=need + 4, max_gap_seconds=3600)
    if len(seg) < need:
        return None

    prev = seg[-2]
    trig = seg[-1]
    if (
        trig.trade_count < config.min_bar_trades
        or prev.volume <= 0
        or trig.volume <= 0
        or trig.close <= 0
    ):
        return None
    trig_range = trig.high - trig.low
    if trig_range <= 0:
        return None

    pre = seg[-(config.lookback_bars + 2) : -2]
    pre_ranges = [max(b.high - b.low, 1e-9) for b in pre]
    avg_rng = fmean(pre_ranges)
    avg_vol = fmean(b.volume for b in pre)
    if avg_vol <= 0:
        return None

    if prev.volume < config.min_trapped_volume_ratio * avg_vol:
        return None
    vol_ratio = trig.volume / avg_vol
    if vol_ratio < config.min_engulf_volume_ratio:
        return None

    prev_d_share = prev.signed_delta_qty / prev.volume
    trig_d_share = trig.signed_delta_qty / trig.volume
    close_pos = (trig.close - trig.low) / trig_range

    # Trapped aggressive buyers at high -> SHORT
    if (
        prev.high >= max(b.high for b in pre)
        and prev_d_share >= config.min_trapped_delta_share
        and trig.close < min(prev.open, prev.close)
        and trig.close < trig.open
        and trig_d_share <= -config.min_engulf_delta_share
        and close_pos <= config.max_close_fraction
    ):
        ext = max(prev.high, trig.high)
        rev_move = ext - trig.close
        rev_atr = rev_move / avg_rng
        if rev_atr >= config.min_reversal_atr_multiple:
            return TrappedAggressorPattern(
                direction="short",
                bar_seconds=config.bar_seconds,
                trapped_bar_volume=prev.volume,
                trapped_delta_qty=prev.signed_delta_qty,
                trapped_delta_share=prev_d_share,
                extremum_price=ext,
                reversal_move_bps=(rev_move / ext) * 10_000.0,
                reversal_atr_multiple=rev_atr,
                invalidation_price=ext,
                target_price=trig.close - max(rev_move * 0.75, trig.close * 0.0020),
                trigger_open=trig.open,
                trigger_high=trig.high,
                trigger_low=trig.low,
                trigger_close=trig.close,
                trigger_volume=trig.volume,
                avg_volume=avg_vol,
                volume_ratio=vol_ratio,
                trigger_notional=trig.notional,
                trigger_signed_delta_qty=trig.signed_delta_qty,
                trigger_trade_count=trig.trade_count,
                z_score=_range_z_score(pre_ranges, rev_move, avg_rng),
            )

    # Trapped aggressive sellers at low -> LONG
    if (
        prev.low <= min(b.low for b in pre)
        and prev_d_share <= -config.min_trapped_delta_share
        and trig.close > max(prev.open, prev.close)
        and trig.close > trig.open
        and trig_d_share >= config.min_engulf_delta_share
        and (1.0 - close_pos) <= config.max_close_fraction
    ):
        ext = min(prev.low, trig.low)
        rev_move = trig.close - ext
        rev_atr = rev_move / avg_rng
        if ext > 0 and rev_atr >= config.min_reversal_atr_multiple:
            return TrappedAggressorPattern(
                direction="long",
                bar_seconds=config.bar_seconds,
                trapped_bar_volume=prev.volume,
                trapped_delta_qty=prev.signed_delta_qty,
                trapped_delta_share=prev_d_share,
                extremum_price=ext,
                reversal_move_bps=(rev_move / ext) * 10_000.0,
                reversal_atr_multiple=rev_atr,
                invalidation_price=ext,
                target_price=trig.close + max(rev_move * 0.75, trig.close * 0.0020),
                trigger_open=trig.open,
                trigger_high=trig.high,
                trigger_low=trig.low,
                trigger_close=trig.close,
                trigger_volume=trig.volume,
                avg_volume=avg_vol,
                volume_ratio=vol_ratio,
                trigger_notional=trig.notional,
                trigger_signed_delta_qty=trig.signed_delta_qty,
                trigger_trade_count=trig.trade_count,
                z_score=_range_z_score(pre_ranges, rev_move, avg_rng),
            )

    return None


# ---------------------------------------------------------------------------
# 4. Fair Value Gap (FVG) Institutional Displacement + Retest Rejection
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FvgRetestConfig:
    bar_seconds: int = 300
    min_bars_since_fvg: int = 3
    max_bars_since_fvg: int = 11
    min_bar_trades: int = 20
    min_gap_bps: float = 6.0
    min_displacement_body_atr: float = 1.8
    min_displacement_vol_ratio: float = 1.8
    min_displacement_delta_share: float = 0.15
    min_retest_vol_ratio: float = 1.15
    max_close_fraction: float = 0.35


@dataclass(frozen=True)
class FvgRetestPattern:
    direction: Literal["long", "short"]
    bar_seconds: int
    bars_since_displacement: int
    fvg_low: float
    fvg_high: float
    fvg_gap_bps: float
    displacement_body_atr: float
    invalidation_price: float
    target_price: float
    trigger_open: float
    trigger_high: float
    trigger_low: float
    trigger_close: float
    trigger_volume: float
    avg_volume: float
    volume_ratio: float
    trigger_notional: float
    trigger_signed_delta_qty: float
    trigger_trade_count: int
    z_score: float


def detect_fvg_displacement_retest(
    bars: Sequence[FiveMinuteBar],
    config: FvgRetestConfig | None = None,
) -> FvgRetestPattern | None:
    """Detect sniper first-retest bounce from a high-volume 3-candle Fair Value Gap."""
    if config is None:
        config = FvgRetestConfig()

    if len(bars) < 16:
        return None
    seg = _contiguous_segment(bars, max_lookback=26, max_gap_seconds=3600)
    if len(seg) < 16:
        return None

    trig = seg[-1]
    if trig.trade_count < config.min_bar_trades or trig.close <= 0:
        return None
    trig_range = trig.high - trig.low
    if trig_range <= 0:
        return None

    pre14 = seg[-15:-1]
    pre_ranges = [max(b.high - b.low, 1e-9) for b in pre14]
    avg_rng = fmean(pre_ranges)
    avg_vol = fmean(b.volume for b in pre14)
    if avg_vol <= 0:
        return None
    vol_ratio = trig.volume / avg_vol
    if vol_ratio < config.min_retest_vol_ratio:
        return None
    close_pos = (trig.close - trig.low) / trig_range

    max_k = min(config.max_bars_since_fvg, len(seg) - 4)
    for k_ago in range(config.min_bars_since_fvg, max_k + 1):
        c1 = seg[-k_ago - 2]
        c2 = seg[-k_ago - 1]
        c3 = seg[-k_ago]
        between = seg[-k_ago + 1 : -1]
        if c2.volume < config.min_displacement_vol_ratio * avg_vol or c2.volume <= 0:
            continue
        c2_d_share = c2.signed_delta_qty / c2.volume

        # Bullish FVG: c3.low > c1.high
        if c3.low > c1.high and c1.high > 0:
            gap = c3.low - c1.high
            gap_bps = (gap / c1.high) * 10_000.0
            disp_body = c2.close - c2.open
            disp_atr = disp_body / avg_rng
            # First fresh retest check: earlier intermediate bars didn't already touch deep inside FVG
            already_tested = any(b.low <= c3.low - 0.25 * gap for b in between[:-1])
            if (
                gap_bps >= config.min_gap_bps
                and disp_atr >= config.min_displacement_body_atr
                and c2_d_share >= config.min_displacement_delta_share
                and not already_tested
                and all(b.close >= c1.high for b in between)
                and trig.low <= c3.low
                and trig.close > c3.low
                and trig.close > trig.open
                and trig.signed_delta_qty > 0.0
                and (1.0 - close_pos) <= config.max_close_fraction
            ):
                stop_p = min(trig.low, c1.low)
                return FvgRetestPattern(
                    direction="long",
                    bar_seconds=config.bar_seconds,
                    bars_since_displacement=k_ago,
                    fvg_low=c1.high,
                    fvg_high=c3.low,
                    fvg_gap_bps=gap_bps,
                    displacement_body_atr=disp_atr,
                    invalidation_price=stop_p,
                    target_price=trig.close + max(disp_body * 0.85, trig.close * 0.0022),
                    trigger_open=trig.open,
                    trigger_high=trig.high,
                    trigger_low=trig.low,
                    trigger_close=trig.close,
                    trigger_volume=trig.volume,
                    avg_volume=avg_vol,
                    volume_ratio=vol_ratio,
                    trigger_notional=trig.notional,
                    trigger_signed_delta_qty=trig.signed_delta_qty,
                    trigger_trade_count=trig.trade_count,
                    z_score=_range_z_score(pre_ranges, disp_body, avg_rng),
                )

        # Bearish FVG: c3.high < c1.low
        if c3.high < c1.low and c3.high > 0:
            gap = c1.low - c3.high
            gap_bps = (gap / c3.high) * 10_000.0
            disp_body = c2.open - c2.close
            disp_atr = disp_body / avg_rng
            already_tested = any(b.high >= c3.high + 0.25 * gap for b in between[:-1])
            if (
                gap_bps >= config.min_gap_bps
                and disp_atr >= config.min_displacement_body_atr
                and c2_d_share <= -config.min_displacement_delta_share
                and not already_tested
                and all(b.close <= c1.low for b in between)
                and trig.high >= c3.high
                and trig.close < c3.high
                and trig.close < trig.open
                and trig.signed_delta_qty < 0.0
                and close_pos <= config.max_close_fraction
            ):
                stop_p = max(trig.high, c1.high)
                return FvgRetestPattern(
                    direction="short",
                    bar_seconds=config.bar_seconds,
                    bars_since_displacement=k_ago,
                    fvg_low=c3.high,
                    fvg_high=c1.low,
                    fvg_gap_bps=gap_bps,
                    displacement_body_atr=disp_atr,
                    invalidation_price=stop_p,
                    target_price=trig.close - max(disp_body * 0.85, trig.close * 0.0022),
                    trigger_open=trig.open,
                    trigger_high=trig.high,
                    trigger_low=trig.low,
                    trigger_close=trig.close,
                    trigger_volume=trig.volume,
                    avg_volume=avg_vol,
                    volume_ratio=vol_ratio,
                    trigger_notional=trig.notional,
                    trigger_signed_delta_qty=trig.signed_delta_qty,
                    trigger_trade_count=trig.trade_count,
                    z_score=_range_z_score(pre_ranges, disp_body, avg_rng),
                )

    return None


# ---------------------------------------------------------------------------
# 5. Cross-Metal Lead-Lag (Gold GD -> Silver SV / Platinum PT)
# ---------------------------------------------------------------------------

_METAL_FOLLOWER_BETAS: dict[str, float] = {
    "SV": 1.20,
    "PT": 0.90,
}


@dataclass(frozen=True)
class CrossMetalLeadLagConfig:
    bar_seconds: int = 300
    horizon_bars: int = 3  # 15 minutes
    min_bar_trades: int = 20
    min_leader_move_bps: float = 20.0
    min_divergence_bps: float = 22.0
    max_follower_already_moved_bps: float = 35.0


@dataclass(frozen=True)
class CrossMetalLeadLagPattern:
    direction: Literal["long", "short"]
    bar_seconds: int
    leader_instrument_id: str
    leader_ticker: str
    beta: float
    leader_move_bps: float
    follower_move_bps: float
    expected_follower_bps: float
    lag_bps: float
    leader_close: float
    invalidation_price: float
    target_price: float
    trigger_open: float
    trigger_high: float
    trigger_low: float
    trigger_close: float
    trigger_volume: float
    avg_volume: float
    volume_ratio: float
    trigger_notional: float
    trigger_signed_delta_qty: float
    trigger_trade_count: int
    z_score: float


def resolve_precious_metal_leader(
    follower_instrument_id: str,
    available_instrument_ids: Iterable[str],
) -> tuple[str, float] | None:
    """Resolve matching-maturity GD*_SPBFUT leader for SV* or PT* follower."""
    if not follower_instrument_id.endswith("_SPBFUT"):
        return None
    ticker = follower_instrument_id[: -len("_SPBFUT")]
    if len(ticker) < 4:
        return None
    prefix = ticker[:2]
    beta = _METAL_FOLLOWER_BETAS.get(prefix)
    if beta is None:
        return None
    maturity_suffix = ticker[2:]  # e.g. 'Z6', 'H7'
    exact_leader = f"GD{maturity_suffix}_SPBFUT"
    avail = set(available_instrument_ids)
    if exact_leader in avail:
        return exact_leader, beta
    gd_candidates = sorted(
        iid for iid in avail if iid.startswith("GD") and iid.endswith("_SPBFUT")
    )
    if gd_candidates:
        return gd_candidates[0], beta
    return None


def detect_cross_metal_lead_lag(
    *,
    follower_instrument_id: str,
    follower_bars: Sequence[FiveMinuteBar],
    bars_by_instrument: Mapping[str, Sequence[FiveMinuteBar]],
    config: CrossMetalLeadLagConfig | None = None,
) -> CrossMetalLeadLagPattern | None:
    """Detect 15m Silver/Platinum catch-up opportunity when Gold moves strongly first."""
    if config is None:
        config = CrossMetalLeadLagConfig()

    resolved = resolve_precious_metal_leader(
        follower_instrument_id, bars_by_instrument.keys()
    )
    if resolved is None:
        return None
    leader_id, beta = resolved
    leader_seq = bars_by_instrument.get(leader_id)
    if not leader_seq:
        return None

    f_list = list(follower_bars)
    l_list = list(leader_seq)
    need = config.horizon_bars + 8
    if len(f_list) < need or len(l_list) < config.horizon_bars + 1:
        return None

    f_now = f_list[-1]
    if f_now.trade_count < config.min_bar_trades or f_now.close <= 0:
        return None

    # Find synchronized leader bar at f_now.bucket_start and anchor bar ~15m earlier
    leader_by_bkt = {b.bucket_start: idx for idx, b in enumerate(l_list)}
    l_now_idx = leader_by_bkt.get(f_now.bucket_start)
    if l_now_idx is None or l_now_idx < config.horizon_bars:
        return None
    l_now = l_list[l_now_idx]
    f_prev = f_list[-(config.horizon_bars + 1)]
    if (f_now.bucket_start - f_prev.bucket_start).total_seconds() > (config.horizon_bars + 1) * config.bar_seconds:
        return None

    l_prev_idx = leader_by_bkt.get(f_prev.bucket_start)
    if l_prev_idx is None:
        return None
    l_prev = l_list[l_prev_idx]
    if f_prev.close <= 0 or l_prev.close <= 0:
        return None

    leader_move_bps = ((l_now.close - l_prev.close) / l_prev.close) * 10_000.0
    if abs(leader_move_bps) < config.min_leader_move_bps:
        return None

    # Verify leader move is backed by aligned trade delta on Gold
    leader_window = l_list[l_prev_idx + 1 : l_now_idx + 1]
    leader_delta_sum = sum(b.signed_delta_qty for b in leader_window)
    if (leader_move_bps > 0 and leader_delta_sum < 0) or (
        leader_move_bps < 0 and leader_delta_sum > 0
    ):
        return None

    follower_move_bps = ((f_now.close - f_prev.close) / f_prev.close) * 10_000.0
    if abs(follower_move_bps) > config.max_follower_already_moved_bps:
        return None

    expected_bps = beta * leader_move_bps
    lag_bps = expected_bps - follower_move_bps
    if abs(lag_bps) < config.min_divergence_bps:
        return None
    # Lag must be in the same direction as Gold's move!
    if (leader_move_bps > 0 and lag_bps <= 0) or (leader_move_bps < 0 and lag_bps >= 0):
        return None

    direction: Literal["long", "short"] = "long" if lag_bps > 0 else "short"
    if f_now.volume > 0:
        f_delta_share = f_now.signed_delta_qty / f_now.volume
        if (direction == "long" and f_delta_share < -0.25) or (
            direction == "short" and f_delta_share > 0.25
        ):
            return None
    sign = 1.0 if direction == "long" else -1.0

    pre = f_list[-min(len(f_list), 13) : -1]
    pre_ranges = [max(b.high - b.low, 1e-9) for b in pre]
    avg_rng = fmean(pre_ranges)
    avg_vol = fmean(b.volume for b in pre)
    vol_ratio = (f_now.volume / avg_vol) if avg_vol > 0 else 1.0

    stop_dist = max(2.2 * avg_rng, f_now.close * 0.0025)
    tp_dist = max((abs(lag_bps) * 0.55 / 10_000.0) * f_now.close, f_now.close * 0.0020)
    leader_ticker = leader_id[: -len("_SPBFUT")]

    return CrossMetalLeadLagPattern(
        direction=direction,
        bar_seconds=config.bar_seconds,
        leader_instrument_id=leader_id,
        leader_ticker=leader_ticker,
        beta=beta,
        leader_move_bps=leader_move_bps,
        follower_move_bps=follower_move_bps,
        expected_follower_bps=expected_bps,
        lag_bps=lag_bps,
        leader_close=l_now.close,
        invalidation_price=f_now.close - sign * stop_dist,
        target_price=f_now.close + sign * tp_dist,
        trigger_open=f_now.open,
        trigger_high=f_now.high,
        trigger_low=f_now.low,
        trigger_close=f_now.close,
        trigger_volume=f_now.volume,
        avg_volume=avg_vol,
        volume_ratio=vol_ratio,
        trigger_notional=f_now.notional,
        trigger_signed_delta_qty=f_now.signed_delta_qty,
        trigger_trade_count=f_now.trade_count,
        z_score=min(12.0, max(3.0, abs(lag_bps) / 6.0)),
    )
