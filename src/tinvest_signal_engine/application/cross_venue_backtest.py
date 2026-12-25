"""Pure application layer for point-in-time cross-venue historical backtesting."""

from __future__ import annotations

import bisect
from collections import deque
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

from tinvest_signal_engine.domain.global_venues import (
    BasisHistoryStats,
    ExternalVenueQuote,
    compute_basis_history_stats,
    compute_cross_venue_snapshot,
)
from tinvest_signal_engine.domain.indicators.cross_venue_arbitrage import (
    FROZEN_REF_GUARD_SIGNAL_TYPES,
    build_cross_venue_ref_signature,
    collect_cross_venue_shadow_signals,
)
from tinvest_signal_engine.domain.market_regime import (
    MoexSessionPhase,
    classify_moex_session_phase,
)
from tinvest_signal_engine.domain.shadow_evaluation import (
    ShadowCostModel,
    ShadowObservation,
    classify_bar_regime,
    select_best_horizon_verdict,
)
from tinvest_signal_engine.domain.us_market_calendar import (
    US_PREMARKET_OPEN_MINUTES_ET,
    US_REGULAR_OPEN_MINUTES_ET,
    us_extended_close_minutes_et,
    us_regular_close_minutes_et,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

_MSK_TZ = ZoneInfo("Europe/Moscow")
_NY_TZ = ZoneInfo("America/New_York")


@dataclass(frozen=True, slots=True)
class HistoricalBar:
    """Single 5m bar anchored at ``available_at`` (bar_start + 5 min) to prevent look-ahead."""

    available_at: datetime
    close: float
    session: str = ""


@dataclass(frozen=True, slots=True)
class ExternalSeriesSpec:
    """Metadata mapping a historical external bar series onto ``ExternalVenueQuote``."""

    symbol: str
    venue: str
    asset_group: str
    label_ru: str
    local_tickers: tuple[str, ...]
    kind: str  # us_equity | futures | crypto
    exchange_tz: str = "America/New_York"


@dataclass(frozen=True, slots=True)
class BacktestObservation:
    """Single forward-evaluated observation from a historical backtest trigger."""

    observed_at: datetime
    observation: ShadowObservation


@dataclass(frozen=True, slots=True)
class BacktestTrigger:
    """Raw deduplicated trigger emitted during backtest simulation."""

    at: datetime
    signal_type: str
    ticker: str
    entry_price: float
    detail: str


@dataclass(frozen=True, slots=True)
class CrossVenueBacktestResult:
    """Aggregate result of a point-in-time cross-venue backtest run."""

    triggers: tuple[BacktestTrigger, ...]
    observations: tuple[BacktestObservation, ...]
    start_utc: datetime
    end_utc: datetime
    coverage: dict[str, int] = field(default_factory=dict)


def classify_us_equity_session(ts_utc: datetime) -> str:
    """Classify a UTC timestamp into US equity session: pre | regular | post | closed."""
    ny = _ensure_utc(ts_utc).astimezone(_NY_TZ)
    reg_close = us_regular_close_minutes_et(ny.date())
    ext_close = us_extended_close_minutes_et(ny.date())
    if reg_close is None or ext_close is None:
        return "closed"
    hm = ny.hour * 60 + ny.minute
    if US_PREMARKET_OPEN_MINUTES_ET <= hm < US_REGULAR_OPEN_MINUTES_ET:
        return "pre"
    if US_REGULAR_OPEN_MINUTES_ET <= hm < reg_close:
        return "regular"
    if reg_close <= hm < ext_close:
        return "post"
    return "closed"


def _ensure_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def _find_prev_close(
    times: list[datetime],
    bars: Sequence[HistoricalBar],
    target: datetime,
    *,
    max_age: timedelta,
) -> float | None:
    idx = bisect.bisect_right(times, target) - 1
    if idx < 0:
        return None
    bar = bars[idx]
    if target - bar.available_at > max_age or bar.close <= 0:
        return None
    return bar.close


def _build_us_equity_quote(
    spec: ExternalSeriesSpec,
    times: list[datetime],
    bars: Sequence[HistoricalBar],
    *,
    t: datetime,
    state: dict[str, Any],
) -> ExternalVenueQuote | None:
    idx = bisect.bisect_right(times, t) - 1
    if idx < 0:
        return None
    latest = bars[idx]
    if t - latest.available_at > timedelta(days=4):
        return None

    # Advance cached session state monotonically without look-ahead
    cur_ptr = int(state.get("ptr") or 0)
    official_close: float | None = state.get("official_close")
    prev_reg_close: float | None = state.get("prev_reg_close")
    cur_reg_date = state.get("cur_reg_date")
    pre_px: float | None = state.get("pre_px")
    post_px: float | None = state.get("post_px")
    reg_ts: datetime | None = state.get("reg_ts")
    pre_ts: datetime | None = state.get("pre_ts")
    post_ts: datetime | None = state.get("post_ts")
    while cur_ptr <= idx:
        b = bars[cur_ptr]
        if b.close > 0:
            sess = b.session or classify_us_equity_session(b.available_at - timedelta(minutes=5))
            ny_date = b.available_at.astimezone(_NY_TZ).date()
            if sess == "regular":
                if cur_reg_date is not None and ny_date != cur_reg_date and official_close is not None:
                    prev_reg_close = official_close
                cur_reg_date = ny_date
                official_close = b.close
                reg_ts = b.available_at
                pre_px = None
                pre_ts = None
                post_px = None
                post_ts = None
            elif sess == "post":
                post_px = b.close
                post_ts = b.available_at
            elif sess == "pre":
                pre_px = b.close
                pre_ts = b.available_at
                post_px = None
                post_ts = None
        cur_ptr += 1
    state["ptr"] = cur_ptr
    state["official_close"] = official_close
    state["prev_reg_close"] = prev_reg_close
    state["cur_reg_date"] = cur_reg_date
    state["pre_px"] = pre_px
    state["post_px"] = post_px
    state["reg_ts"] = reg_ts
    state["pre_ts"] = pre_ts
    state["post_ts"] = post_ts

    if official_close is None or official_close <= 0:
        return None
    live_px = post_px or pre_px or official_close
    chg_pct = ((official_close - prev_reg_close) / prev_reg_close) * 100.0 if prev_reg_close and prev_reg_close > 0 else None
    ref_5m = _find_prev_close(times, bars, t - timedelta(minutes=5), max_age=timedelta(minutes=10))
    chg_5m = ((live_px - ref_5m) / ref_5m) * 100.0 if ref_5m and ref_5m > 0 else 0.0
    return ExternalVenueQuote(
        venue=spec.venue,
        symbol=spec.symbol,
        asset_group=spec.asset_group,
        local_tickers=spec.local_tickers,
        label_ru=spec.label_ru,
        price=live_px,
        official_close=official_close,
        premarket_price=pre_px,
        postmarket_price=post_px,
        vwap=None,
        change_pct=round(chg_pct, 3) if chg_pct is not None else None,
        change_5m_pct=round(chg_5m, 3),
        captured_at=t.isoformat(),
        premarket_time=pre_ts.isoformat() if pre_ts is not None else "",
        postmarket_time=post_ts.isoformat() if post_ts is not None else "",
        regular_time=reg_ts.isoformat() if reg_ts is not None else "",
    )


def _build_futures_quote(
    spec: ExternalSeriesSpec,
    times: list[datetime],
    bars: Sequence[HistoricalBar],
    *,
    t: datetime,
    state: dict[str, Any],
) -> ExternalVenueQuote | None:
    idx = bisect.bisect_right(times, t) - 1
    if idx < 0:
        return None
    latest = bars[idx]
    if t - latest.available_at > timedelta(minutes=30) or latest.close <= 0:
        return None
    tz = ZoneInfo(spec.exchange_tz)
    cur_ptr = int(state.get("ptr") or 0)
    last_date = state.get("last_date")
    last_close: float | None = state.get("last_close")
    prev_day_close: float | None = state.get("prev_day_close")
    while cur_ptr <= idx:
        b = bars[cur_ptr]
        if b.close > 0:
            b_date = b.available_at.astimezone(tz).date()
            if last_date is not None and b_date != last_date and last_close is not None:
                prev_day_close = last_close
            last_date = b_date
            last_close = b.close
        cur_ptr += 1
    state["ptr"] = cur_ptr
    state["last_date"] = last_date
    state["last_close"] = last_close
    state["prev_day_close"] = prev_day_close

    chg_pct = ((latest.close - prev_day_close) / prev_day_close) * 100.0 if prev_day_close and prev_day_close > 0 else None
    ref_5m = _find_prev_close(times, bars, t - timedelta(minutes=5), max_age=timedelta(minutes=10))
    chg_5m = ((latest.close - ref_5m) / ref_5m) * 100.0 if ref_5m and ref_5m > 0 else 0.0
    return ExternalVenueQuote(
        venue=spec.venue,
        symbol=spec.symbol,
        asset_group=spec.asset_group,
        local_tickers=spec.local_tickers,
        label_ru=spec.label_ru,
        price=latest.close,
        official_close=latest.close,
        vwap=None,
        change_pct=round(chg_pct, 3) if chg_pct is not None else None,
        change_5m_pct=round(chg_5m, 3),
        captured_at=t.isoformat(),
    )


def _build_crypto_quote(
    spec: ExternalSeriesSpec,
    times: list[datetime],
    bars: Sequence[HistoricalBar],
    *,
    t: datetime,
) -> ExternalVenueQuote | None:
    idx = bisect.bisect_right(times, t) - 1
    if idx < 0:
        return None
    latest = bars[idx]
    if t - latest.available_at > timedelta(minutes=15) or latest.close <= 0:
        return None
    ref_24h = _find_prev_close(times, bars, t - timedelta(hours=24), max_age=timedelta(hours=2))
    chg_pct = ((latest.close - ref_24h) / ref_24h) * 100.0 if ref_24h and ref_24h > 0 else None
    ref_5m = _find_prev_close(times, bars, t - timedelta(minutes=5), max_age=timedelta(minutes=10))
    chg_5m = ((latest.close - ref_5m) / ref_5m) * 100.0 if ref_5m and ref_5m > 0 else 0.0
    return ExternalVenueQuote(
        venue=spec.venue,
        symbol=spec.symbol,
        asset_group=spec.asset_group,
        local_tickers=spec.local_tickers,
        label_ru=spec.label_ru,
        price=latest.close,
        change_pct=round(chg_pct, 3) if chg_pct is not None else None,
        change_5m_pct=round(chg_5m, 3),
        captured_at=t.isoformat(),
    )


def _build_moex_prices(
    local_sorted: Mapping[str, tuple[list[datetime], list[HistoricalBar]]],
    *,
    t: datetime,
    day_first_state: dict[str, tuple[object, float]],
) -> dict[str, dict[str, float]]:
    msk_date = t.astimezone(_MSK_TZ).date()
    day_start_utc = (
        datetime(msk_date.year, msk_date.month, msk_date.day, tzinfo=_MSK_TZ) - timedelta(hours=1)
    ).astimezone(UTC)
    prices: dict[str, dict[str, float]] = {}
    for key, (times, bars) in local_sorted.items():
        idx = bisect.bisect_right(times, t) - 1
        if idx < 0:
            continue
        latest = bars[idx]
        if t - latest.available_at > timedelta(minutes=15) or latest.close <= 0:
            continue
        cached = day_first_state.get(key)
        if cached is not None and cached[0] == msk_date:
            first_px = cached[1]
        else:
            f_idx = bisect.bisect_left(times, day_start_utc)
            first_px = bars[f_idx].close if f_idx <= idx and bars[f_idx].close > 0 else latest.close
            day_first_state[key] = (msk_date, first_px)
        chg_pct = ((latest.close - first_px) / first_px) * 100.0 if first_px > 0 else 0.0
        ref_5m = _find_prev_close(times, bars, t - timedelta(minutes=5), max_age=timedelta(minutes=10))
        chg_5m = ((latest.close - ref_5m) / ref_5m) * 100.0 if ref_5m and ref_5m > 0 else 0.0
        prices[key] = {
            "last": latest.close,
            "change_pct": round(chg_pct, 3),
            "change_5m_pct": round(chg_5m, 3),
        }
    return prices


def run_cross_venue_backtest(
    *,
    local_bars: Mapping[str, Sequence[HistoricalBar]],
    external_bars: Mapping[str, Sequence[HistoricalBar]],
    external_specs: Mapping[str, ExternalSeriesSpec],
    start_utc: datetime,
    end_utc: datetime,
    step_minutes: int = 5,
    cooldown_seconds: int = 3600,
    horizons: tuple[int, ...] = (30, 60, 120),
) -> CrossVenueBacktestResult:
    """Run strict point-in-time cross-venue simulation over 5m bars with zero look-ahead."""
    t_start = _ensure_utc(start_utc)
    t_end = _ensure_utc(end_utc)
    cost_model = ShadowCostModel()

    local_sorted: dict[str, tuple[list[datetime], list[HistoricalBar]]] = {}
    base_to_key: dict[str, str] = {}
    coverage: dict[str, int] = {}
    for raw_key, seq in local_bars.items():
        if not seq:
            continue
        key = raw_key.upper()
        ordered = sorted(seq, key=lambda b: _ensure_utc(b.available_at))
        norm = [HistoricalBar(_ensure_utc(b.available_at), float(b.close), b.session) for b in ordered if b.close > 0]
        if not norm:
            continue
        local_sorted[key] = ([b.available_at for b in norm], norm)
        base_to_key.setdefault(key.split("_", maxsplit=1)[0], key)
        coverage[f"local:{key}"] = len(norm)

    ext_sorted: dict[str, tuple[ExternalSeriesSpec, list[datetime], list[HistoricalBar]]] = {}
    for sym, spec in external_specs.items():
        seq = external_bars.get(sym) or ()
        if not seq:
            continue
        ordered = sorted(seq, key=lambda b: _ensure_utc(b.available_at))
        norm = [HistoricalBar(_ensure_utc(b.available_at), float(b.close), b.session) for b in ordered if b.close > 0]
        if not norm:
            continue
        ext_sorted[sym] = (spec, [b.available_at for b in norm], norm)
        coverage[f"ext:{spec.symbol}"] = len(norm)

    day_first_state: dict[str, tuple[object, float]] = {}
    ext_states: dict[str, dict[str, Any]] = {sym: {} for sym in ext_sorted}
    basis_rings: dict[str, deque[tuple[datetime, float]]] = {}
    basis_cache: dict[str, BasisHistoryStats] = {}
    last_trigger_at: dict[tuple[str, str], datetime] = {}
    last_cross_venue_ref: dict[tuple[str, str], tuple[str, str, float]] = {}

    triggers: list[BacktestTrigger] = []
    observations: list[BacktestObservation] = []
    step = timedelta(minutes=max(1, step_minutes))
    ring_horizon = timedelta(hours=72)
    step_idx = 0
    t = t_start

    while t <= t_end:
        moex_prices = _build_moex_prices(local_sorted, t=t, day_first_state=day_first_state)
        if moex_prices:
            quotes: list[ExternalVenueQuote] = []
            for sym, (spec, times, bars) in ext_sorted.items():
                if spec.kind == "us_equity":
                    q = _build_us_equity_quote(spec, times, bars, t=t, state=ext_states[sym])
                elif spec.kind == "futures":
                    q = _build_futures_quote(spec, times, bars, t=t, state=ext_states[sym])
                else:
                    q = _build_crypto_quote(spec, times, bars, t=t)
                if q is not None:
                    quotes.append(q)

            # Refresh rolling stats from prior steps strictly (< t) every 6 steps (30 min)
            if step_idx % 6 == 0:
                cutoff = t - ring_horizon
                basis_cache = {}
                for tk_u, dq in basis_rings.items():
                    while dq and dq[0][0] < cutoff:
                        dq.popleft()
                    if len(dq) >= 2:
                        st = compute_basis_history_stats(tk_u, [v for _, v in dq])
                        if st is not None:
                            basis_cache[tk_u] = st

            weekend_only = classify_moex_session_phase(t) in (
                MoexSessionPhase.CLOSED,
                MoexSessionPhase.WEEKEND_THIN,
            )
            sigs = collect_cross_venue_shadow_signals(
                quotes,
                moex_prices,
                now_utc=t,
                basis_stats=basis_cache,
                weekend_only=weekend_only,
            )
            for sig in sigs:
                tk_u = sig.ticker.upper()
                cd_key = (sig.signal_type, tk_u)
                prev_at = last_trigger_at.get(cd_key)
                if prev_at is not None and (t - prev_at).total_seconds() < cooldown_seconds:
                    continue
                ref_sig: tuple[str, str, float] | None = None
                if sig.signal_type in FROZEN_REF_GUARD_SIGNAL_TYPES:
                    ref_sig = build_cross_venue_ref_signature(
                        sig.external_symbol, sig.anchor_price, t
                    )
                    if last_cross_venue_ref.get(cd_key) == ref_sig:
                        continue
                local_key = base_to_key.get(tk_u)
                if not local_key or local_key not in moex_prices:
                    continue
                entry_px = float(moex_prices[local_key]["last"])
                if entry_px <= 0:
                    continue
                last_trigger_at[cd_key] = t
                if ref_sig is not None:
                    last_cross_venue_ref[cd_key] = ref_sig
                triggers.append(
                    BacktestTrigger(
                        at=t,
                        signal_type=sig.signal_type,
                        ticker=sig.ticker,
                        entry_price=entry_px,
                        detail=sig.reason_ru,
                    )
                )
                l_times, l_bars = local_sorted[local_key]
                cur_idx = bisect.bisect_right(l_times, t) - 1
                prev_closes = [b.close for b in l_bars[max(0, cur_idx - 5) : cur_idx + 1]]
                regime = classify_bar_regime(t, prev_closes)
                cost_bps = cost_model.round_trip_cost_bps(
                    is_futures=local_key.endswith("_SPBFUT"),
                    observed_spread_bps=None,
                )
                is_long = sig.signal_type.endswith("_long")
                for h_min in horizons:
                    t_fwd = t + timedelta(minutes=h_min)
                    t_max = t_fwd + timedelta(minutes=15)
                    f_idx = bisect.bisect_left(l_times, t_fwd)
                    if f_idx >= len(l_times) or l_times[f_idx] > t_max:
                        continue
                    fwd_px = l_bars[f_idx].close
                    raw_ret = ((fwd_px - entry_px) / entry_px) * 10_000.0
                    gross_bps = raw_ret if is_long else -raw_ret
                    observations.append(
                        BacktestObservation(
                            observed_at=t,
                            observation=ShadowObservation(
                                signal_type=sig.signal_type,
                                ticker=sig.ticker,
                                day_utc=t.strftime("%Y-%m-%d"),
                                regime=regime,
                                gross_return_bps=round(gross_bps, 2),
                                cost_bps=cost_bps,
                                horizon_minutes=h_min,
                            ),
                        )
                    )

            # Append current step basis snapshots strictly AFTER evaluating step t
            snap_after = compute_cross_venue_snapshot(quotes, moex_prices, updated_at=t.isoformat())
            seen_tk: set[str] = set()
            for comp in snap_after.comparisons:
                tk_u = comp.local_ticker.upper()
                if not tk_u or comp.basis_bps is None or tk_u in seen_tk:
                    continue
                seen_tk.add(tk_u)
                dq = basis_rings.setdefault(tk_u, deque(maxlen=864))
                dq.append((t, float(comp.basis_bps)))

        t += step
        step_idx += 1

    return CrossVenueBacktestResult(
        triggers=tuple(triggers),
        observations=tuple(observations),
        start_utc=t_start,
        end_utc=t_end,
        coverage=coverage,
    )


def summarize_backtest(
    result: CrossVenueBacktestResult,
    *,
    now_utc: datetime,
    gate_window_days: int = 21,
) -> list[dict[str, object]]:
    """Summarize each signal type across both the full backtest and the recent gate window."""
    cutoff = _ensure_utc(now_utc) - timedelta(days=max(1, gate_window_days))
    trig_counts: dict[str, int] = {}
    for tr in result.triggers:
        trig_counts[tr.signal_type] = trig_counts.get(tr.signal_type, 0) + 1

    all_types = sorted(set(trig_counts) | {o.observation.signal_type for o in result.observations})
    out: list[dict[str, object]] = []
    for st in all_types:
        full_by_h: dict[int, list[ShadowObservation]] = {30: [], 60: [], 120: []}
        gate_by_h: dict[int, list[ShadowObservation]] = {30: [], 60: [], 120: []}
        for bo in result.observations:
            if bo.observation.signal_type != st:
                continue
            h = bo.observation.horizon_minutes
            if h not in full_by_h:
                continue
            full_by_h[h].append(bo.observation)
            if bo.observed_at >= cutoff:
                gate_by_h[h].append(bo.observation)
        v_full = select_best_horizon_verdict(st, full_by_h[30], full_by_h[60], full_by_h[120])
        v_gate = select_best_horizon_verdict(st, gate_by_h[30], gate_by_h[60], gate_by_h[120])
        d_full = v_full.to_dict()
        d_full["window"] = "full"
        d_full["triggers"] = trig_counts.get(st, 0)
        d_gate = v_gate.to_dict()
        d_gate["window"] = f"gate_{gate_window_days}d"
        d_gate["triggers"] = sum(1 for tr in result.triggers if tr.signal_type == st and tr.at >= cutoff)
        out.append(d_full)
        out.append(d_gate)
    return out
