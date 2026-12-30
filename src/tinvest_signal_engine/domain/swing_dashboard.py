"""Pure domain aggregation for the weekly SWING Telegram dashboard."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from tinvest_signal_engine.domain.futures_expiration import lookup_moex_record
from tinvest_signal_engine.domain.signal_horizon import humanize_swing_label_ru
from tinvest_signal_engine.domain.swing_lifecycle import (
    SWING_TERMINAL_STATUSES,
    SwingOutcomeRecord,
)
from tinvest_signal_engine.domain.text_utils import format_display_ticker

_MSK = ZoneInfo("Europe/Moscow")

_OUTCOME_STATUS_LABELS_RU: dict[str, str] = {
    "OPEN": "Открыто",
    "TP1_BREAKEVEN": "После TP1",
    "TP2_HIT": "TP2",
    "TRAILING_EXIT": "Трейлинг",
    "BREAKEVEN_EXIT": "Б/У",
    "STOPPED_OUT": "Стоп",
    "REVERSED": "Разворот",
    "EXPIRED": "Истёк 7 дн.",
}


def humanize_outcome_status_ru(status: str) -> str:
    """Short Russian label for a SWING lifecycle status."""
    norm = str(status or "OPEN").strip().upper()
    return _OUTCOME_STATUS_LABELS_RU.get(norm, norm)


@dataclass(frozen=True, slots=True)
class SwingDashboardTradeRow:
    """Single closed or open SWING trade shown in the weekly dashboard."""

    signal_id: str
    ticker: str
    display_ticker: str
    signal_type: str
    label: str
    direction: str
    status: str
    status_label: str
    is_closed: bool
    has_live_price: bool
    entry_price: float
    exit_or_live_price: float
    return_pct: float
    mfe_pct: float
    mae_pct: float
    holding_hours: float
    opened_at: datetime
    closed_at: datetime | None
    tp1_hit: bool


@dataclass(frozen=True, slots=True)
class SwingDashboardStrategyRow:
    """Per-strategy rollup shown in the weekly SWING dashboard."""

    signal_type: str
    label: str
    total_count: int
    closed_count: int
    open_count: int
    positive_count: int
    tp1_hit_count: int
    win_rate_pct: float
    avg_return_pct: float
    total_return_pct: float
    best_return_pct: float
    best_ticker: str
    uses_realized: bool


@dataclass(frozen=True, slots=True)
class SwingWeeklyDashboardReport:
    """Complete aggregated report rendered to PNG and Telegram caption."""

    period_start: date
    period_end: date
    lookback_days: int
    used_fallback: bool
    total_count: int
    closed_count: int
    open_count: int
    positive_count: int
    negative_count: int
    tp1_hit_count: int
    win_rate_pct: float
    tp1_rate_pct: float
    realized_return_pct: float
    avg_return_pct: float
    open_mtm_total_pct: float
    open_mtm_avg_pct: float
    open_mtm_priced_count: int
    open_positive_count: int
    has_realized: bool
    avg_mfe_pct: float
    avg_mae_pct: float
    avg_holding_hours: float
    outcome_counts: dict[str, int]
    equity_curve: tuple[float, ...]
    best_trade: SwingDashboardTradeRow | None
    top_trades: tuple[SwingDashboardTradeRow, ...]
    top_strategies: tuple[SwingDashboardStrategyRow, ...]
    active_highlights: tuple[SwingDashboardTradeRow, ...]


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _extract_live_price(
    rec: SwingOutcomeRecord,
    live_prices: Mapping[str, Any] | None,
) -> float | None:
    if not live_prices:
        return None
    hit = None
    if rec.instrument_id:
        hit = lookup_moex_record(rec.instrument_id, live_prices)
    if hit is None and rec.ticker:
        hit = lookup_moex_record(rec.ticker, live_prices)
    if hit is None:
        return None
    raw = hit[1]
    cand: Any = None
    if isinstance(raw, Mapping):
        for key in ("last", "price", "last_price"):
            val = raw.get(key)
            if val is not None:
                cand = val
                break
    else:
        cand = raw
    try:
        px = float(cand)
    except (TypeError, ValueError):
        return None
    return px if px > 0.0 else None


def _compute_directional_return_pct(
    *,
    entry_price: float,
    price: float,
    direction: str,
) -> float:
    if entry_price <= 0.0 or price <= 0.0:
        return 0.0
    sign = 1.0 if direction.strip().lower() == "long" else -1.0
    return ((price - entry_price) / entry_price) * 100.0 * sign


def _to_trade_row(
    rec: SwingOutcomeRecord,
    *,
    as_of_utc: datetime,
    live_prices: Mapping[str, Any] | None,
) -> SwingDashboardTradeRow:
    norm_status = str(rec.status or "OPEN").strip().upper()
    is_closed = norm_status in SWING_TERMINAL_STATUSES
    opened_utc = _ensure_utc(rec.opened_at)
    closed_utc = _ensure_utc(rec.closed_at) if rec.closed_at is not None else None
    holding_hours = (
        float(rec.holding_hours)
        if rec.holding_hours > 0.0
        else max(0.0, ((closed_utc or as_of_utc) - opened_utc).total_seconds() / 3600.0)
    )
    has_live_price = False
    if is_closed:
        exit_or_live = float(rec.exit_price)
        ret_pct = float(rec.realized_return_pct)
        status_label = humanize_outcome_status_ru(norm_status)
    else:
        live_px = _extract_live_price(rec, live_prices)
        if live_px is not None and rec.entry_price > 0.0:
            has_live_price = True
            exit_or_live = live_px
            ret_pct = _compute_directional_return_pct(
                entry_price=rec.entry_price,
                price=live_px,
                direction=rec.direction,
            )
            status_label = "TP1·MTM" if norm_status == "TP1_BREAKEVEN" else "MTM"
        else:
            exit_or_live = 0.0
            ret_pct = 0.0
            status_label = humanize_outcome_status_ru(norm_status)

    display_ticker = format_display_ticker(rec.ticker)
    return SwingDashboardTradeRow(
        signal_id=rec.signal_id,
        ticker=rec.ticker,
        display_ticker=display_ticker,
        signal_type=rec.signal_type,
        label=humanize_swing_label_ru(rec.signal_type),
        direction=rec.direction.strip().lower() or "long",
        status=norm_status,
        status_label=status_label,
        is_closed=is_closed,
        has_live_price=has_live_price,
        entry_price=float(rec.entry_price),
        exit_or_live_price=round(exit_or_live, 6),
        return_pct=round(ret_pct, 2),
        mfe_pct=round(float(rec.mfe_pct), 2),
        mae_pct=round(float(rec.mae_pct), 2),
        holding_hours=round(holding_hours, 2),
        opened_at=opened_utc,
        closed_at=closed_utc,
        tp1_hit=bool(rec.tp1_hit),
    )


def build_swing_weekly_dashboard_report(
    records: Sequence[SwingOutcomeRecord],
    *,
    as_of: datetime,
    lookback_days: int = 7,
    live_prices: Mapping[str, Any] | None = None,
    used_fallback: bool = False,
) -> SwingWeeklyDashboardReport:
    """Aggregate ClickHouse SWING outcomes and optional live MTM quotes."""
    eff_days = max(1, int(lookback_days))
    as_of_utc = _ensure_utc(as_of)
    period_end = as_of_utc.astimezone(_MSK).date()
    period_start = period_end - timedelta(days=eff_days - 1)
    cutoff_utc = as_of_utc - timedelta(days=eff_days)

    filtered: list[SwingOutcomeRecord] = []
    for rec in records:
        opened_utc = _ensure_utc(rec.opened_at)
        closed_utc = _ensure_utc(rec.closed_at) if rec.closed_at is not None else None
        if opened_utc > as_of_utc:
            continue
        if opened_utc >= cutoff_utc or (closed_utc is not None and cutoff_utc <= closed_utc <= as_of_utc):
            filtered.append(rec)

    rows = [
        _to_trade_row(rec, as_of_utc=as_of_utc, live_prices=live_prices)
        for rec in filtered
    ]

    outcome_counts: dict[str, int] = {}
    closed_rows: list[SwingDashboardTradeRow] = []
    open_rows: list[SwingDashboardTradeRow] = []
    for row in rows:
        outcome_counts[row.status] = outcome_counts.get(row.status, 0) + 1
        if row.is_closed:
            closed_rows.append(row)
        else:
            open_rows.append(row)

    closed_n = len(closed_rows)
    open_n = len(open_rows)
    has_realized = closed_n > 0

    pos_n = sum(1 for r in closed_rows if r.return_pct > 0.0)
    neg_n = sum(1 for r in closed_rows if r.return_pct < 0.0)
    tp1_n = sum(1 for r in closed_rows if r.tp1_hit)
    win_rate = round((pos_n / closed_n * 100.0), 1) if closed_n > 0 else 0.0
    tp1_rate = round((tp1_n / closed_n * 100.0), 1) if closed_n > 0 else 0.0
    realized_total = round(sum(r.return_pct for r in closed_rows), 2)
    avg_ret = round((realized_total / closed_n), 2) if closed_n > 0 else 0.0

    priced_open = [r for r in open_rows if r.has_live_price]
    open_mtm_total = round(sum(r.return_pct for r in priced_open), 2)
    open_mtm_avg = round((open_mtm_total / len(priced_open)), 2) if priced_open else 0.0
    open_pos_n = sum(1 for r in priced_open if r.return_pct > 0.0)

    metric_rows = closed_rows if has_realized else rows
    if metric_rows:
        avg_mfe = round(sum(r.mfe_pct for r in metric_rows) / len(metric_rows), 2)
        avg_mae = round(sum(r.mae_pct for r in metric_rows) / len(metric_rows), 2)
        avg_hold = round(sum(r.holding_hours for r in metric_rows) / len(metric_rows), 2)
    else:
        avg_mfe = 0.0
        avg_mae = 0.0
        avg_hold = 0.0

    # Chronological equity curve
    if has_realized:
        ordered = sorted(closed_rows, key=lambda r: (r.closed_at or r.opened_at, r.signal_id))
        acc = 0.0
        curve: list[float] = [0.0]
        for r in ordered:
            acc = round(acc + r.return_pct, 4)
            curve.append(acc)
        equity_curve = tuple(curve)
    elif priced_open:
        ordered = sorted(priced_open, key=lambda r: (r.opened_at, r.signal_id))
        acc = 0.0
        curve = [0.0]
        for r in ordered:
            acc = round(acc + r.return_pct, 4)
            curve.append(acc)
        equity_curve = tuple(curve)
    else:
        equity_curve = (0.0,)

    # Best trade
    if has_realized:
        best_trade = max(closed_rows, key=lambda r: r.return_pct)
    elif priced_open:
        best_trade = max(priced_open, key=lambda r: r.return_pct)
    else:
        best_trade = None

    # Top trades (closed first; fill remaining slots up to 6 with priced open MTM)
    top_candidates = sorted(closed_rows, key=lambda r: r.return_pct, reverse=True)
    if len(top_candidates) < 6 and priced_open:
        top_candidates.extend(sorted(priced_open, key=lambda r: r.return_pct, reverse=True))
    top_trades = tuple(top_candidates[:6])

    # Active open MTM highlights (top 4)
    active_highlights = tuple(sorted(priced_open, key=lambda r: r.return_pct, reverse=True)[:4])

    # Per-strategy rollup (grouped by humanized label so distinct IDs never appear as duplicate rows)
    grouped: dict[str, list[SwingDashboardTradeRow]] = {}
    for row in rows:
        grouped.setdefault(row.label, []).append(row)

    strat_rows: list[SwingDashboardStrategyRow] = []
    for label, items in grouped.items():
        sig_type = items[0].signal_type
        s_closed = [x for x in items if x.is_closed]
        s_open = [x for x in items if not x.is_closed]
        s_open_priced = [x for x in s_open if x.has_live_price]
        if s_closed:
            eval_items = s_closed
            uses_realized = True
        elif s_open_priced:
            eval_items = s_open_priced
            uses_realized = False
        else:
            eval_items = []
            uses_realized = False

        if eval_items:
            p_cnt = sum(1 for x in eval_items if x.return_pct > 0.0)
            t1_cnt = sum(1 for x in eval_items if x.tp1_hit)
            wr = round(p_cnt / len(eval_items) * 100.0, 1)
            tot_r = round(sum(x.return_pct for x in eval_items), 2)
            avg_r = round(tot_r / len(eval_items), 2)
            best_x = max(eval_items, key=lambda x: x.return_pct)
            best_ret = best_x.return_pct
            best_t = best_x.display_ticker
        else:
            p_cnt = 0
            t1_cnt = 0
            wr = 0.0
            tot_r = 0.0
            avg_r = 0.0
            best_ret = 0.0
            best_t = items[0].display_ticker

        strat_rows.append(
            SwingDashboardStrategyRow(
                signal_type=sig_type,
                label=label,
                total_count=len(items),
                closed_count=len(s_closed),
                open_count=len(s_open),
                positive_count=p_cnt,
                tp1_hit_count=t1_cnt,
                win_rate_pct=wr,
                avg_return_pct=avg_r,
                total_return_pct=tot_r,
                best_return_pct=best_ret,
                best_ticker=best_t,
                uses_realized=uses_realized,
            )
        )

    strat_rows.sort(
        key=lambda s: (
            1 if (s.uses_realized if has_realized else (s.closed_count > 0 or s.total_return_pct != 0.0)) else 0,
            s.avg_return_pct,
            s.closed_count,
            s.total_count,
        ),
        reverse=True,
    )

    return SwingWeeklyDashboardReport(
        period_start=period_start,
        period_end=period_end,
        lookback_days=eff_days,
        used_fallback=used_fallback,
        total_count=len(rows),
        closed_count=closed_n,
        open_count=open_n,
        positive_count=pos_n,
        negative_count=neg_n,
        tp1_hit_count=tp1_n,
        win_rate_pct=win_rate,
        tp1_rate_pct=tp1_rate,
        realized_return_pct=realized_total,
        avg_return_pct=avg_ret,
        open_mtm_total_pct=open_mtm_total,
        open_mtm_avg_pct=open_mtm_avg,
        open_mtm_priced_count=len(priced_open),
        open_positive_count=open_pos_n,
        has_realized=has_realized,
        avg_mfe_pct=avg_mfe,
        avg_mae_pct=avg_mae,
        avg_holding_hours=avg_hold,
        outcome_counts=outcome_counts,
        equity_curve=equity_curve,
        best_trade=best_trade,
        top_trades=top_trades,
        top_strategies=tuple(strat_rows[:5]),
        active_highlights=active_highlights,
    )
