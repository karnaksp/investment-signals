"""Pure domain state machine and statistics aggregation for SWING signal lifecycles."""

from __future__ import annotations

import html
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime

from tinvest_signal_engine.domain.number_format import signed_float
from tinvest_signal_engine.domain.signal_horizon import (
    SWING_SIGNAL_LABELS_RU,
    ActiveSwingState,
)
from tinvest_signal_engine.domain.text_utils import format_display_ticker

SWING_MAX_HOLD_HOURS = 168.0  # 7 calendar days
SWING_TERMINAL_STATUSES = frozenset(
    {
        "TP2_HIT",
        "TRAILING_EXIT",
        "BREAKEVEN_EXIT",
        "STOPPED_OUT",
        "REVERSED",
        "EXPIRED",
    }
)


@dataclass(frozen=True, slots=True)
class SwingLifecycleEvent:
    """State transition emitted by ``evaluate_active_swing``."""

    kind: str  # TP1_BREAKEVEN | TP2_HIT | TRAILING_EXIT | BREAKEVEN_EXIT | STOPPED_OUT | EXPIRED
    is_terminal: bool
    state: ActiveSwingState
    current_price: float
    return_pct: float
    mfe_pct: float
    mae_pct: float
    holding_hours: float
    followup_status: str  # ACTIVE | WORKED_OUT | INVALIDATED | EXPIRED
    reply_html: str


@dataclass(frozen=True, slots=True)
class SwingOutcomeRecord:
    """Durable SWING signal outcome record persisted in ClickHouse."""

    signal_id: str
    ticker: str
    instrument_id: str
    signal_type: str
    direction: str
    entry_price: float
    stop_price: float
    tp1_price: float
    tp2_price: float
    potential_pct: float
    confluence_score: int
    opened_at: datetime
    status: str  # OPEN | TP1_BREAKEVEN | terminal
    tp1_hit: bool
    exit_price: float
    realized_return_pct: float
    mfe_pct: float
    mae_pct: float
    holding_hours: float
    closed_at: datetime | None
    updated_at: datetime
    message_id: int | None = None


@dataclass(frozen=True, slots=True)
class SwingStrategyStatRow:
    """Aggregated closed-trade performance for one SWING strategy."""

    signal_type: str
    closed_count: int
    positive_count: int
    tp1_hit_count: int
    win_rate_pct: float
    tp1_rate_pct: float
    avg_return_pct: float
    best_return_pct: float
    best_ticker: str


@dataclass(frozen=True, slots=True)
class SwingStatsSummary:
    """Windowed SWING scorecard aggregated from ClickHouse outcomes."""

    days: int
    open_count: int
    closed_count: int
    positive_count: int
    tp1_hit_count: int
    win_rate_pct: float
    tp1_rate_pct: float
    avg_return_pct: float
    cum_return_pct: float
    avg_mfe_pct: float
    avg_mae_pct: float
    outcome_counts: dict[str, int]
    by_strategy: tuple[SwingStrategyStatRow, ...]


def _format_holding_ru(hours: float) -> str:
    safe_h = max(0.0, hours)
    if safe_h < 1.0:
        mins = max(1, round(safe_h * 60.0))
        return f"{mins} мин"
    if safe_h < 48.0:
        return f"{safe_h:.1f} ч"
    return f"{safe_h / 24.0:.1f} дн."


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def evaluate_active_swing(
    state: ActiveSwingState,
    *,
    current_price: float,
    now: datetime,
    max_age_hours: float = SWING_MAX_HOLD_HOURS,
) -> tuple[ActiveSwingState, SwingLifecycleEvent | None]:
    """Advance one active SWING setup and emit TP1/TP2/trailing/breakeven/stop/expiry replies."""
    if state.entry_mid <= 0.0 or current_price <= 0.0:
        return state, None

    now_utc = _ensure_utc(now)
    opened_utc = _ensure_utc(state.opened_at)
    holding_hours = max(0.0, (now_utc - opened_utc).total_seconds() / 3600.0)
    age_ru = _format_holding_ru(holding_hours)

    is_long = state.direction.strip().lower() == "long"
    sign = 1.0 if is_long else -1.0
    dir_ru = "ЛОНГ" if is_long else "ШОРТ"
    t_esc = html.escape(format_display_ticker(state.ticker))

    ret_pct = ((current_price - state.entry_mid) / state.entry_mid) * 100.0 * sign
    new_mfe = max(float(state.mfe_pct), ret_pct)
    new_mae = min(float(state.mae_pct), ret_pct)
    prev_peak = float(state.peak_price) if state.peak_price > 0.0 else state.entry_mid
    new_peak = max(prev_peak, current_price) if is_long else min(prev_peak, current_price)

    new_trail = float(state.trailing_stop_price)
    if state.tp1_notified:
        leg_span = (
            abs(state.tp2_price - state.tp1_price)
            if state.tp2_price > 0.0 and state.tp1_price > 0.0
            else abs(state.tp1_price - state.entry_mid)
        )
        trail_dist = max(leg_span * 0.45, state.entry_mid * 0.005)
        if is_long:
            base_trail = max(new_trail, state.entry_mid)
            if state.tp1_price > 0.0 and new_peak > state.tp1_price:
                new_trail = max(base_trail, new_peak - trail_dist)
            else:
                new_trail = base_trail
        else:
            base_trail = min(new_trail, state.entry_mid) if new_trail > 0.0 else state.entry_mid
            if state.tp1_price > 0.0 and new_peak < state.tp1_price:
                new_trail = min(base_trail, new_peak + trail_dist)
            else:
                new_trail = base_trail

    updated_state = replace(
        state,
        peak_price=round(new_peak, 6),
        mfe_pct=round(new_mfe, 4),
        mae_pct=round(new_mae, 4),
        trailing_stop_price=round(new_trail, 6),
    )

    # 1. TP2 hit
    hit_tp2 = (
        state.tp2_price > 0.0
        and (current_price >= state.tp2_price if is_long else current_price <= state.tp2_price)
    )
    if hit_tp2:
        final_state = replace(updated_state, tp1_notified=True)
        reply = (
            f"🎯 <b>{t_esc} · {dir_ru}</b>: достигнута цель TP2 "
            f"(<code>{current_price:g}</code>, <b>{signed_float(ret_pct, 2)}%</b>, "
            f"MFE <b>{signed_float(new_mfe, 2)}%</b> за {age_ru}) — свинг закрыт в плюс ✅"
        )
        return final_state, SwingLifecycleEvent(
            kind="TP2_HIT",
            is_terminal=True,
            state=final_state,
            current_price=current_price,
            return_pct=round(ret_pct, 4),
            mfe_pct=round(new_mfe, 4),
            mae_pct=round(new_mae, 4),
            holding_hours=round(holding_hours, 2),
            followup_status="WORKED_OUT",
            reply_html=reply,
        )

    # 2. First TP1 hit -> move stop to breakeven + enable trailing toward TP2
    hit_tp1 = (
        not state.tp1_notified
        and state.tp1_price > 0.0
        and (current_price >= state.tp1_price if is_long else current_price <= state.tp1_price)
    )
    if hit_tp1:
        be_state = replace(
            updated_state,
            tp1_notified=True,
            trailing_stop_price=round(state.entry_mid, 6),
        )
        reply = (
            f"🛡 <b>{t_esc} · {dir_ru}</b>: достигнута TP1 "
            f"(<code>{current_price:g}</code>, <b>{signed_float(ret_pct, 2)}%</b> за {age_ru}) — "
            f"стоп переведён в безубыток (<code>{state.entry_mid:g}</code>) "
            f"+ трейлинг к TP2 (<code>{state.tp2_price:g}</code>)."
        )
        return be_state, SwingLifecycleEvent(
            kind="TP1_BREAKEVEN",
            is_terminal=False,
            state=be_state,
            current_price=current_price,
            return_pct=round(ret_pct, 4),
            mfe_pct=round(new_mfe, 4),
            mae_pct=round(new_mae, 4),
            holding_hours=round(holding_hours, 2),
            followup_status="ACTIVE",
            reply_html=reply,
        )

    # 3. Stop / breakeven / trailing stop hit
    eff_stop = new_trail if (state.tp1_notified and new_trail > 0.0) else state.stop_price
    hit_stop = (
        eff_stop > 0.0
        and (current_price <= eff_stop if is_long else current_price >= eff_stop)
    )
    if hit_stop:
        if state.tp1_notified:
            if ret_pct > 0.15:
                reply = (
                    f"✅ <b>{t_esc} · {dir_ru}</b>: фиксация по трейлингу "
                    f"(<code>{current_price:g}</code>, <b>{signed_float(ret_pct, 2)}%</b>, "
                    f"пик <b>{signed_float(new_mfe, 2)}%</b> за {age_ru})."
                )
                return updated_state, SwingLifecycleEvent(
                    kind="TRAILING_EXIT",
                    is_terminal=True,
                    state=updated_state,
                    current_price=current_price,
                    return_pct=round(ret_pct, 4),
                    mfe_pct=round(new_mfe, 4),
                    mae_pct=round(new_mae, 4),
                    holding_hours=round(holding_hours, 2),
                    followup_status="WORKED_OUT",
                    reply_html=reply,
                )
            reply = (
                f"🛡 <b>{t_esc} · {dir_ru}</b>: выход в безубыток после TP1 "
                f"(<code>{current_price:g}</code>, <b>{signed_float(ret_pct, 2)}%</b>, "
                f"пик <b>{signed_float(new_mfe, 2)}%</b> за {age_ru})."
            )
            return updated_state, SwingLifecycleEvent(
                kind="BREAKEVEN_EXIT",
                is_terminal=True,
                state=updated_state,
                current_price=current_price,
                return_pct=round(ret_pct, 4),
                mfe_pct=round(new_mfe, 4),
                mae_pct=round(new_mae, 4),
                holding_hours=round(holding_hours, 2),
                followup_status="WORKED_OUT",
                reply_html=reply,
            )

        reply = (
            f"❌ <b>{t_esc} · {dir_ru}</b>: выбит стоп "
            f"(<code>{current_price:g}</code>, <b>{signed_float(ret_pct, 2)}%</b> за {age_ru}) — "
            "свинг-идея отменена."
        )
        return updated_state, SwingLifecycleEvent(
            kind="STOPPED_OUT",
            is_terminal=True,
            state=updated_state,
            current_price=current_price,
            return_pct=round(ret_pct, 4),
            mfe_pct=round(new_mfe, 4),
            mae_pct=round(new_mae, 4),
            holding_hours=round(holding_hours, 2),
            followup_status="INVALIDATED",
            reply_html=reply,
        )

    # 4. Holding window expired (7 days default)
    if holding_hours >= max_age_hours:
        reply = (
            f"⏱ <b>{t_esc} · {dir_ru}</b>: срок свинг-идеи (7 дн.) истёк "
            f"(<code>{current_price:g}</code>, итог <b>{signed_float(ret_pct, 2)}%</b>, "
            f"MFE <b>{signed_float(new_mfe, 2)}%</b> / MAE <b>{signed_float(new_mae, 2)}%</b>)."
        )
        return updated_state, SwingLifecycleEvent(
            kind="EXPIRED",
            is_terminal=True,
            state=updated_state,
            current_price=current_price,
            return_pct=round(ret_pct, 4),
            mfe_pct=round(new_mfe, 4),
            mae_pct=round(new_mae, 4),
            holding_hours=round(holding_hours, 2),
            followup_status="WORKED_OUT" if ret_pct > 0.0 else "EXPIRED",
            reply_html=reply,
        )

    return updated_state, None


def build_swing_outcome_from_state(
    state: ActiveSwingState,
    *,
    status: str,
    now: datetime,
    exit_price: float = 0.0,
    realized_return_pct: float = 0.0,
    holding_hours: float | None = None,
) -> SwingOutcomeRecord:
    """Map an ``ActiveSwingState`` transition into a durable ``SwingOutcomeRecord``."""
    now_utc = _ensure_utc(now)
    opened_utc = _ensure_utc(state.opened_at)
    hours = (
        holding_hours
        if holding_hours is not None
        else max(0.0, (now_utc - opened_utc).total_seconds() / 3600.0)
    )
    norm_status = str(status or "OPEN").strip().upper()
    is_closed = norm_status in SWING_TERMINAL_STATUSES
    return SwingOutcomeRecord(
        signal_id=state.canonical_signal_id,
        ticker=state.ticker,
        instrument_id=state.instrument_id or state.ticker,
        signal_type=state.signal_type,
        direction=state.direction,
        entry_price=float(state.entry_mid),
        stop_price=float(state.stop_price),
        tp1_price=float(state.tp1_price),
        tp2_price=float(state.tp2_price),
        potential_pct=float(state.potential_pct),
        confluence_score=int(state.confluence_score),
        opened_at=opened_utc,
        status=norm_status,
        tp1_hit=bool(state.tp1_notified or norm_status in {"TP1_BREAKEVEN", "TP2_HIT", "TRAILING_EXIT", "BREAKEVEN_EXIT"}),
        exit_price=float(exit_price) if is_closed else 0.0,
        realized_return_pct=round(float(realized_return_pct), 4) if is_closed else 0.0,
        mfe_pct=round(float(state.mfe_pct), 4),
        mae_pct=round(float(state.mae_pct), 4),
        holding_hours=round(hours, 2),
        closed_at=now_utc if is_closed else None,
        updated_at=now_utc,
        message_id=state.message_id,
    )


def aggregate_swing_stats(
    records: Sequence[SwingOutcomeRecord],
    *,
    days: int = 30,
) -> SwingStatsSummary:
    """Aggregate durable SWING outcomes into an overall and per-strategy scorecard."""
    open_count = 0
    closed: list[SwingOutcomeRecord] = []
    outcome_counts: dict[str, int] = {}
    for rec in records:
        st = rec.status.strip().upper()
        outcome_counts[st] = outcome_counts.get(st, 0) + 1
        if st in SWING_TERMINAL_STATUSES:
            closed.append(rec)
        else:
            open_count += 1

    closed_n = len(closed)
    pos_n = sum(1 for r in closed if r.realized_return_pct > 0.0)
    tp1_n = sum(1 for r in closed if r.tp1_hit)
    wr = (pos_n / closed_n * 100.0) if closed_n > 0 else 0.0
    tp1_rate = (tp1_n / closed_n * 100.0) if closed_n > 0 else 0.0
    cum_ret = sum(r.realized_return_pct for r in closed)
    avg_ret = (cum_ret / closed_n) if closed_n > 0 else 0.0
    avg_mfe = (sum(r.mfe_pct for r in closed) / closed_n) if closed_n > 0 else 0.0
    avg_mae = (sum(r.mae_pct for r in closed) / closed_n) if closed_n > 0 else 0.0

    grouped: dict[str, list[SwingOutcomeRecord]] = {}
    for r in closed:
        grouped.setdefault(r.signal_type, []).append(r)

    strat_rows: list[SwingStrategyStatRow] = []
    for st_type, items in grouped.items():
        n = len(items)
        p = sum(1 for x in items if x.realized_return_pct > 0.0)
        t1 = sum(1 for x in items if x.tp1_hit)
        best = max(items, key=lambda x: x.realized_return_pct)
        strat_rows.append(
            SwingStrategyStatRow(
                signal_type=st_type,
                closed_count=n,
                positive_count=p,
                tp1_hit_count=t1,
                win_rate_pct=(p / n * 100.0) if n > 0 else 0.0,
                tp1_rate_pct=(t1 / n * 100.0) if n > 0 else 0.0,
                avg_return_pct=sum(x.realized_return_pct for x in items) / n if n > 0 else 0.0,
                best_return_pct=best.realized_return_pct,
                best_ticker=best.ticker,
            )
        )
    strat_rows.sort(key=lambda r: (r.avg_return_pct, r.closed_count), reverse=True)

    return SwingStatsSummary(
        days=days,
        open_count=open_count,
        closed_count=closed_n,
        positive_count=pos_n,
        tp1_hit_count=tp1_n,
        win_rate_pct=round(wr, 1),
        tp1_rate_pct=round(tp1_rate, 1),
        avg_return_pct=round(avg_ret, 2),
        cum_return_pct=round(cum_ret, 2),
        avg_mfe_pct=round(avg_mfe, 2),
        avg_mae_pct=round(avg_mae, 2),
        outcome_counts=outcome_counts,
        by_strategy=tuple(strat_rows),
    )


def format_swing_stats_block_html(summary: SwingStatsSummary) -> str:
    """Format compact Russian HTML SWING scorecard for /swing and /stats."""
    if summary.open_count == 0 and summary.closed_count == 0:
        return (
            f"<b>📊 Статистика SWING ({summary.days} дн.)</b>\n"
            "• Записанных свинг-сделок за этот период пока нет."
        )
    lines = [f"<b>📊 Статистика SWING ({summary.days} дн.)</b>"]
    if summary.closed_count == 0:
        lines.append(
            f"• Открыто: <code>{summary.open_count}</code> · закрытых пока нет "
            "(исходы фиксируются автоматически по TP1/TP2/трейлингу/стопу/развороту/7 дн.)."
        )
        return "\n".join(lines)

    lines.append(
        f"• Закрыто: <code>{summary.closed_count}</code> (открыто: <code>{summary.open_count}</code>) · "
        f"в плюс: <b>{summary.win_rate_pct:.0f}%</b> ({summary.positive_count}/{summary.closed_count}) · "
        f"TP1: <b>{summary.tp1_rate_pct:.0f}%</b>"
    )
    lines.append(
        f"• Ср. итог: <b>{signed_float(summary.avg_return_pct, 2)}%</b> · "
        f"сумма: <b>{signed_float(summary.cum_return_pct, 2)}%</b> · "
        f"MFE/MAE: <code>{signed_float(summary.avg_mfe_pct, 1)}%</code> / "
        f"<code>{signed_float(summary.avg_mae_pct, 1)}%</code>"
    )
    oc = summary.outcome_counts
    parts = [
        f"TP2: {oc['TP2_HIT']}" if oc.get("TP2_HIT") else "",
        f"Трейлинг: {oc['TRAILING_EXIT']}" if oc.get("TRAILING_EXIT") else "",
        f"Б/У: {oc['BREAKEVEN_EXIT']}" if oc.get("BREAKEVEN_EXIT") else "",
        f"Стоп: {oc['STOPPED_OUT']}" if oc.get("STOPPED_OUT") else "",
        f"Разворот: {oc['REVERSED']}" if oc.get("REVERSED") else "",
        f"Истёк: {oc['EXPIRED']}" if oc.get("EXPIRED") else "",
    ]
    breakdown = " · ".join(p for p in parts if p)
    if breakdown:
        lines.append(f"• Исходы: {breakdown}")
    for row in summary.by_strategy[:4]:
        lbl = html.escape(SWING_SIGNAL_LABELS_RU.get(row.signal_type, row.signal_type))
        best_t = html.escape(format_display_ticker(row.best_ticker))
        lines.append(
            f"  – {lbl}: n={row.closed_count}, WR {row.win_rate_pct:.0f}%, "
            f"ср. <b>{signed_float(row.avg_return_pct, 2)}%</b> "
            f"(лучш. {best_t} {signed_float(row.best_return_pct, 2)}%)"
        )
    return "\n".join(lines)


def format_swing_stats_caption_line(summary: SwingStatsSummary) -> str:
    """Single-line SWING summary appended to the /stats PNG caption."""
    if summary.open_count == 0 and summary.closed_count == 0:
        return ""
    if summary.closed_count == 0:
        return f"🧭 <b>SWING ({summary.days} дн.)</b> · открыто: {summary.open_count}, закрытых пока нет"
    return (
        f"🧭 <b>SWING ({summary.days} дн.)</b> · закрыто: {summary.closed_count} "
        f"(откр. {summary.open_count}) · в плюс: <b>{summary.win_rate_pct:.0f}%</b> · "
        f"TP1: <b>{summary.tp1_rate_pct:.0f}%</b> · "
        f"сумма: <b>{signed_float(summary.cum_return_pct, 2)}%</b>"
    )
