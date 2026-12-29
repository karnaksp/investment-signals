"""Pure domain state machine for threaded Signal Lifecycle Telegram replies."""

from __future__ import annotations

import html
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from tinvest_signal_engine.domain.number_format import signed_float

_MSK = ZoneInfo("Europe/Moscow")


@dataclass(frozen=True, slots=True)
class TrackedSignal:
    signal_id: str
    ticker: str
    instrument_id: str
    signal_type: str
    direction: str  # "long" | "short"
    entry_price: float
    stop_price: float
    target_price: float
    chat_id: str
    message_id: int
    message_thread_id: int | None
    opened_at: datetime
    status: str = "OPEN"  # OPEN | CLOSED
    breakeven_notified: bool = False
    dynamic_exit_mode: bool = False
    peak_return_pct: float = 0.0
    trailing_stop_pct: float = -0.50
    early_cancel_checked: bool = False

    def to_dict(self) -> dict[str, object]:
        return {
            "signal_id": self.signal_id,
            "ticker": self.ticker,
            "instrument_id": self.instrument_id,
            "signal_type": self.signal_type,
            "direction": self.direction,
            "entry_price": self.entry_price,
            "stop_price": self.stop_price,
            "target_price": self.target_price,
            "chat_id": self.chat_id,
            "message_id": self.message_id,
            "message_thread_id": self.message_thread_id,
            "opened_at": self.opened_at.isoformat(),
            "status": self.status,
            "breakeven_notified": self.breakeven_notified,
            "dynamic_exit_mode": self.dynamic_exit_mode,
            "peak_return_pct": round(self.peak_return_pct, 4),
            "trailing_stop_pct": round(self.trailing_stop_pct, 4),
            "early_cancel_checked": self.early_cancel_checked,
        }

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> TrackedSignal:
        raw_thread = data.get("message_thread_id")
        return cls(
            signal_id=str(data["signal_id"]),
            ticker=str(data["ticker"]),
            instrument_id=str(data["instrument_id"]),
            signal_type=str(data["signal_type"]),
            direction=str(data["direction"]),
            entry_price=float(data["entry_price"]),  # type: ignore[arg-type]
            stop_price=float(data["stop_price"]),  # type: ignore[arg-type]
            target_price=float(data["target_price"]),  # type: ignore[arg-type]
            chat_id=str(data["chat_id"]),
            message_id=int(data["message_id"]),  # type: ignore[arg-type]
            message_thread_id=int(raw_thread) if raw_thread is not None else None,  # type: ignore[arg-type]
            opened_at=datetime.fromisoformat(str(data["opened_at"])),
            status=str(data.get("status") or "OPEN"),
            breakeven_notified=bool(data.get("breakeven_notified")),
            dynamic_exit_mode=bool(data.get("dynamic_exit_mode")),
            peak_return_pct=float(data.get("peak_return_pct") or 0.0),  # type: ignore[arg-type]
            trailing_stop_pct=float(data.get("trailing_stop_pct") if data.get("trailing_stop_pct") is not None else -0.50),  # type: ignore[arg-type]
            early_cancel_checked=bool(data.get("early_cancel_checked")),
        )


@dataclass(frozen=True, slots=True)
class LifecycleUpdate:
    kind: str  # BREAKEVEN | TARGET_HIT | STOPPED_OUT | EXPIRED | REVERSED
    tracked: TrackedSignal
    current_price: float
    return_pct: float
    elapsed_minutes: int
    reply_html: str


def find_opposite_active_signals(
    active: Sequence[TrackedSignal],
    *,
    ticker: str,
    new_direction: str,
    chat_id: str,
    message_thread_id: int | None,
    exclude_signal_id: str = "",
) -> list[TrackedSignal]:
    """Return active OPEN signals on the same ticker/chat/thread with the opposite direction."""
    new_dir = (new_direction or "").strip().lower()
    target_ticker = (ticker or "").strip().upper()
    target_chat = str(chat_id or "")
    if new_dir not in {"long", "short"} or not target_ticker:
        return []
    out: list[TrackedSignal] = []
    for tracked in active:
        if tracked.status != "OPEN":
            continue
        if tracked.signal_id == exclude_signal_id:
            continue
        if tracked.ticker.strip().upper() != target_ticker:
            continue
        if str(tracked.chat_id or "") != target_chat:
            continue
        if tracked.message_thread_id != message_thread_id:
            continue
        old_dir = (tracked.direction or "").strip().lower()
        if old_dir not in {"long", "short"} or old_dir == new_dir:
            continue
        out.append(tracked)
    return out


def build_opposite_reversal_update(
    tracked: TrackedSignal,
    *,
    new_direction: str,
    current_price: float,
    now: datetime,
) -> tuple[TrackedSignal, LifecycleUpdate]:
    """Close an open tracked signal because an opposite-direction signal fired."""
    opened = (
        tracked.opened_at.replace(tzinfo=UTC)
        if tracked.opened_at.tzinfo is None
        else tracked.opened_at.astimezone(UTC)
    )
    now_utc = now.replace(tzinfo=UTC) if now.tzinfo is None else now.astimezone(UTC)
    elapsed_sec = max(0.0, (now_utc - opened).total_seconds())
    elapsed_min = max(1, round(elapsed_sec / 60.0))
    is_long = (tracked.direction or "").strip().lower() == "long"
    if current_price > 0 and tracked.entry_price > 0:
        signed_ret_pct = (
            ((current_price - tracked.entry_price) / tracked.entry_price)
            * 100.0
            * (1.0 if is_long else -1.0)
        )
    else:
        signed_ret_pct = 0.0
    old_dir_ru = "ЛОНГ" if is_long else "ШОРТ"
    new_dir_ru = "ЛОНГ" if (new_direction or "").strip().lower() == "long" else "ШОРТ"
    closed = replace(tracked, status="CLOSED")
    reply_html = (
        f"🔄 <b>{html.escape(tracked.ticker)}</b>: отмена {old_dir_ru} по обратному сигналу "
        f"{new_dir_ru} (<code>{current_price:g}</code>, {_fmt_pct_2(signed_ret_pct)} "
        f"за {elapsed_min} мин) — актуальна новая идея."
    )
    return closed, LifecycleUpdate(
        kind="REVERSED",
        tracked=closed,
        current_price=current_price,
        return_pct=round(signed_ret_pct, 2),
        elapsed_minutes=elapsed_min,
        reply_html=reply_html,
    )


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def evaluate_tracked_signal(
    tracked: TrackedSignal,
    *,
    current_price: float,
    now: datetime,
    max_age_hours: float = 3.0,
) -> tuple[TrackedSignal, LifecycleUpdate | None]:
    """Advance one tracked signal; strictly emits at most 2 replies (+1R and terminal)."""
    if tracked.status != "OPEN" or current_price <= 0 or tracked.entry_price <= 0:
        return tracked, None

    elapsed_sec = max(0.0, (now - tracked.opened_at).total_seconds())
    elapsed_min = max(1, round(elapsed_sec / 60.0))
    is_long = tracked.direction == "long"
    risk_dist = abs(tracked.entry_price - tracked.stop_price)
    signed_ret_pct = (
        ((current_price - tracked.entry_price) / tracked.entry_price) * 100.0
        * (1.0 if is_long else -1.0)
    )

    if elapsed_sec > max_age_hours * 3600.0:
        closed = replace(tracked, status="CLOSED")
        return closed, LifecycleUpdate(
            kind="EXPIRED",
            tracked=closed,
            current_price=current_price,
            return_pct=round(signed_ret_pct, 2),
            elapsed_minutes=elapsed_min,
            reply_html="",  # silent expiry
        )

    if tracked.dynamic_exit_mode:
        new_peak = max(tracked.peak_return_pct, signed_ret_pct)
        new_trail = tracked.trailing_stop_pct
        if new_peak >= 0.18:
            new_trail = max(new_trail, 0.08)
        if new_peak >= 0.35:
            new_trail = max(new_trail, new_peak - 0.20)

        if signed_ret_pct <= new_trail:
            closed = replace(
                tracked,
                status="CLOSED",
                peak_return_pct=round(new_peak, 4),
                trailing_stop_pct=round(new_trail, 4),
            )
            if new_trail > 0.085:
                msg = (
                    f"✅ <b>{html.escape(tracked.ticker)}</b>: фиксация по трейлингу "
                    f"(<code>{current_price:g}</code>, <b>{_fmt_pct_2(signed_ret_pct)}</b>, "
                    f"пик {_fmt_pct_2(new_peak)} за {elapsed_min} мин)."
                )
                return closed, LifecycleUpdate("TRAILING_EXIT", closed, current_price, round(signed_ret_pct, 2), elapsed_min, msg)
            if tracked.breakeven_notified or new_trail >= 0.075:
                actual_ret = round(signed_ret_pct, 2)
                msg = (
                    f"🛡 <b>{html.escape(tracked.ticker)}</b>: выход в безубыток "
                    f"(<code>{current_price:g}</code>, <b>{_fmt_pct_2(signed_ret_pct)}</b> за {elapsed_min} мин)."
                )
                return closed, LifecycleUpdate("BREAKEVEN_EXIT", closed, current_price, actual_ret, elapsed_min, msg)
            msg = (
                f"❌ <b>{html.escape(tracked.ticker)}</b>: защитный стоп "
                f"(<code>{current_price:g}</code>, {_fmt_pct_2(signed_ret_pct)} за {elapsed_min} мин)."
            )
            return closed, LifecycleUpdate("STOPPED_OUT", closed, current_price, round(signed_ret_pct, 2), elapsed_min, msg)

        early_checked = tracked.early_cancel_checked
        if not early_checked and 270.0 <= elapsed_sec <= 480.0:
            if new_peak < 0.12 and signed_ret_pct <= -0.15:
                closed = replace(
                    tracked,
                    status="CLOSED",
                    peak_return_pct=round(new_peak, 4),
                    trailing_stop_pct=round(new_trail, 4),
                    early_cancel_checked=True,
                )
                msg = (
                    f"⚠️ <b>{html.escape(tracked.ticker)}</b>: ранняя отмена на 5-й мин "
                    f"(<code>{current_price:g}</code>, {_fmt_pct_2(signed_ret_pct)}) — импульс не подтвердился."
                )
                return closed, LifecycleUpdate("EARLY_CANCEL_5M", closed, current_price, round(signed_ret_pct, 2), elapsed_min, msg)
            early_checked = True

        if not tracked.breakeven_notified and new_peak >= 0.18:
            updated = replace(
                tracked,
                breakeven_notified=True,
                peak_return_pct=round(new_peak, 4),
                trailing_stop_pct=round(new_trail, 4),
                early_cancel_checked=early_checked,
            )
            msg = (
                f"🛡 <b>{html.escape(tracked.ticker)}</b>: в плюсе "
                f"<b>{_fmt_pct_2(signed_ret_pct)}</b> за {elapsed_min} мин — "
                "стоп переведён в безубыток + трейлинг."
            )
            return updated, LifecycleUpdate("BREAKEVEN", updated, current_price, round(signed_ret_pct, 2), elapsed_min, msg)

        return (
            replace(
                tracked,
                peak_return_pct=round(new_peak, 4),
                trailing_stop_pct=round(new_trail, 4),
                early_cancel_checked=early_checked,
            ),
            None,
        )

    hit_target = current_price >= tracked.target_price if is_long else current_price <= tracked.target_price
    hit_stop = current_price <= tracked.stop_price if is_long else current_price >= tracked.stop_price

    if hit_target:
        closed = replace(tracked, status="CLOSED")
        msg = (
            f"✅ <b>{html.escape(tracked.ticker)}</b>: цель достигнута "
            f"(<code>{current_price:g}</code>, <b>{_fmt_pct_2(signed_ret_pct)}</b> за {elapsed_min} мин)."
        )
        return closed, LifecycleUpdate("TARGET_HIT", closed, current_price, round(signed_ret_pct, 2), elapsed_min, msg)

    if hit_stop:
        closed = replace(tracked, status="CLOSED")
        msg = (
            f"❌ <b>{html.escape(tracked.ticker)}</b>: уровень отмены пробит "
            f"(<code>{current_price:g}</code>, {_fmt_pct_2(signed_ret_pct)} за {elapsed_min} мин)."
        )
        return closed, LifecycleUpdate("STOPPED_OUT", closed, current_price, round(signed_ret_pct, 2), elapsed_min, msg)

    if not tracked.breakeven_notified and risk_dist > 0:
        target_dist = abs(tracked.target_price - tracked.entry_price)
        be_dist = min(risk_dist, target_dist * 0.65) if target_dist > 0 else risk_dist
        be_price = tracked.entry_price + be_dist if is_long else tracked.entry_price - be_dist
        reached_be = current_price >= be_price if is_long else current_price <= be_price
        if reached_be:
            updated = replace(tracked, breakeven_notified=True)
            msg = (
                f"🛡 <b>{html.escape(tracked.ticker)}</b>: сценарий в плюсе "
                f"(<code>{current_price:g}</code>, <b>{_fmt_pct_2(signed_ret_pct)}</b> за {elapsed_min} мин) — "
                "можно перенести стоп в безубыток."
            )
            return updated, LifecycleUpdate("BREAKEVEN", updated, current_price, round(signed_ret_pct, 2), elapsed_min, msg)

    return tracked, None


@dataclass(frozen=True, slots=True)
class SignalFollowupRecord:
    """Post-signal telemetry (+15m / +1h, MFE/MAE, spread/regime) indexed by Telegram message_id."""

    signal_id: str
    ticker: str
    instrument_id: str
    signal_type: str
    direction: str  # "long" | "short"
    entry_price: float
    chat_id: str
    message_id: int
    opened_at: datetime
    entry_regime: str = "UNKNOWN"
    last_price: float | None = None
    ret_15m_bps: float | None = None
    ret_1h_bps: float | None = None
    mfe_bps: float = 0.0
    mae_bps: float = 0.0
    post_status: str = "IN_PROGRESS"  # WORKED_OUT | IN_PROGRESS | INVALIDATED
    updated_at: datetime | None = None
    stop_price: float | None = None
    atr_stop_hit: bool = False
    horizon: str = "INTRADAY"  # INTRADAY | SWING
    tp1_price: float | None = None
    tp1_hit: bool = False
    tp2_price: float | None = None
    ret_1d_bps: float | None = None
    ret_3d_bps: float | None = None
    ret_5d_bps: float | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "signal_id": self.signal_id,
            "ticker": self.ticker,
            "instrument_id": self.instrument_id,
            "signal_type": self.signal_type,
            "direction": self.direction,
            "entry_price": self.entry_price,
            "chat_id": self.chat_id,
            "message_id": self.message_id,
            "opened_at": self.opened_at.isoformat(),
            "entry_regime": self.entry_regime,
            "last_price": self.last_price,
            "ret_15m_bps": self.ret_15m_bps,
            "ret_1h_bps": self.ret_1h_bps,
            "mfe_bps": round(self.mfe_bps, 2),
            "mae_bps": round(self.mae_bps, 2),
            "post_status": self.post_status,
            "updated_at": self.updated_at.isoformat() if self.updated_at is not None else None,
            "stop_price": self.stop_price,
            "atr_stop_hit": self.atr_stop_hit,
            "horizon": self.horizon,
            "tp1_price": self.tp1_price,
            "tp1_hit": self.tp1_hit,
            "tp2_price": self.tp2_price,
            "ret_1d_bps": self.ret_1d_bps,
            "ret_3d_bps": self.ret_3d_bps,
            "ret_5d_bps": self.ret_5d_bps,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, object]) -> SignalFollowupRecord:
        upd_raw = raw.get("updated_at")
        lp = raw.get("last_price")
        r15 = raw.get("ret_15m_bps")
        r60 = raw.get("ret_1h_bps")
        sp = raw.get("stop_price")
        tp1 = raw.get("tp1_price")
        tp2 = raw.get("tp2_price")
        r1d = raw.get("ret_1d_bps")
        r3d = raw.get("ret_3d_bps")
        r5d = raw.get("ret_5d_bps")
        return cls(
            signal_id=str(raw["signal_id"]),
            ticker=str(raw["ticker"]),
            instrument_id=str(raw["instrument_id"]),
            signal_type=str(raw["signal_type"]),
            direction=str(raw["direction"]),
            entry_price=float(raw["entry_price"]),  # type: ignore[arg-type]
            chat_id=str(raw["chat_id"]),
            message_id=int(raw["message_id"]),  # type: ignore[arg-type]
            opened_at=datetime.fromisoformat(str(raw["opened_at"])),
            entry_regime=str(raw.get("entry_regime") or "UNKNOWN"),
            last_price=float(lp) if lp is not None else None,  # type: ignore[arg-type]
            ret_15m_bps=float(r15) if r15 is not None else None,  # type: ignore[arg-type]
            ret_1h_bps=float(r60) if r60 is not None else None,  # type: ignore[arg-type]
            mfe_bps=float(raw.get("mfe_bps") or 0.0),  # type: ignore[arg-type]
            mae_bps=float(raw.get("mae_bps") or 0.0),  # type: ignore[arg-type]
            post_status=str(raw.get("post_status") or "IN_PROGRESS"),
            updated_at=datetime.fromisoformat(str(upd_raw)) if upd_raw else None,
            stop_price=float(sp) if sp is not None else None,  # type: ignore[arg-type]
            atr_stop_hit=bool(raw.get("atr_stop_hit")),
            horizon=str(raw.get("horizon") or "INTRADAY"),
            tp1_price=float(tp1) if tp1 is not None else None,  # type: ignore[arg-type]
            tp1_hit=bool(raw.get("tp1_hit")),
            tp2_price=float(tp2) if tp2 is not None else None,  # type: ignore[arg-type]
            ret_1d_bps=float(r1d) if r1d is not None else None,  # type: ignore[arg-type]
            ret_3d_bps=float(r3d) if r3d is not None else None,  # type: ignore[arg-type]
            ret_5d_bps=float(r5d) if r5d is not None else None,  # type: ignore[arg-type]
        )


def update_followup_telemetry(
    record: SignalFollowupRecord,
    *,
    current_price: float,
    now: datetime,
    max_tracking_hours: float = 4.0,
) -> SignalFollowupRecord:
    """Update MFE, MAE, checkpoints, and first-hit locked post_status per horizon window."""
    if current_price <= 0 or record.entry_price <= 0:
        return record
    is_swing = record.horizon.upper() == "SWING"
    effective_hours = 168.0 if is_swing else max_tracking_hours
    elapsed_min = max(0.0, (now - record.opened_at).total_seconds() / 60.0)
    if elapsed_min > effective_hours * 60.0:
        return record
    sign = 1.0 if record.direction == "long" else -1.0
    cur_bps = ((current_price - record.entry_price) / record.entry_price) * 10_000.0 * sign
    mfe = max(record.mfe_bps, cur_bps)
    mae = min(record.mae_bps, cur_bps)
    r15 = record.ret_15m_bps
    r60 = record.ret_1h_bps
    r1d = record.ret_1d_bps
    r3d = record.ret_3d_bps
    r5d = record.ret_5d_bps
    if r15 is None and elapsed_min >= 15.0:
        r15 = round(cur_bps, 2)
    if r60 is None and elapsed_min >= 60.0:
        r60 = round(cur_bps, 2)
    if is_swing:
        if r1d is None and elapsed_min >= 1440.0:
            r1d = round(cur_bps, 2)
        if r3d is None and elapsed_min >= 4320.0:
            r3d = round(cur_bps, 2)
        if r5d is None and elapsed_min >= 7200.0:
            r5d = round(cur_bps, 2)

    has_stop = record.stop_price is not None and record.stop_price > 0
    tp1_hit = record.tp1_hit
    if is_swing and not tp1_hit and record.tp1_price is not None and record.tp1_price > 0:
        tp1_hit = current_price >= record.tp1_price if record.direction == "long" else current_price <= record.tp1_price

    if record.post_status == "WORKED_OUT":
        status = "WORKED_OUT"
        stop_hit = record.atr_stop_hit
    elif record.atr_stop_hit or record.post_status == "INVALIDATED":
        status = "INVALIDATED"
        stop_hit = record.atr_stop_hit
    elif is_swing:
        stop_hit = (
            (current_price <= record.stop_price if record.direction == "long" else current_price >= record.stop_price)
            if has_stop
            else False
        )
        tp2_hit = (
            (current_price >= record.tp2_price if record.direction == "long" else current_price <= record.tp2_price)
            if (record.tp2_price is not None and record.tp2_price > 0)
            else False
        )
        if stop_hit:
            status = "INVALIDATED"
        elif tp2_hit:
            status = "WORKED_OUT"
        else:
            status = "IN_PROGRESS"
    else:
        stop_hit = (
            (current_price <= record.stop_price if record.direction == "long" else current_price >= record.stop_price)
            if has_stop
            else False
        )
        if stop_hit:
            status = "INVALIDATED"
        elif cur_bps >= 25.0 or mfe >= 45.0:
            status = "WORKED_OUT"
        elif not has_stop and (cur_bps <= -35.0 or mae <= -50.0):
            status = "INVALIDATED"
        else:
            status = "IN_PROGRESS"

    return replace(
        record,
        last_price=current_price,
        ret_15m_bps=r15,
        ret_1h_bps=r60,
        ret_1d_bps=r1d,
        ret_3d_bps=r3d,
        ret_5d_bps=r5d,
        mfe_bps=round(mfe, 2),
        mae_bps=round(mae, 2),
        post_status=status,
        updated_at=now,
        atr_stop_hit=stop_hit,
        tp1_hit=tp1_hit,
    )


def format_signal_followup_for_copilot(record: SignalFollowupRecord) -> str:
    """Format factual post-signal telemetry block for Copilot replies (INTRADAY and SWING)."""
    is_swing = record.horizon.upper() == "SWING"
    status_ru = {
        "WORKED_OUT": "отработал в плюс",
        "INVALIDATED": "пошёл против сценария",
        "IN_PROGRESS": "в процессе",
    }.get(record.post_status, record.post_status)
    dir_ru = "ЛОНГ" if record.direction == "long" else "ШОРТ"
    label = "СВИНГ-сигнала" if is_swing else "сигнала"
    parts = [
        f"Пост-анализ {label} {record.ticker} ({dir_ru}, {record.signal_type}): статус — {status_ru}.",
        f"Вход: {record.entry_price:g}" + (f", текущая: {record.last_price:g}" if record.last_price else "") + ".",
        f"Режим при входе: {record.entry_regime}.",
        f"Макс. ход в плюс (MFE): {signed_float(record.mfe_bps, 1)} б.п., макс. просадка (MAE): {signed_float(record.mae_bps, 1)} б.п.",
    ]
    if is_swing:
        if record.stop_price is not None and record.stop_price > 0:
            stop_state = "выбило" if record.atr_stop_hit else "выдержал"
            parts.append(f"Стоп (1D ATR): {record.stop_price:g} ({stop_state}).")
        if record.tp1_price is not None and record.tp1_price > 0:
            tp1_state = "взят" if record.tp1_hit else "в ожидании"
            parts.append(f"TP1: {record.tp1_price:g} ({tp1_state}).")
        if record.tp2_price is not None and record.tp2_price > 0:
            parts.append(f"TP2: {record.tp2_price:g}.")
        if record.ret_1d_bps is not None:
            parts.append(f"Результат +1 день: {signed_float(record.ret_1d_bps, 1)} б.п.")
        if record.ret_3d_bps is not None:
            parts.append(f"Результат +3 дня: {signed_float(record.ret_3d_bps, 1)} б.п.")
        if record.ret_5d_bps is not None:
            parts.append(f"Результат +5 дней: {signed_float(record.ret_5d_bps, 1)} б.п.")
    else:
        if record.ret_15m_bps is not None:
            parts.append(f"Результат +15 мин: {signed_float(record.ret_15m_bps, 1)} б.п.")
        if record.ret_1h_bps is not None:
            parts.append(f"Результат +1 час: {signed_float(record.ret_1h_bps, 1)} б.п.")
    return " ".join(parts)


def format_signal_debrief_html(
    record: SignalFollowupRecord | None,
    *,
    ticker: str = "",
) -> str:
    """Format concise MFE/MAE status card for the inline 📍 Статус button."""
    if record is None:
        t = f" · {html.escape(ticker.upper())}" if ticker else ""
        return (
            f"<b>📍 Статус сигнала{t}</b>\n"
            "• По этому сигналу телеметрия пока не накоплена или истёк срок хранения (24ч)."
        )
    status_ru = {
        "WORKED_OUT": "✅ Отработал",
        "INVALIDATED": "❌ Отменён",
        "IN_PROGRESS": "⏳ В работе",
    }.get(record.post_status, record.post_status)
    dir_ru = "ЛОНГ" if record.direction == "long" else "ШОРТ"
    opened_utc = (
        record.opened_at.replace(tzinfo=UTC)
        if record.opened_at.tzinfo is None
        else record.opened_at.astimezone(UTC)
    )
    opened_msk = opened_utc.astimezone(_MSK).strftime("%d.%m %H:%M МСК")
    sig_esc = html.escape(record.signal_type)
    origin_line = f"• <i>Сигнал: <code>{sig_esc}</code> · {opened_msk}</i>"
    mfe_pct = record.mfe_bps / 100.0
    mae_pct = record.mae_bps / 100.0
    if record.stop_price is not None and record.stop_price > 0:
        stop_txt = (
            f"<code>{record.stop_price:g}</code> — "
            + ("выбило ❌" if record.atr_stop_hit else "выдержал ✅")
        )
    else:
        stop_txt = "не задан"
    is_swing = record.horizon.upper() == "SWING"
    title_prefix = "📍 Статус свинга" if is_swing else "📍 Статус сигнала"
    lines = [
        f"<b>{title_prefix} · {html.escape(record.ticker)} ({dir_ru})</b>",
        origin_line,
        f"• <b>Статус:</b> {status_ru}",
        f"• <b>Вход:</b> <code>{record.entry_price:g}</code>"
        + (f" → <b>сейчас:</b> <code>{record.last_price:g}</code>" if record.last_price else ""),
        f"• <b>MFE (макс. профит):</b> <b>{signed_float(mfe_pct, 2)}%</b> ({signed_float(record.mfe_bps, 0)} б.п.)",
        f"• <b>MAE (макс. просадка):</b> <b>{signed_float(mae_pct, 2)}%</b> ({signed_float(record.mae_bps, 0)} б.п.)",
        f"• <b>{'Стоп (1D ATR)' if is_swing else 'ATR-стоп'}:</b> {stop_txt}",
    ]
    if is_swing:
        if record.tp1_price is not None and record.tp1_price > 0:
            tp1_state = "взят ✅" if record.tp1_hit else "в ожидании"
            lines.append(f"• <b>TP1:</b> <code>{record.tp1_price:g}</code> — {tp1_state}")
        if record.tp2_price is not None and record.tp2_price > 0:
            lines.append(f"• <b>TP2:</b> <code>{record.tp2_price:g}</code>")
        if record.ret_1d_bps is not None:
            lines.append(f"• <b>+1 день:</b> {signed_float(record.ret_1d_bps / 100.0, 2)}% ({signed_float(record.ret_1d_bps, 0)} б.п.)")
        if record.ret_3d_bps is not None:
            lines.append(f"• <b>+3 дня:</b> {signed_float(record.ret_3d_bps / 100.0, 2)}% ({signed_float(record.ret_3d_bps, 0)} б.п.)")
        if record.ret_5d_bps is not None:
            lines.append(f"• <b>+5 дней:</b> {signed_float(record.ret_5d_bps / 100.0, 2)}% ({signed_float(record.ret_5d_bps, 0)} б.п.)")
    else:
        if record.ret_15m_bps is not None:
            lines.append(f"• <b>+15 мин:</b> {signed_float(record.ret_15m_bps / 100.0, 2)}% ({signed_float(record.ret_15m_bps, 0)} б.п.)")
        if record.ret_1h_bps is not None:
            lines.append(f"• <b>+1 час:</b> {signed_float(record.ret_1h_bps / 100.0, 2)}% ({signed_float(record.ret_1h_bps, 0)} б.п.)")
    return "\n".join(lines)
