"""Pure domain state machine for threaded Signal Lifecycle Telegram replies."""

from __future__ import annotations

import html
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
        )


@dataclass(frozen=True, slots=True)
class LifecycleUpdate:
    kind: str  # BREAKEVEN | TARGET_HIT | STOPPED_OUT | EXPIRED
    tracked: TrackedSignal
    current_price: float
    return_pct: float
    elapsed_minutes: int
    reply_html: str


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
        }

    @classmethod
    def from_dict(cls, raw: dict[str, object]) -> SignalFollowupRecord:
        upd_raw = raw.get("updated_at")
        lp = raw.get("last_price")
        r15 = raw.get("ret_15m_bps")
        r60 = raw.get("ret_1h_bps")
        sp = raw.get("stop_price")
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
        )


def update_followup_telemetry(
    record: SignalFollowupRecord,
    *,
    current_price: float,
    now: datetime,
    max_tracking_hours: float = 4.0,
) -> SignalFollowupRecord:
    """Update MFE, MAE, +15m/+1h checkpoints, and first-hit locked post_status inside tracking window."""
    if current_price <= 0 or record.entry_price <= 0:
        return record
    elapsed_min = max(0.0, (now - record.opened_at).total_seconds() / 60.0)
    if elapsed_min > max_tracking_hours * 60.0:
        return record
    sign = 1.0 if record.direction == "long" else -1.0
    cur_bps = ((current_price - record.entry_price) / record.entry_price) * 10_000.0 * sign
    mfe = max(record.mfe_bps, cur_bps)
    mae = min(record.mae_bps, cur_bps)
    r15 = record.ret_15m_bps
    r60 = record.ret_1h_bps
    if r15 is None and elapsed_min >= 15.0:
        r15 = round(cur_bps, 2)
    if r60 is None and elapsed_min >= 60.0:
        r60 = round(cur_bps, 2)

    has_stop = record.stop_price is not None and record.stop_price > 0
    if record.post_status == "WORKED_OUT":
        status = "WORKED_OUT"
        stop_hit = record.atr_stop_hit
    elif record.atr_stop_hit or record.post_status == "INVALIDATED":
        status = "INVALIDATED"
        stop_hit = record.atr_stop_hit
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
        mfe_bps=round(mfe, 2),
        mae_bps=round(mae, 2),
        post_status=status,
        updated_at=now,
        atr_stop_hit=stop_hit,
    )


def format_signal_followup_for_copilot(record: SignalFollowupRecord) -> str:
    """Format factual post-signal telemetry block for Copilot replies."""
    status_ru = {
        "WORKED_OUT": "отработал в плюс",
        "INVALIDATED": "пошёл против сценария",
        "IN_PROGRESS": "в процессе",
    }.get(record.post_status, record.post_status)
    dir_ru = "ЛОНГ" if record.direction == "long" else "ШОРТ"
    parts = [
        f"Пост-анализ сигнала {record.ticker} ({dir_ru}, {record.signal_type}): статус — {status_ru}.",
        f"Вход: {record.entry_price:g}" + (f", текущая: {record.last_price:g}" if record.last_price else "") + ".",
        f"Режим при входе: {record.entry_regime}.",
        f"Макс. ход в плюс (MFE): {signed_float(record.mfe_bps, 1)} б.п., макс. просадка (MAE): {signed_float(record.mae_bps, 1)} б.п.",
    ]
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
    lines = [
        f"<b>📍 Статус сигнала · {html.escape(record.ticker)} ({dir_ru})</b>",
        origin_line,
        f"• <b>Статус:</b> {status_ru}",
        f"• <b>Вход:</b> <code>{record.entry_price:g}</code>"
        + (f" → <b>сейчас:</b> <code>{record.last_price:g}</code>" if record.last_price else ""),
        f"• <b>MFE (макс. профит):</b> <b>{signed_float(mfe_pct, 2)}%</b> ({signed_float(record.mfe_bps, 0)} б.п.)",
        f"• <b>MAE (макс. просадка):</b> <b>{signed_float(mae_pct, 2)}%</b> ({signed_float(record.mae_bps, 0)} б.п.)",
        f"• <b>ATR-стоп:</b> {stop_txt}",
    ]
    if record.ret_15m_bps is not None:
        lines.append(f"• <b>+15 мин:</b> {signed_float(record.ret_15m_bps / 100.0, 2)}% ({signed_float(record.ret_15m_bps, 0)} б.п.)")
    if record.ret_1h_bps is not None:
        lines.append(f"• <b>+1 час:</b> {signed_float(record.ret_1h_bps / 100.0, 2)}% ({signed_float(record.ret_1h_bps, 0)} б.п.)")
    return "\n".join(lines)
