"""Pure domain state machine for threaded Signal Lifecycle Telegram replies."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
import html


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
    elapsed_min = max(1, int(round(elapsed_sec / 60.0)))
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
        one_r_price = tracked.entry_price + risk_dist if is_long else tracked.entry_price - risk_dist
        reached_1r = current_price >= one_r_price if is_long else current_price <= one_r_price
        if reached_1r:
            updated = replace(tracked, breakeven_notified=True)
            msg = (
                f"🛡 <b>{html.escape(tracked.ticker)}</b>: сценарий в плюсе "
                f"(<code>{current_price:g}</code>, <b>{_fmt_pct_2(signed_ret_pct)}</b>, &gt;1R за {elapsed_min} мин) — "
                "можно перенести стоп в безубыток."
            )
            return updated, LifecycleUpdate("BREAKEVEN", updated, current_price, round(signed_ret_pct, 2), elapsed_min, msg)

    return tracked, None
