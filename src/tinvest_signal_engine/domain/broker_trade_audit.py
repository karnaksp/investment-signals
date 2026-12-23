"""Pure domain FIFO trade journal & signal-alignment auditor for T-Invest executed fills."""

from __future__ import annotations

import html
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

_MSK = ZoneInfo("Europe/Moscow")


@dataclass(frozen=True, slots=True)
class BrokerExecutedFill:
    ticker: str
    side: str  # "buy" | "sell"
    quantity: float
    price: float
    commission_rub: float
    executed_at: datetime


@dataclass(frozen=True, slots=True)
class ReconstructedTrade:
    ticker: str
    side: str  # "long" | "short"
    entry_at: datetime
    exit_at: datetime
    entry_price: float
    exit_price: float
    quantity: float
    net_pnl_rub: float
    net_pnl_pct: float
    msk_hour: int
    signal_alignment: str  # WITH_SIGNAL | AGAINST_SIGNAL | NO_SIGNAL


@dataclass(frozen=True, slots=True)
class BucketSummary:
    label: str
    count: int
    wins: int
    net_pnl_rub: float

    @property
    def win_rate_pct(self) -> float:
        return (self.wins / self.count) * 100.0 if self.count > 0 else 0.0


@dataclass(frozen=True, slots=True)
class BrokerTradeAudit:
    days: int
    total_trades: int
    wins: int
    losses: int
    net_pnl_rub: float
    profit_factor: float
    session_buckets: tuple[BucketSummary, ...]
    ticker_stats: tuple[BucketSummary, ...]
    with_signal: BucketSummary
    against_signal: BucketSummary


def _normalize_dir(raw: str) -> str:
    low = (raw or "").lower()
    if any(k in low for k in ("long", "buy", "up", "вверх", "bull")):
        return "long"
    if any(k in low for k in ("short", "sell", "down", "вниз", "bear")):
        return "short"
    return ""


def _match_signal_alignment(
    ticker: str,
    side: str,
    entry_at: datetime,
    recent_signals: Sequence[Mapping[str, object]],
    *,
    window_minutes: int = 45,
) -> str:
    clean_t = ticker.upper().split("_", maxsplit=1)[0]
    entry_utc = entry_at.replace(tzinfo=UTC) if entry_at.tzinfo is None else entry_at.astimezone(UTC)
    for sig in recent_signals:
        st = str(sig.get("ticker") or "").upper().split("_", maxsplit=1)[0]
        if st != clean_t:
            continue
        raw_dt = sig.get("detected_at") or sig.get("opened_at") or ""
        try:
            dt = raw_dt if isinstance(raw_dt, datetime) else datetime.fromisoformat(str(raw_dt))
            sig_utc = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
        except ValueError:
            continue
        diff_min = (entry_utc - sig_utc).total_seconds() / 60.0
        if -5.0 <= diff_min <= window_minutes:
            s_dir = _normalize_dir(str(sig.get("direction") or sig.get("signal_type") or ""))
            if not s_dir:
                continue
            return "WITH_SIGNAL" if s_dir == side else "AGAINST_SIGNAL"
    return "NO_SIGNAL"


def reconstruct_closed_trades_fifo(
    fills: Sequence[BrokerExecutedFill],
    *,
    recent_signals: Sequence[Mapping[str, object]] = (),
) -> tuple[ReconstructedTrade, ...]:
    """Match executed buy/sell fills via FIFO into closed trades tagged with MSK hour & signal alignment."""
    import math

    ordered = sorted(
        (
            f
            for f in fills
            if math.isfinite(f.quantity)
            and math.isfinite(f.price)
            and f.quantity > 0
            and f.price > 0
            and f.side in {"buy", "sell"}
        ),
        key=lambda x: x.executed_at,
    )
    # queue per ticker: [signed_qty, price, comm_per_unit, executed_at]
    lots: dict[str, deque[list[object]]] = defaultdict(deque)
    closed: list[ReconstructedTrade] = []

    for fill in ordered:
        t = fill.ticker.upper().split("_", maxsplit=1)[0].strip()
        if not t:
            continue
        remaining = float(fill.quantity)
        comm_per_unit = float(fill.commission_rub) / remaining
        fill_sign = 1.0 if fill.side == "buy" else -1.0
        q = lots[t]

        while remaining > 1e-8 and q and (float(q[0][0]) * fill_sign < 0):  # type: ignore[arg-type]
            lot = q[0]
            lot_signed = float(lot[0])  # type: ignore[arg-type]
            lot_qty = abs(lot_signed)
            lot_price = float(lot[1])  # type: ignore[arg-type]
            lot_comm = float(lot[2])  # type: ignore[arg-type]
            lot_dt = lot[3]
            if not isinstance(lot_dt, datetime):
                q.popleft()
                continue

            matched = min(remaining, lot_qty)
            trade_side = "long" if lot_signed > 0 else "short"
            gross = (
                (fill.price - lot_price) * matched
                if trade_side == "long"
                else (lot_price - fill.price) * matched
            )
            net_rub = gross - (lot_comm + comm_per_unit) * matched
            notional = lot_price * matched
            net_pct = (net_rub / notional) * 100.0 if notional > 0 else 0.0
            entry_msk = (
                lot_dt.replace(tzinfo=UTC) if lot_dt.tzinfo is None else lot_dt.astimezone(UTC)
            ).astimezone(_MSK)
            alignment = _match_signal_alignment(t, trade_side, lot_dt, recent_signals)
            closed.append(
                ReconstructedTrade(
                    ticker=t,
                    side=trade_side,
                    entry_at=lot_dt,
                    exit_at=fill.executed_at,
                    entry_price=lot_price,
                    exit_price=fill.price,
                    quantity=matched,
                    net_pnl_rub=round(net_rub, 2),
                    net_pnl_pct=round(net_pct, 2),
                    msk_hour=entry_msk.hour,
                    signal_alignment=alignment,
                )
            )
            remaining -= matched
            if matched >= lot_qty - 1e-8:
                q.popleft()
            else:
                lot[0] = (lot_qty - matched) * (1.0 if lot_signed > 0 else -1.0)

        if remaining > 1e-8:
            q.append([remaining * fill_sign, float(fill.price), comm_per_unit, fill.executed_at])

    return tuple(closed)


def _session_bucket_label(msk_hour: int) -> str:
    if 10 <= msk_hour < 12:
        return "10:00–12:00 (открытие)"
    if 12 <= msk_hour < 16:
        return "12:00–16:00 (день)"
    if 16 <= msk_hour < 19:
        return "16:00–19:00 (США/клиринг)"
    if msk_hour >= 19 or msk_hour < 7:
        return "19:00+ (вечёрка)"
    return "07:00–10:00 (утренняя)"


def build_weekly_broker_audit(
    trades: Sequence[ReconstructedTrade],
    *,
    days: int = 7,
) -> BrokerTradeAudit:
    total = len(trades)
    wins = sum(1 for t in trades if t.net_pnl_rub > 0)
    losses = sum(1 for t in trades if t.net_pnl_rub < 0)
    gross_win = sum(t.net_pnl_rub for t in trades if t.net_pnl_rub > 0)
    gross_loss = abs(sum(t.net_pnl_rub for t in trades if t.net_pnl_rub < 0))
    pf = (gross_win / gross_loss) if gross_loss > 0 else (99.9 if gross_win > 0 else 0.0)
    net = sum(t.net_pnl_rub for t in trades)

    by_hour: dict[str, list[ReconstructedTrade]] = defaultdict(list)
    by_ticker: dict[str, list[ReconstructedTrade]] = defaultdict(list)
    for t in trades:
        by_hour[_session_bucket_label(t.msk_hour)].append(t)
        by_ticker[t.ticker].append(t)

    def _mk(label: str, group: Sequence[ReconstructedTrade]) -> BucketSummary:
        return BucketSummary(
            label=label,
            count=len(group),
            wins=sum(1 for x in group if x.net_pnl_rub > 0),
            net_pnl_rub=round(sum(x.net_pnl_rub for x in group), 2),
        )

    session_buckets = tuple(
        _mk(lbl, grp)
        for lbl, grp in sorted(by_hour.items(), key=lambda x: sum(i.net_pnl_rub for i in x[1]), reverse=True)
    )
    ticker_stats = tuple(
        _mk(lbl, grp)
        for lbl, grp in sorted(by_ticker.items(), key=lambda x: sum(i.net_pnl_rub for i in x[1]), reverse=True)
    )
    with_sig = _mk("По сигналам бота", [t for t in trades if t.signal_alignment == "WITH_SIGNAL"])
    against_sig = _mk("Против сигналов бота", [t for t in trades if t.signal_alignment == "AGAINST_SIGNAL"])

    return BrokerTradeAudit(
        days=days,
        total_trades=total,
        wins=wins,
        losses=losses,
        net_pnl_rub=round(net, 2),
        profit_factor=round(pf, 2),
        session_buckets=session_buckets,
        ticker_stats=ticker_stats,
        with_signal=with_sig,
        against_signal=against_sig,
    )


def _fmt_signed_rub(val: float) -> str:
    if abs(val) < 0.5:
        return "0 ₽"
    return f"{val:+,.0f} ₽".replace(",", " ")


def format_broker_trade_audit_html(audit: BrokerTradeAudit) -> str:
    if audit.total_trades == 0:
        return (
            f"<b>📒 Авто-дневник сделок за {audit.days} дн. (/myjournal)</b>\n"
            "• Закрытых сделок за выбранный период не найдено.\n"
            "• Подключите портфель Т-Инвестиций в ЛС: <code>/connect</code>"
        )
    wr = (audit.wins / audit.total_trades) * 100.0
    pf_txt = "∞" if audit.profit_factor >= 99.0 else f"{audit.profit_factor:.2f}"
    lines = [
        f"<b>📒 Авто-дневник сделок за {audit.days} дн. (/myjournal)</b>",
        f"• <b>Закрытых сделок:</b> {audit.total_trades} (в плюс {audit.wins} / в минус {audit.losses}, винрейт <b>{wr:.0f}%</b>)",
        f"• <b>Итог (с комиссией):</b> <b>{_fmt_signed_rub(audit.net_pnl_rub)}</b> · Профит-фактор: <b>{pf_txt}</b>",
    ]
    if audit.session_buckets:
        lines.append("\n<b>По часам (МСК):</b>")
        for b in audit.session_buckets:
            dot = "🟢" if b.net_pnl_rub > 0 else ("🔴" if b.net_pnl_rub < 0 else "⚪")
            lines.append(f"{dot} {html.escape(b.label)}: <b>{_fmt_signed_rub(b.net_pnl_rub)}</b> ({b.count} сд., {b.win_rate_pct:.0f}%+)")
    if audit.ticker_stats:
        lines.append("\n<b>Лучшие и худшие бумаги:</b>")
        shown = list(audit.ticker_stats[:3])
        if len(audit.ticker_stats) > 3:
            shown.append(audit.ticker_stats[-1])
        for b in shown:
            dot = "🟢" if b.net_pnl_rub > 0 else ("🔴" if b.net_pnl_rub < 0 else "⚪")
            lines.append(f"{dot} <b>{html.escape(b.label)}</b>: {_fmt_signed_rub(b.net_pnl_rub)} ({b.count} сд.)")
    if audit.with_signal.count > 0 or audit.against_signal.count > 0:
        lines.append("\n<b>Сравнение с сигналами бота (±45 мин):</b>")
        if audit.with_signal.count > 0:
            lines.append(
                f"• По сигналам: <b>{_fmt_signed_rub(audit.with_signal.net_pnl_rub)}</b> "
                f"({audit.with_signal.count} сд., {audit.with_signal.win_rate_pct:.0f}%+)"
            )
        if audit.against_signal.count > 0:
            lines.append(
                f"• Против сигналов: <b>{_fmt_signed_rub(audit.against_signal.net_pnl_rub)}</b> "
                f"({audit.against_signal.count} сд., {audit.against_signal.win_rate_pct:.0f}%+)"
            )
    return "\n".join(lines)
