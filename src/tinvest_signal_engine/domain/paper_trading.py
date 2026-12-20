"""Pure domain simulator for virtual Paper Trading (/paper) with realistic MOEX 0.04% fee."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, UTC
import html

from tinvest_signal_engine.domain.futures_expiration import (
    lookup_moex_record,
    tickers_refer_to_same_instrument,
)
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

STARTING_CASH_RUB = 1_000_000.0
DEFAULT_ALLOCATION_RUB = 100_000.0
MOEX_FEE_RATE = 0.0004  # 0.04% per side


@dataclass(frozen=True, slots=True)
class PaperPosition:
    ticker: str
    side: str  # long | short
    entry_price: float
    notional_rub: float
    opened_at: str

    def unrealized_pnl_rub(self, current_price: float) -> float:
        if self.entry_price <= 0 or current_price <= 0:
            return 0.0
        sign = 1.0 if self.side == "long" else -1.0
        return ((current_price - self.entry_price) / self.entry_price) * self.notional_rub * sign

    def to_dict(self) -> dict[str, object]:
        return {
            "ticker": self.ticker,
            "side": self.side,
            "entry_price": self.entry_price,
            "notional_rub": self.notional_rub,
            "opened_at": self.opened_at,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> PaperPosition:
        return cls(
            ticker=str(data["ticker"]).upper(),
            side=str(data["side"]).lower(),
            entry_price=float(data["entry_price"]),  # type: ignore[arg-type]
            notional_rub=float(data["notional_rub"]),  # type: ignore[arg-type]
            opened_at=str(data.get("opened_at") or ""),
        )


@dataclass(frozen=True, slots=True)
class PaperAccount:
    user_id: str
    user_name: str
    cash_rub: float = STARTING_CASH_RUB
    realized_pnl_rub: float = 0.0
    trades_closed: int = 0
    wins: int = 0
    positions: tuple[PaperPosition, ...] = ()

    def equity_rub(self, moex_prices: Mapping[str, Mapping[str, float]]) -> float:
        unreal = 0.0
        reserved = 0.0
        for p in self.positions:
            reserved += p.notional_rub
            last = _lookup_price(p.ticker, moex_prices)
            unreal += p.unrealized_pnl_rub(last) if last else 0.0
        return self.cash_rub + reserved + unreal

    def to_dict(self) -> dict[str, object]:
        return {
            "user_id": self.user_id,
            "user_name": self.user_name,
            "cash_rub": round(self.cash_rub, 2),
            "realized_pnl_rub": round(self.realized_pnl_rub, 2),
            "trades_closed": self.trades_closed,
            "wins": self.wins,
            "positions": [p.to_dict() for p in self.positions],
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> PaperAccount:
        raw_pos = data.get("positions") or ()
        return cls(
            user_id=str(data["user_id"]),
            user_name=str(data.get("user_name") or "Трейдер"),
            cash_rub=float(data.get("cash_rub", STARTING_CASH_RUB)),  # type: ignore[arg-type]
            realized_pnl_rub=float(data.get("realized_pnl_rub", 0.0)),  # type: ignore[arg-type]
            trades_closed=int(data.get("trades_closed", 0)),  # type: ignore[arg-type]
            wins=int(data.get("wins", 0)),  # type: ignore[arg-type]
            positions=tuple(PaperPosition.from_dict(x) for x in raw_pos if isinstance(x, dict)),  # type: ignore[union-attr]
        )


def _lookup_price(ticker: str, moex_prices: Mapping[str, Mapping[str, float]]) -> float | None:
    hit = lookup_moex_record(ticker, moex_prices)
    if hit and float(hit[1].get("last") or 0.0) > 0:
        return float(hit[1]["last"])
    return None


def open_paper_position(
    account: PaperAccount,
    *,
    ticker: str,
    side: str,
    moex_prices: Mapping[str, Mapping[str, float]],
    notional_rub: float = DEFAULT_ALLOCATION_RUB,
    now: datetime | None = None,
) -> tuple[PaperAccount, str]:
    t = ticker.upper().strip()
    s = "short" if side.lower() in {"short", "шорт", "sell", "продать"} else "long"
    hit = lookup_moex_record(t, moex_prices)
    if not hit or float(hit[1].get("last") or 0.0) <= 0:
        return account, f"Цена для <code>{html.escape(t)}</code> не найдена в кэше."
    matched_key, rec = hit
    canon = matched_key.split("_")[0].upper()
    px = float(rec["last"])
    if any(p.ticker == canon or tickers_refer_to_same_instrument(p.ticker, canon) for p in account.positions):
        return account, f"Виртуальная позиция по <b>{html.escape(canon)}</b> уже открыта. Сначала <code>/paper close {html.escape(canon)}</code>."
    alloc = max(10_000.0, min(notional_rub, account.cash_rub * 0.99))
    fee = alloc * MOEX_FEE_RATE
    if alloc + fee > account.cash_rub or alloc < 10_000.0:
        return account, "Недостаточно свободного виртуального кэша."
    pos = PaperPosition(
        ticker=canon,
        side=s,
        entry_price=px,
        notional_rub=alloc,
        opened_at=(now or datetime.now(tz=UTC)).isoformat(),
    )
    updated = replace(
        account,
        cash_rub=account.cash_rub - alloc - fee,
        positions=(*account.positions, pos),
    )
    emoji = "🟢" if s == "long" else "🔴"
    return (
        updated,
        f"{emoji} Paper {s.upper()} <b>{html.escape(canon)}</b> от <code>{px:g}</code> на <code>{int(alloc):,} ₽</code> (комиссия {int(fee)} ₽)".replace(",", " "),
    )


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def _fmt_signed_rub(val: float) -> str:
    if abs(val) < 0.5:
        return "0 ₽"
    return f"{val:+,.0f} ₽".replace(",", " ")


def close_paper_position(
    account: PaperAccount,
    *,
    ticker: str,
    moex_prices: Mapping[str, Mapping[str, float]],
) -> tuple[PaperAccount, str]:
    t = ticker.upper().strip()
    target = next((p for p in account.positions if p.ticker == t), None)
    if target is None:
        hit = lookup_moex_record(t, moex_prices)
        if hit:
            canon = hit[0].split("_")[0].upper()
            target = next((p for p in account.positions if p.ticker == canon), None)
    if target is None:
        target = next(
            (p for p in account.positions if tickers_refer_to_same_instrument(p.ticker, t)),
            None,
        )
    if target is None:
        return account, f"Открытая paper-позиция <code>{html.escape(t)}</code> не найдена."
    px = _lookup_price(target.ticker, moex_prices)
    if px is None or px <= 0:
        return account, f"Нет актуальной цены для закрытия <code>{html.escape(target.ticker)}</code>."
    gross = target.unrealized_pnl_rub(px)
    fee = target.notional_rub * MOEX_FEE_RATE
    net = gross - fee
    remaining = tuple(p for p in account.positions if p.ticker != target.ticker)
    updated = replace(
        account,
        cash_rub=account.cash_rub + target.notional_rub + net,
        realized_pnl_rub=account.realized_pnl_rub + net,
        trades_closed=account.trades_closed + 1,
        wins=account.wins + (1 if net > 0 else 0),
        positions=remaining,
    )
    return (
        updated,
        f"Закрыто Paper {target.side.upper()} <b>{html.escape(target.ticker)}</b>: <code>{target.entry_price:g}</code> → <code>{px:g}</code> · P&amp;L <b>{_fmt_signed_rub(net)}</b>",
    )


def apply_paper_command(
    account: PaperAccount,
    args: str,
    *,
    moex_prices: Mapping[str, Mapping[str, float]],
    all_accounts: Mapping[str, PaperAccount] | None = None,
) -> tuple[PaperAccount, str]:
    toks = (args or "").strip().split()
    if not toks:
        return account, format_paper_portfolio_html(account, moex_prices=moex_prices, all_accounts=all_accounts)
    act = toks[0].lower()
    if act in {"reset", "сброс", "очистить"}:
        fresh = PaperAccount(user_id=account.user_id, user_name=account.user_name)
        return fresh, "Виртуальный счёт сброшен до <b>1 000 000 ₽</b>."
    if act in {"long", "short", "лонг", "шорт", "buy", "sell", "купить", "продать"} and len(toks) >= 2:
        amt = DEFAULT_ALLOCATION_RUB
        if len(toks) >= 3:
            try:
                amt = float(toks[2].replace(",", "."))
            except ValueError:
                amt = DEFAULT_ALLOCATION_RUB
        return open_paper_position(account, ticker=toks[1], side=act, moex_prices=moex_prices, notional_rub=amt)
    if act in {"close", "del", "закрыть"} and len(toks) >= 2:
        return close_paper_position(account, ticker=toks[1], moex_prices=moex_prices)
    return (
        account,
        "<b>Paper Trading (вирт. 1 000 000 ₽)</b>\n"
        "• <code>/paper</code> — портфель и рейтинг\n"
        "• <code>/paper long SBER 100000</code>\n"
        "• <code>/paper short GDH7 150000</code>\n"
        "• <code>/paper close SBER</code> · <code>/paper reset</code>",
    )


def format_paper_portfolio_html(
    account: PaperAccount,
    *,
    moex_prices: Mapping[str, Mapping[str, float]],
    all_accounts: Mapping[str, PaperAccount] | None = None,
) -> str:
    eq = account.equity_rub(moex_prices)
    ret_pct = ((eq - STARTING_CASH_RUB) / STARTING_CASH_RUB) * 100.0
    lines = [
        f"<b>🎮 Paper Trading · {html.escape(account.user_name)}</b>",
        f"• Капитал: <b>{eq:,.0f} ₽</b> ({_fmt_pct_2(ret_pct)}) · Свободно: <code>{account.cash_rub:,.0f} ₽</code>".replace(",", " "),
        f"• Реализовано: <code>{_fmt_signed_rub(account.realized_pnl_rub)}</code> · Сделок: {account.trades_closed} (в плюс: {account.wins})",
    ]
    if account.positions:
        lines.append("\n<b>Открытые позиции:</b>")
        for p in account.positions:
            last = _lookup_price(p.ticker, moex_prices)
            pnl = p.unrealized_pnl_rub(last) if last else 0.0
            lines.append(
                f"• <b>{html.escape(p.ticker)}</b> {p.side.upper()} от <code>{p.entry_price:g}</code> → "
                f"<code>{last:g}</code> (<b>{_fmt_signed_rub(pnl)}</b>)"
                if last else f"• <b>{html.escape(p.ticker)}</b> {p.side.upper()} от <code>{p.entry_price:g}</code>"
            )
    else:
        lines.append("\nОткрытых позиций нет. Пример: <code>/paper long SBER 100000</code> или кнопка под сигналом.")

    if all_accounts and len(all_accounts) > 1:
        ranked = sorted(all_accounts.values(), key=lambda a: a.equity_rub(moex_prices), reverse=True)[:5]
        lines.append("\n<b>Рейтинг участников:</b>")
        for idx, a in enumerate(ranked, start=1):
            aeq = a.equity_rub(moex_prices)
            apct = ((aeq - STARTING_CASH_RUB) / STARTING_CASH_RUB) * 100.0
            lines.append(f"{idx}. {html.escape(a.user_name)} — {aeq:,.0f} ₽ ({_fmt_pct_2(apct)})".replace(",", " "))
    return "\n".join(lines)
