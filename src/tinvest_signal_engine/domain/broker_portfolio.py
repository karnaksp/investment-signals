"""Pure domain models, Read-Only guard, diff engine, and formatters for T-Invest portfolio mirroring."""

from __future__ import annotations

import html
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from tinvest_signal_engine.domain.number_format import signed_float
from tinvest_signal_engine.domain.text_utils import truncate_text_ellipsis
from tinvest_signal_engine.domain.trader_profile import ManualPosition, TraderProfile

if TYPE_CHECKING:
    from collections.abc import Sequence

_MSK = ZoneInfo("Europe/Moscow")
_DUST_EPS = 1e-6


def _fmt_rub(value: float) -> str:
    return f"{value:,.2f} ₽".replace(",", " ")


def _fmt_rub_signed(value: float) -> str:
    sign = "+" if value > 0 else ""
    return f"{sign}{value:,.2f} ₽".replace(",", " ")


def _fmt_qty(value: float) -> str:
    if abs(value - round(value)) < 1e-6:
        return f"{round(value):,}".replace(",", " ")
    return f"{value:.4f}".rstrip("0").rstrip(".")


def _fmt_price(value: float) -> str:
    ap = abs(value)
    if ap >= 10:
        return f"{value:,.2f}".replace(",", " ")
    return f"{value:.4f}".rstrip("0").rstrip(".") or "0"


def _mask_account_id(account_id: str) -> str:
    clean = (account_id or "").strip()
    if len(clean) <= 4:
        return "***"
    return f"{clean[:4]}***"


@dataclass(frozen=True, slots=True)
class BrokerAccountInfo:
    """Metadata for one accessible T-Invest brokerage account."""

    account_id: str
    name: str
    account_type: str
    status: str
    access_level: str

    def to_dict(self) -> dict[str, str]:
        return {
            "account_id": self.account_id,
            "name": self.name,
            "account_type": self.account_type,
            "status": self.status,
            "access_level": self.access_level,
        }

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> BrokerAccountInfo:
        return cls(
            account_id=str(data.get("account_id") or ""),
            name=str(data.get("name") or ""),
            account_type=str(data.get("account_type") or ""),
            status=str(data.get("status") or ""),
            access_level=str(data.get("access_level") or ""),
        )


@dataclass(frozen=True, slots=True)
class BrokerPosition:
    """Single normalized position mirrored from T-Invest API."""

    account_id: str
    account_name: str
    figi: str
    instrument_uid: str
    ticker: str
    name: str
    instrument_type: str  # share | bond | futures | etf | currency | other
    side: str  # long | short
    quantity: float
    average_price: float
    current_price: float
    expected_yield_rub: float
    pnl_pct: float
    market_value_rub: float
    currency: str = "rub"

    def to_dict(self) -> dict[str, object]:
        return {
            "account_id": self.account_id,
            "account_name": self.account_name,
            "figi": self.figi,
            "instrument_uid": self.instrument_uid,
            "ticker": self.ticker,
            "name": self.name,
            "instrument_type": self.instrument_type,
            "side": self.side,
            "quantity": self.quantity,
            "average_price": self.average_price,
            "current_price": self.current_price,
            "expected_yield_rub": self.expected_yield_rub,
            "pnl_pct": self.pnl_pct,
            "market_value_rub": self.market_value_rub,
            "currency": self.currency,
        }

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> BrokerPosition:
        return cls(
            account_id=str(data.get("account_id") or ""),
            account_name=str(data.get("account_name") or ""),
            figi=str(data.get("figi") or ""),
            instrument_uid=str(data.get("instrument_uid") or ""),
            ticker=str(data.get("ticker") or "").upper().strip(),
            name=str(data.get("name") or ""),
            instrument_type=str(data.get("instrument_type") or "other"),
            side=str(data.get("side") or "long").lower(),
            quantity=float(data.get("quantity") or 0.0),  # type: ignore[arg-type]
            average_price=float(data.get("average_price") or 0.0),  # type: ignore[arg-type]
            current_price=float(data.get("current_price") or 0.0),  # type: ignore[arg-type]
            expected_yield_rub=float(data.get("expected_yield_rub") or 0.0),  # type: ignore[arg-type]
            pnl_pct=float(data.get("pnl_pct") or 0.0),  # type: ignore[arg-type]
            market_value_rub=float(data.get("market_value_rub") or 0.0),  # type: ignore[arg-type]
            currency=str(data.get("currency") or "rub").lower(),
        )


@dataclass(frozen=True, slots=True)
class BrokerPortfolioSnapshot:
    """Complete live mirrored portfolio snapshot for a single Telegram user."""

    user_id: str
    accounts: tuple[BrokerAccountInfo, ...]
    positions: tuple[BrokerPosition, ...]
    total_value_rub: float
    cash_rub: float
    expected_yield_rub: float
    synced_at: str
    stream_status: str = "LIVE"  # LIVE | SYNCING | POLLING | REVOKED | ERROR
    last_error: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "user_id": self.user_id,
            "accounts": [a.to_dict() for a in self.accounts],
            "positions": [p.to_dict() for p in self.positions],
            "total_value_rub": self.total_value_rub,
            "cash_rub": self.cash_rub,
            "expected_yield_rub": self.expected_yield_rub,
            "synced_at": self.synced_at,
            "stream_status": self.stream_status,
            "last_error": self.last_error,
        }

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> BrokerPortfolioSnapshot:
        raw_accs = data.get("accounts")
        raw_pos = data.get("positions")
        return cls(
            user_id=str(data.get("user_id") or ""),
            accounts=tuple(
                BrokerAccountInfo.from_dict(x)
                for x in (raw_accs if isinstance(raw_accs, list) else [])
                if isinstance(x, dict)
            ),
            positions=tuple(
                BrokerPosition.from_dict(x)
                for x in (raw_pos if isinstance(raw_pos, list) else [])
                if isinstance(x, dict)
            ),
            total_value_rub=float(data.get("total_value_rub") or 0.0),  # type: ignore[arg-type]
            cash_rub=float(data.get("cash_rub") or 0.0),  # type: ignore[arg-type]
            expected_yield_rub=float(data.get("expected_yield_rub") or 0.0),  # type: ignore[arg-type]
            synced_at=str(data.get("synced_at") or ""),
            stream_status=str(data.get("stream_status") or "LIVE"),
            last_error=str(data.get("last_error") or ""),
        )


@dataclass(frozen=True, slots=True)
class PortfolioPositionChange:
    """Detected real-time change in a user's mirrored brokerage position."""

    kind: str  # OPENED | INCREASED | REDUCED | CLOSED
    ticker: str
    name: str
    side: str
    prev_qty: float
    new_qty: float
    delta_qty: float
    price: float
    realized_pnl_pct: float | None = None
    account_name: str = ""
    entry_price: float | None = None


def validate_read_only_accounts(
    accounts: Sequence[BrokerAccountInfo],
) -> tuple[bool, str]:
    """Strictly allow only Read-Only T-Invest tokens; reject Full Access or empty sets."""
    open_accounts = [
        a
        for a in accounts
        if a.status == "ACCOUNT_STATUS_OPEN"
        and a.access_level != "ACCOUNT_ACCESS_LEVEL_NO_ACCESS"
    ]
    if not open_accounts:
        return (
            False,
            "По этому токену не найдено открытых счетов Т-Инвестиций. "
            "Проверьте, что при создании ключа выбран нужный счёт.",
        )

    for acc in accounts:
        lvl = (acc.access_level or "").strip().upper()
        if lvl == "ACCOUNT_ACCESS_LEVEL_NO_ACCESS":
            continue
        if lvl != "ACCOUNT_ACCESS_LEVEL_READ_ONLY":
            return (
                False,
                "Токен отклонён ради вашей безопасности: у него есть права на торговлю "
                "(или неограниченный доступ). Выпустите новый токен строго с уровнем "
                "«Только чтение» (Read-Only) и отправьте его сюда.",
            )
    return (True, "OK")


def _aggregate_positions(
    positions: Sequence[BrokerPosition],
) -> dict[tuple[str, str], BrokerPosition]:
    agg: dict[tuple[str, str], BrokerPosition] = {}
    for pos in positions:
        if pos.instrument_type == "currency":
            continue
        key_sym = pos.ticker or pos.figi
        if not key_sym:
            continue
        key = (key_sym.upper(), pos.side.lower())
        cur = agg.get(key)
        if cur is None:
            agg[key] = pos
            continue
        total_qty = cur.quantity + pos.quantity
        avg_px = (
            ((cur.average_price * cur.quantity) + (pos.average_price * pos.quantity)) / total_qty
            if total_qty > _DUST_EPS
            else pos.average_price
        )
        agg[key] = replace(
            cur,
            quantity=total_qty,
            average_price=avg_px,
            current_price=pos.current_price or cur.current_price,
            expected_yield_rub=cur.expected_yield_rub + pos.expected_yield_rub,
            market_value_rub=cur.market_value_rub + pos.market_value_rub,
        )
    return agg


def diff_broker_portfolios(
    previous: BrokerPortfolioSnapshot | None,
    current: BrokerPortfolioSnapshot,
) -> tuple[PortfolioPositionChange, ...]:
    """Compare two portfolio snapshots and return OPENED/INCREASED/REDUCED/CLOSED diffs."""
    if previous is None:
        return ()
    prev_map = _aggregate_positions(previous.positions)
    curr_map = _aggregate_positions(current.positions)
    changes: list[PortfolioPositionChange] = []

    for key, curr in curr_map.items():
        prev = prev_map.get(key)
        if prev is None:
            if curr.quantity > _DUST_EPS:
                changes.append(
                    PortfolioPositionChange(
                        kind="OPENED",
                        ticker=curr.ticker or curr.figi,
                        name=curr.name,
                        side=curr.side,
                        prev_qty=0.0,
                        new_qty=curr.quantity,
                        delta_qty=curr.quantity,
                        price=curr.average_price or curr.current_price,
                        account_name=curr.account_name,
                    )
                )
            continue
        delta = curr.quantity - prev.quantity
        if delta > _DUST_EPS:
            changes.append(
                PortfolioPositionChange(
                    kind="INCREASED",
                    ticker=curr.ticker or curr.figi,
                    name=curr.name,
                    side=curr.side,
                    prev_qty=prev.quantity,
                    new_qty=curr.quantity,
                    delta_qty=delta,
                    price=curr.current_price or curr.average_price,
                    account_name=curr.account_name,
                )
            )
        elif delta < -_DUST_EPS:
            changes.append(
                PortfolioPositionChange(
                    kind="REDUCED",
                    ticker=curr.ticker or curr.figi,
                    name=curr.name,
                    side=curr.side,
                    prev_qty=prev.quantity,
                    new_qty=curr.quantity,
                    delta_qty=delta,
                    price=curr.current_price or curr.average_price,
                    realized_pnl_pct=curr.pnl_pct,
                    account_name=curr.account_name,
                    entry_price=prev.average_price or None,
                )
            )

    for key, prev in prev_map.items():
        if key not in curr_map and prev.quantity > _DUST_EPS:
            changes.append(
                PortfolioPositionChange(
                    kind="CLOSED",
                    ticker=prev.ticker or prev.figi,
                    name=prev.name,
                    side=prev.side,
                    prev_qty=prev.quantity,
                    new_qty=0.0,
                    delta_qty=-prev.quantity,
                    price=prev.current_price or prev.average_price,
                    realized_pnl_pct=prev.pnl_pct,
                    account_name=prev.account_name,
                    entry_price=prev.average_price or None,
                )
            )

    return tuple(changes)


def broker_snapshot_to_trader_profile(
    snapshot: BrokerPortfolioSnapshot,
    existing_profile: TraderProfile | None = None,
) -> TraderProfile:
    """Mirror live T-Invest positions into TraderProfile for /stress, /check, /digest, /levels."""
    base = existing_profile or TraderProfile()
    manual_positions: list[ManualPosition] = []
    held_tickers: list[str] = []
    for pos in snapshot.positions:
        if pos.instrument_type == "currency" or pos.quantity <= _DUST_EPS:
            continue
        tkr = (pos.ticker or pos.figi).upper().strip()
        if not tkr:
            continue
        held_tickers.append(tkr)
        manual_positions.append(
            ManualPosition(
                ticker=tkr,
                side=pos.side,
                entry_price=pos.average_price or pos.current_price,
                opened_at=snapshot.synced_at,
                note=f"T-Invest ({_fmt_qty(pos.quantity)} шт.)",
            )
        )
    merged_watch = base.watchlist or tuple(dict.fromkeys(held_tickers))[:30]
    return TraderProfile(
        watchlist=merged_watch,
        positions=tuple(manual_positions)[:30],
        risk_rub=base.risk_rub,
    )


def _format_sync_msk(raw_ts: str) -> str:
    raw = (raw_ts or "").strip()
    if not raw:
        return "только что"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return raw[:19]
    dt_utc = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
    return dt_utc.astimezone(_MSK).strftime("%d.%m %H:%M:%S МСК")


def format_connect_guide_html(bot_username: str = "ost_ap_bot") -> str:
    """Short Russian onboarding guide explaining safe Read-Only T-Invest connection."""
    safe_bot = html.escape((bot_username or "ost_ap_bot").lstrip("@"))
    return (
        "<b>🔗 Подключение портфеля Т-Инвестиций (Read-Only)</b>\n"
        "Бот зеркалирует ваш реальный портфель в реальном времени через "
        "<code>PositionsStream</code> — без прав на сделки и вывод средств.\n\n"
        "<b>Как выпустить безопасный ключ:</b>\n"
        "1. Откройте Т-Инвестиции → Настройки → <b>Токены T-Invest API</b>.\n"
        "2. Нажмите <b>Создать токен</b>.\n"
        "3. Выберите уровень доступа строго <b>«Только чтение» (Read-Only)</b> "
        "и отметьте нужные счета.\n"
        "4. Скопируйте токен и отправьте <b>только в личку</b> "
        f"@{safe_bot}:\n"
        "   <code>/connect t.ВАШ_ТОКЕН</code>\n\n"
        "<b>Защита:</b>\n"
        "• Токены с правами торговли (Full Access) автоматически отклоняются.\n"
        "• Сообщение с токеном сразу удаляется из чата.\n"
        "• В хранилище ключ шифруется с привязкой к вашему user_id.\n"
        "• Суммы и лоты видны только вам в личке; в группе они скрыты.\n"
        "• Отключение в любой момент: <code>/disconnect</code>."
    )


def format_connect_success_html(snapshot: BrokerPortfolioSnapshot) -> str:
    """Format confirmation message after validating a Read-Only token and initial sync."""
    acc_lines = [
        f"• <code>{_mask_account_id(a.account_id)}</code> — {html.escape(a.name or 'Брокерский счёт')} (Read-Only)"
        for a in snapshot.accounts
    ]
    non_cash = [p for p in snapshot.positions if p.instrument_type != "currency"]
    lines = [
        "<b>✅ Портфель Т-Инвестиций подключён</b>",
        "Права проверены: строго <b>Read-Only</b> (торговля невозможна).",
        f"Стриминг изменений: <b>{html.escape(snapshot.stream_status)}</b> (PositionsStream)",
        "",
        "<b>Счета:</b>",
        *acc_lines,
        "",
        f"• <b>Позиций:</b> <code>{len(non_cash)}</code>",
        f"• <b>Оценка портфеля:</b> <code>{_fmt_rub(snapshot.total_value_rub)}</code>",
        "",
        "Команды: <code>/portfolio</code> — живой срез, <code>/stress</code> — стресс-тест, "
        "<code>/ask</code> — разбор вашего портфеля, <code>/disconnect</code> — удалить ключ и данные.",
    ]
    return "\n".join(lines)


def format_broker_portfolio_html(
    snapshot: BrokerPortfolioSnapshot,
    *,
    is_private_chat: bool,
    bot_username: str = "ost_ap_bot",
) -> str:
    """Render mirrored T-Invest portfolio with strict privacy masking in public groups."""
    safe_bot = html.escape((bot_username or "ost_ap_bot").lstrip("@"))
    if not is_private_chat:
        non_cash = [p for p in snapshot.positions if p.instrument_type != "currency"]
        return (
            "<b>💼 Портфель Т-Инвестиций подключён</b>\n"
            f"• Позиций в зеркале: <code>{len(non_cash)}</code> · "
            f"статус: <b>{html.escape(snapshot.stream_status)}</b>\n"
            "• Ради приватности суммы, лоты и P&amp;L не публикуются в общем чате.\n"
            f"• Откройте личку @{safe_bot} и отправьте <code>/portfolio</code>."
        )

    status_badge = {
        "LIVE": "LIVE (PositionsStream)",
        "SYNCING": "Синхронизация...",
        "POLLING": "Опрос API",
        "REVOKED": "Ключ отозван / ошибка доступа",
        "ERROR": "Временная ошибка связи",
    }.get(snapshot.stream_status, snapshot.stream_status)

    lines = [
        "<b>💼 Портфель Т-Инвестиций</b>",
        f"<i>{html.escape(status_badge)} · обновлено {_format_sync_msk(snapshot.synced_at)}</i>",
        f"• <b>Всего:</b> <code>{_fmt_rub(snapshot.total_value_rub)}</code>",
        f"• <b>Свободные деньги:</b> <code>{_fmt_rub(snapshot.cash_rub)}</code>",
        f"• <b>Ожидаемый P&amp;L:</b> <code>{_fmt_rub_signed(snapshot.expected_yield_rub)}</code>",
    ]
    if snapshot.accounts:
        acc_names = ", ".join(
            f"{_mask_account_id(a.account_id)} ({html.escape(a.name or 'счёт')})"
            for a in snapshot.accounts
        )
        lines.append(f"• <b>Счета (Read-Only):</b> {acc_names}")

    non_cash = [p for p in snapshot.positions if p.instrument_type != "currency"]
    if not non_cash:
        lines.append("\nОткрытых позиций по бумагам сейчас нет.")
    else:
        lines.append("\n<b>Позиции:</b>")
        ordered = sorted(non_cash, key=lambda p: abs(p.market_value_rub), reverse=True)
        for pos in ordered[:25]:
            side_lbl = "LONG" if pos.side == "long" else "SHORT"
            tkr = html.escape(pos.ticker or pos.figi)
            sign = "+" if pos.pnl_pct > 0 else ""
            lines.append(
                f"• <b>{tkr}</b> {side_lbl} <code>{_fmt_qty(pos.quantity)}</code> шт. · "
                f"{_fmt_price(pos.average_price)} → {_fmt_price(pos.current_price)} "
                f"(<code>{sign}{pos.pnl_pct:.2f}%</code> / {_fmt_rub_signed(pos.expected_yield_rub)})"
            )
        if len(ordered) > 25:
            lines.append(f"<i>…ещё {len(ordered) - 25} позиций</i>")

    if snapshot.last_error:
        lines.append(f"\n<i>Примечание: {html.escape(truncate_text_ellipsis(snapshot.last_error, 180))}</i>")
    lines.append("\n<i>Спросить деск: <code>/ask что с моим портфелем?</code> · Отключить: <code>/disconnect</code></i>")
    return "\n".join(lines)


def format_broker_portfolio_for_copilot(
    snapshot: BrokerPortfolioSnapshot,
    *,
    include_amounts: bool,
) -> str:
    """Format live T-Invest snapshot for /ask context (masking amounts outside DM)."""
    non_cash = [p for p in snapshot.positions if p.instrument_type != "currency"]
    header = (
        f"Подключён реальный портфель Т-Инвестиций (Read-Only, статус {snapshot.stream_status}, "
        f"обновлён {_format_sync_msk(snapshot.synced_at)})."
    )
    if not non_cash:
        if include_amounts:
            return (
                f"{header}\nОценка портфеля: {_fmt_rub(snapshot.total_value_rub)}, "
                f"деньги: {_fmt_rub(snapshot.cash_rub)}. Открытых позиций по бумагам нет."
            )
        return f"{header}\nОткрытых позиций по бумагам нет."

    if include_amounts:
        lines = [
            header,
            f"Оценка: {_fmt_rub(snapshot.total_value_rub)} | Свободно: {_fmt_rub(snapshot.cash_rub)} | "
            f"P&L: {_fmt_rub_signed(snapshot.expected_yield_rub)}",
            "Позиции:",
        ]
        lines.extend(
            f"  • {pos.ticker or pos.figi} ({pos.side.upper()}): {_fmt_qty(pos.quantity)} шт., "
            f"ср. {_fmt_price(pos.average_price)} → тек. {_fmt_price(pos.current_price)}, "
            f"стоимость {_fmt_rub(pos.market_value_rub)}, P&L {signed_float(pos.pnl_pct, 2)}% ({_fmt_rub_signed(pos.expected_yield_rub)})"
            for pos in sorted(non_cash, key=lambda p: abs(p.market_value_rub), reverse=True)[:20]
        )
        return "\n".join(lines)

    # Public group chat: tickers, directions, and % P&L only (zero ruble totals/quantities)
    lines = [
        f"{header} (публичный чат: суммы и лоты скрыты, детали доступны в личке).",
        "Позиции по тикерам:",
    ]
    for pos in non_cash[:20]:
        lines.append(f"  • {pos.ticker or pos.figi} ({pos.side.upper()}): {signed_float(pos.pnl_pct, 2)}%")
    return "\n".join(lines)


def format_position_change_dm_html(change: PortfolioPositionChange) -> str:
    """Concise real-time DM push emitted when PositionsStream detects a trade/change."""
    action_ru = {
        "OPENED": "Открыта позиция",
        "INCREASED": "Позиция увеличена",
        "REDUCED": "Позиция сокращена",
        "CLOSED": "Позиция закрыта",
    }.get(change.kind, "Изменение позиции")
    side_ru = "LONG" if change.side == "long" else "SHORT"
    tkr = html.escape(change.ticker)
    acc = f" · {html.escape(change.account_name)}" if change.account_name else ""
    qty_line = (
        f"<code>{_fmt_qty(change.prev_qty)}</code> → <code>{_fmt_qty(change.new_qty)}</code> шт."
        if change.kind != "OPENED"
        else f"<code>{_fmt_qty(change.new_qty)}</code> шт."
    )
    pnl_part = ""
    if change.realized_pnl_pct is not None and change.kind in {"REDUCED", "CLOSED"}:
        pnl_part = f"\n• <b>Результат:</b> <code>{signed_float(change.realized_pnl_pct, 2)}%</code>"
    return (
        f"<b>📌 Т-Инвестиции · {action_ru}</b>\n"
        f"• <b>{tkr}</b> ({side_ru}){acc}\n"
        f"• <b>Объём:</b> {qty_line} по ~<code>{_fmt_price(change.price)}</code>"
        f"{pnl_part}\n"
        "<i>Срез портфеля обновлён: <code>/portfolio</code></i>"
    )
