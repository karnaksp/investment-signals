"""Pure domain models for manual watchlist, open positions, risk sizing, and risk pings."""

from __future__ import annotations

import html
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.futures_expiration import (
    lookup_moex_record,
    normalize_user_ticker_query,
    tickers_refer_to_same_instrument,
)

if TYPE_CHECKING:
    from collections.abc import Mapping


@dataclass(frozen=True, slots=True)
class ManualPosition:
    ticker: str
    side: str  # "long" | "short"
    entry_price: float
    opened_at: str
    note: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "ticker": self.ticker,
            "side": self.side,
            "entry_price": self.entry_price,
            "opened_at": self.opened_at,
            "note": self.note,
        }

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> ManualPosition:
        return cls(
            ticker=str(data["ticker"]).upper().strip(),
            side=str(data["side"]).lower().strip(),
            entry_price=float(data["entry_price"]),  # type: ignore[arg-type]
            opened_at=str(data.get("opened_at") or ""),
            note=str(data.get("note") or ""),
        )


@dataclass(frozen=True, slots=True)
class TraderProfile:
    watchlist: tuple[str, ...] = ()
    positions: tuple[ManualPosition, ...] = ()
    risk_rub: float | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "watchlist": list(self.watchlist),
            "positions": [p.to_dict() for p in self.positions],
            "risk_rub": self.risk_rub,
        }

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> TraderProfile:
        raw_wl = data.get("watchlist") or ()
        raw_pos = data.get("positions") or ()
        raw_risk = data.get("risk_rub")
        return cls(
            watchlist=tuple(str(x).upper().strip() for x in raw_wl if str(x).strip()),  # type: ignore[union-attr]
            positions=tuple(ManualPosition.from_dict(p) for p in raw_pos if isinstance(p, dict)),  # type: ignore[union-attr]
            risk_rub=float(raw_risk) if raw_risk is not None else None,  # type: ignore[arg-type]
        )


def _match_ticker(profile_ticker: str, signal_ticker: str) -> bool:
    pt = profile_ticker.upper().strip()
    st = signal_ticker.upper().strip()
    if not pt or not st:
        return False
    if pt == st:
        return True
    if st.startswith(pt + "_"):
        return True
    return tickers_refer_to_same_instrument(pt, st)


def match_trader_context_badge(
    profile: TraderProfile,
    *,
    ticker: str,
    signal_direction: str = "",
) -> str:
    """Return a concise Russian badge when signal hits user's watchlist or open position."""
    badges: list[str] = []
    d_norm = (signal_direction or "").lower().strip()
    sig_side = (
        "long"
        if d_norm in {"long", "up", "buy", "bull", "bullish", "вверх", "sweep_low", "bear_trap"}
        or d_norm.endswith(("_long", "sweep_low", "bear_trap"))
        else (
            "short"
            if d_norm in {"short", "down", "sell", "bear", "bearish", "вниз", "sweep_high", "bull_trap"}
            or d_norm.endswith(("_short", "sweep_high", "bull_trap"))
            else ""
        )
    )
    for pos in profile.positions:
        if _match_ticker(pos.ticker, ticker):
            if sig_side and sig_side != pos.side:
                badges.append(
                    f"⚠️ ПРОТИВ ПОЗИЦИИ {pos.side.upper()} {html.escape(pos.ticker)} от {pos.entry_price:g}"
                )
            else:
                badges.append(
                    f"📌 Позиция {pos.side.upper()} {html.escape(pos.ticker)} от {pos.entry_price:g}"
                )
            break
    if not badges and any(_match_ticker(w, ticker) for w in profile.watchlist):
        badges.append("★ В избранном")
    return " · ".join(badges)


_EQUITY_RENAME_ALIASES: dict[str, str] = {
    "YNDX": "YDEX",
    "TCSG": "T",
    "FIVE": "X5",
    "HHRU": "HEAD",
}


def apply_watch_command(profile: TraderProfile, args: str) -> tuple[TraderProfile, str]:
    tokens = [t.upper().strip() for t in (args or "").split() if t.strip()]
    if not tokens:
        if not profile.watchlist:
            return profile, "<b>Избранное пусто.</b>\nДобавь: <code>/watch SBER PLZL GD BR NG</code>"
        return profile, "<b>Избранное (/watch):</b> " + ", ".join(f"<code>{html.escape(t)}</code>" for t in profile.watchlist)
    if tokens[0] in {"CLEAR", "ОЧИСТИТЬ", "RESET"}:
        return replace(profile, watchlist=()), "Избранное очищено."
    deduped: list[str] = []
    for raw_tok in tokens:
        norm = normalize_user_ticker_query(raw_tok)
        tok = _EQUITY_RENAME_ALIASES.get(norm, norm)
        if any(existing == tok or tickers_refer_to_same_instrument(existing, tok) for existing in deduped):
            continue
        deduped.append(tok)
    cleaned = tuple(deduped)[:30]
    return (
        replace(profile, watchlist=cleaned),
        "<b>Избранное обновлено:</b> " + ", ".join(f"<code>{html.escape(t)}</code>" for t in cleaned),
    )


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def format_watchlist_live_html(
    profile: TraderProfile,
    moex_prices: Mapping[str, Mapping[str, float]],
    moex_levels: Mapping[str, Mapping[str, float]],
) -> str:
    """Rich live /watch board with price, %, 5m impulse, and PDH/PDL breakout badges."""
    if not profile.watchlist:
        return "<b>Избранное пусто.</b>\nДобавь: <code>/watch SBER PLZL GD BR NG</code>"
    lines = [f"<b>★ Избранное ({len(profile.watchlist)})</b>"]
    for t in profile.watchlist:
        tu = t.upper().strip()
        hit = lookup_moex_record(tu, moex_prices)
        matched_key, p_rec = hit or ("", None)
        if not p_rec or float(p_rec.get("last") or 0.0) <= 0:
            lines.append(f"• <b>{html.escape(tu)}</b> — <i>ожидание котировки</i>")
            continue
        last = float(p_rec["last"])
        chg = float(p_rec.get("change_pct") or 0.0)
        chg5 = float(p_rec.get("change_5m_pct") or 0.0)
        dot = "🟢" if chg >= 0.05 else ("🔴" if chg <= -0.05 else "⚪")
        m5 = f" · 5м {_fmt_pct_2(chg5)}" if abs(chg5) >= 0.05 else ""
        lvl = moex_levels.get(matched_key) or ((lookup_moex_record(tu, moex_levels) or ("", {}))[1])
        tag = ""
        pdh = float(lvl.get("pdh") or 0.0)
        pdl = float(lvl.get("pdl") or 0.0)
        if pdh > 0 and last > pdh:
            tag = " [выше PDH]"
        elif pdl > 0 and last < pdl:
            tag = " [ниже PDL]"
        lines.append(f"{dot} <b>{html.escape(tu)}</b>: <code>{last:g}</code> (<b>{_fmt_pct_2(chg)}</b>{m5}){tag}")
    lines.append("\n<i>Изменить: <code>/watch SBER GD NG</code> · Очистить: <code>/watch clear</code></i>")
    return "\n".join(lines)


def apply_risk_command(profile: TraderProfile, args: str) -> tuple[TraderProfile, str]:
    raw = (args or "").strip().replace(" ", "").replace("₽", "")
    if not raw:
        if profile.risk_rub is None:
            return profile, "<b>Риск на сделку не задан.</b>\nПример: <code>/risk 10000</code>"
        return profile, f"<b>Текущий риск на сделку:</b> <code>{round(profile.risk_rub):,}</code> ₽".replace(",", " ")
    if raw.lower() in {"clear", "off", "0"}:
        return replace(profile, risk_rub=None), "Расчёт лота под риск отключён (показывается только R:R)."
    try:
        val = float(raw)
    except ValueError:
        return profile, "Некорректная сумма. Пример: <code>/risk 10000</code>"
    if val <= 0 or val > 100_000_000:
        return profile, "Сумма риска должна быть от 1 до 100 000 000 ₽."
    return (
        replace(profile, risk_rub=val),
        f"<b>Риск на сделку установлен:</b> <code>{round(val):,}</code> ₽".replace(",", " "),
    )


def _lookup_price(ticker: str, moex_prices: Mapping[str, Mapping[str, float]]) -> float | None:
    hit = lookup_moex_record(ticker, moex_prices)
    if hit and float(hit[1].get("last") or 0.0) > 0:
        return float(hit[1]["last"])
    return None


def apply_pos_command(
    profile: TraderProfile,
    args: str,
    *,
    moex_prices: Mapping[str, Mapping[str, float]] | None = None,
    now: datetime | None = None,
) -> tuple[TraderProfile, str]:
    tokens = [t.strip() for t in (args or "").split() if t.strip()]
    prices = moex_prices or {}
    if not tokens:
        if not profile.positions:
            return (
                profile,
                "<b>Открытых позиций нет.</b>\n"
                "Добавить: <code>/pos long SBER 270</code> или <code>/pos short NGF7 3.72</code>\n"
                "Закрыть: <code>/pos close SBER</code>",
            )
        lines = ["<b>Открытые позиции</b>"]
        for p in profile.positions:
            last = _lookup_price(p.ticker, prices)
            if last is not None and p.entry_price > 0:
                pnl_pct = ((last - p.entry_price) / p.entry_price) * 100.0 * (1.0 if p.side == "long" else -1.0)
                lines.append(
                    f"• <b>{html.escape(p.ticker)}</b> {p.side.upper()} от <code>{p.entry_price:g}</code> → "
                    f"<code>{last:g}</code> (<b>{_fmt_pct_2(pnl_pct)}</b>)"
                )
            else:
                lines.append(f"• <b>{html.escape(p.ticker)}</b> {p.side.upper()} от <code>{p.entry_price:g}</code>")
        return profile, "\n".join(lines)

    action = tokens[0].lower()
    if action in {"close", "del", "rm", "закрыть"} and len(tokens) >= 2:
        target = tokens[1].upper()
        matched_pos = next((p for p in profile.positions if p.ticker == target), None)
        if matched_pos is None:
            hit = lookup_moex_record(target, prices)
            if hit:
                canon = hit[0].split("_")[0].upper()
                matched_pos = next((p for p in profile.positions if p.ticker == canon), None)
        if matched_pos is None:
            matched_pos = next(
                (p for p in profile.positions if tickers_refer_to_same_instrument(p.ticker, target)),
                None,
            )
        if matched_pos is None:
            return profile, f"Позиция <code>{html.escape(target)}</code> не найдена."
        remaining = tuple(p for p in profile.positions if p.ticker != matched_pos.ticker)
        return replace(profile, positions=remaining), f"Позиция <code>{html.escape(matched_pos.ticker)}</code> закрыта."

    if action in {"clear", "очистить"}:
        return replace(profile, positions=()), "Все позиции очищены."

    if action in {"long", "short", "лонг", "шорт", "buy", "sell", "купить", "продать"} and len(tokens) >= 3:
        side = "long" if action in {"long", "лонг", "buy", "купить"} else "short"
        raw_ticker = tokens[1].upper()
        hit = lookup_moex_record(raw_ticker, prices)
        ticker = hit[0].split("_")[0].upper() if hit else raw_ticker
        try:
            entry = float(tokens[2].replace(",", "."))
        except ValueError:
            return profile, "Некорректная цена входа. Пример: <code>/pos long SBER 300.5</code>"
        if entry <= 0:
            return profile, "Цена входа должна быть положительной."
        note = " ".join(tokens[3:])[:80]
        ts = (now or datetime.now(tz=UTC)).isoformat()
        others = [
            p for p in profile.positions
            if not (p.ticker == ticker or tickers_refer_to_same_instrument(p.ticker, ticker))
        ]
        updated = (*others, ManualPosition(ticker=ticker, side=side, entry_price=entry, opened_at=ts, note=note))[:25]
        return (
            replace(profile, positions=updated),
            f"Сохранено: <b>{html.escape(ticker)}</b> {side.upper()} от <code>{entry:g}</code>.",
        )

    return (
        profile,
        "Использование:\n"
        "• <code>/pos</code> — список и P&amp;L\n"
        "• <code>/pos long TICKER PRICE</code>\n"
        "• <code>/pos short TICKER PRICE</code>\n"
        "• <code>/pos close TICKER</code>",
    )


def format_portfolio_context_for_copilot(
    profile: TraderProfile,
    *,
    moex_prices: Mapping[str, Mapping[str, float]] | None = None,
) -> str:
    """Compact context block injected into /desk Gemini queries."""
    parts: list[str] = []
    prices = moex_prices or {}
    if profile.watchlist:
        parts.append("Избранные тикеры трейдера: " + ", ".join(profile.watchlist))
    if profile.risk_rub is not None:
        parts.append(f"Лимит риска на сделку: {round(profile.risk_rub)} ₽")
    if profile.positions:
        pos_bits = []
        for p in profile.positions:
            last = _lookup_price(p.ticker, prices)
            if last is not None and p.entry_price > 0:
                pnl = ((last - p.entry_price) / p.entry_price) * 100.0 * (1.0 if p.side == "long" else -1.0)
                pos_bits.append(f"{p.ticker} {p.side.upper()} от {p.entry_price:g} (текущая {last:g}, PnL {_fmt_pct_2(pnl)})")
            else:
                pos_bits.append(f"{p.ticker} {p.side.upper()} от {p.entry_price:g}")
        parts.append("Открытые позиции трейдера: " + "; ".join(pos_bits))
    return "\n".join(parts)


def format_profile_setup_html(
    profile: TraderProfile,
    *,
    bot_username: str = "",
) -> str:
    """Zero-token onboarding guide for personalizing watchlist, risk limit, and broker link."""
    safe_bot = html.escape((bot_username or "ost_ap_bot").lstrip("@"))
    wl_text = (
        ", ".join(f"<code>{html.escape(t)}</code>" for t in profile.watchlist[:8])
        if profile.watchlist
        else "<i>не задано</i>"
    )
    risk_text = (
        f"<code>{round(profile.risk_rub):,}</code> ₽".replace(",", " ")
        if profile.risk_rub is not None
        else "<i>не задан</i>"
    )
    return "\n".join(
        [
            "<b>⚙️ Настройка профиля трейдера</b>",
            f"• <b>Избранное:</b> {wl_text}",
            f"• <b>Риск на сделку:</b> {risk_text}",
            "",
            "<b>Быстрый старт (0 LLM-токенов):</b>",
            "• <code>/watch GDH7 CRH7 MXH7 SiH7</code> — пометить любимые тикеры",
            "• <code>/risk 10000</code> — расчёт лота под ваш риск в рублях",
            f"• <code>/connect</code> — Read-Only портфель (<b>только в ЛС</b> @{safe_bot})",
        ]
    )
