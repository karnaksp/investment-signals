"""Zero-token Russian HTML formatters for instant Telegram commands."""

from __future__ import annotations

import html
from typing import Sequence

from tinvest_signal_engine.domain.llm_budget import LlmBudgetSnapshot
from tinvest_signal_engine.domain.market_regime import (
    CalendarEvent,
    GlobalQuote,
    MarketRegimeSnapshot,
    format_market_compass_html,
)


ZERO_TOKEN_COMMANDS: frozenset[str] = frozenset(
    {"/market", "/metals", "/rub", "/levels", "/calendar", "/watch", "/pos", "/risk", "/shadow", "/health"}
)

BOT_MENU_COMMANDS: tuple[tuple[str, str], ...] = (
    ("market", "Компас рынка MOEX, глобальный фон и режим"),
    ("metals", "Паритет сырья и металлов: Global vs MOEX"),
    ("rub", "Валютный контур, рубль и календарь ЦБ"),
    ("levels", "Ключевые уровни PDH/PDL и текущие цены"),
    ("calendar", "Календарь MOEX и макро РФ на 7 дней"),
    ("watch", "Избранные тикеры (/watch SBER GD NG)"),
    ("pos", "Открытые позиции и P&L (/pos long SBER 270)"),
    ("risk", "Риск на сделку в рублях (/risk 5000)"),
    ("shadow", "Shadow Lab: статистика новых детекторов РФ"),
    ("health", "Состояние системы, лент и бюджета LLM"),
    ("ask", "Задать вопрос по рынку: /ask ваш вопрос"),
    ("desk", "Разобрать инструмент или торговую ситуацию"),
    ("trader", "Запрос к аналитическому трейдинг-деску"),
    ("help", "Справка и примеры команд"),
)


def build_bot_menu_commands_payload() -> list[dict[str, str]]:
    """Build Telegram Bot API setMyCommands payload."""
    return [{"command": cmd, "description": desc} for cmd, desc in BOT_MENU_COMMANDS]


def parse_zero_token_command(text: str) -> str | None:
    """Return canonical slash command if message starts with a supported zero-token command."""
    raw = (text or "").strip()
    if not raw.startswith("/"):
        return None
    head = raw.split()[0].split("@")[0].lower()
    return head if head in ZERO_TOKEN_COMMANDS else None


def format_metals_command_html(quotes: Sequence[GlobalQuote]) -> str:
    metal_symbols = ("GC=F", "SI=F", "PL=F", "PA=F", "HG=F", "BZ=F", "NG=F")
    by_sym = {q.symbol: q for q in quotes}
    lines = ["<b>Глобальное сырьё и металлы</b>"]
    found = False
    for sym in metal_symbols:
        q = by_sym.get(sym)
        if q is None:
            continue
        found = True
        chg = f" ({q.change_pct:+.2f}%)" if q.change_pct is not None else ""
        lines.append(f"• {html.escape(q.label_ru)}: <code>{q.price:.2f}</code>{chg}")
    if not found:
        lines.append("• Котировки обновляются; повторите запрос через минуту.")
    return "\n".join(lines)


def format_rub_command_html(
    regime: MarketRegimeSnapshot | None,
    quotes: Sequence[GlobalQuote],
) -> str:
    lines = ["<b>Валютный контур и рубль</b>"]
    if regime is not None:
        lines.append(f"• <b>Режим:</b> {html.escape(regime.fx_contour_regime.value)}")
        if regime.rub_change_pct is not None:
            lines.append(f"• <b>Движение Si/CR:</b> {regime.rub_change_pct:+.2f}%")
        if "TAX_PERIOD_25_28" in regime.calendar_flags:
            lines.append("• <b>Фактор:</b> налоговый период (продажи валюты экспортёрами)")
        if "CBR_RATE_DAY" in regime.calendar_flags:
            lines.append("• <b>Фактор:</b> день заседания ЦБ РФ по ставке")
    cny = next((q for q in quotes if q.symbol == "CNY=X"), None)
    if cny is not None:
        chg = f" ({cny.change_pct:+.2f}%)" if cny.change_pct is not None else ""
        lines.append(f"• <b>USD/CNY (global):</b> <code>{cny.price:.4f}</code>{chg}")
    if len(lines) == 1:
        lines.append("• Данные обновляются; повторите запрос через минуту.")
    return "\n".join(lines)


def format_calendar_command_html(events: Sequence[CalendarEvent]) -> str:
    lines = ["<b>Календарь MOEX и макро РФ (7 дней)</b>"]
    if not events:
        lines.append("• Ближайшие события пока не загружены.")
        return "\n".join(lines)
    for ev in events[:10]:
        t = f" {ev.time_msk} МСК" if ev.time_msk else ""
        lines.append(f"• <code>{html.escape(ev.event_date)}{html.escape(t)}</code> — {html.escape(ev.title_ru)}")
    return "\n".join(lines)


def format_shadow_command_html(shadow_rows: Sequence[dict[str, object]]) -> str:
    lines = ["<b>Shadow Lab (новые детекторы РФ)</b>"]
    if not shadow_rows:
        lines.append("• Активных отчётов Shadow Lab пока нет. Первый авто-аудит запускается после закрытия сессии (23:55 МСК).")
        return "\n".join(lines)
    for row in shadow_rows[:10]:
        name = html.escape(str(row.get("signal_type") or ""))
        n = int(row.get("n") or 0)  # type: ignore[arg-type]
        win = float(row.get("positive_rate_pct") or 0.0)  # type: ignore[arg-type]
        avg_bps = float(row.get("avg_return_bps") or 0.0)  # type: ignore[arg-type]
        status = html.escape(str(row.get("gate_status") or "SHADOW"))
        lines.append(f"• <code>{name}</code>: n={n}, win={win:.0f}%, avg={avg_bps:+.1f} б.п. [{status}]")
    return "\n".join(lines)


def format_health_command_html(
    *,
    budget: LlmBudgetSnapshot | None,
    feed_health: dict[str, str],
    news_count: int,
    regime: MarketRegimeSnapshot | None,
) -> str:
    lines = ["<b>Состояние системы</b>"]
    if regime is not None:
        lines.append(f"• <b>Фаза рынка:</b> {html.escape(regime.session_phase.value)}")
        lines.append(f"• <b>Обновление режима:</b> <code>{regime.captured_at.strftime('%H:%M:%S UTC')}</code>")
    if budget is not None:
        lines.append(
            f"• <b>LLM бюджет ({budget.day_utc}):</b> "
            f"<code>{budget.total_used:,} / {budget.daily_limit:,}</code> токенов ({budget.utilization_pct:.1f}%)"
        )
    lines.append(f"• <b>Новости в ring-buffer:</b> <code>{news_count}</code> кластеров")
    if feed_health:
        ok = sum(1 for v in feed_health.values() if v.startswith("ok"))
        lines.append(f"• <b>Новостные ленты:</b> {ok}/{len(feed_health)} OK")
    return "\n".join(lines)


def render_market_command_html(
    regime: MarketRegimeSnapshot | None,
    quotes: Sequence[GlobalQuote],
) -> str:
    if regime is None:
        return "<b>Компас рынка</b>\n• Снимок режима обновляется; повторите команду через минуту."
    return format_market_compass_html(regime, global_quotes=tuple(quotes))
