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
    {
        "/menu", "/market", "/metals", "/rub", "/levels", "/calendar",
        "/chart", "/compare", "/corr", "/heatmap", "/sectors", "/leaders", "/parity", "/pulse", "/mood", "/basis", "/pairs", "/movers", "/vol", "/divergence",
        "/news", "/glossary", "/session", "/digest",
        "/watch", "/pos", "/risk", "/riskcalc", "/check", "/alert", "/journal", "/portfolio", "/week", "/recap", "/signals", "/stats", "/snap",
        "/paper", "/bet", "/rating", "/whatif", "/quiz",
        "/shadow", "/health",
    }
)
_COMMAND_ALIASES: dict[str, str] = {"/predict": "/bet"}

BOT_MENU_COMMANDS: tuple[tuple[str, str], ...] = (
    ("menu", "Главное меню с кнопками"),
    ("market", "Компас рынка MOEX, глобальный фон и режим"),
    ("chart", "График тикера (/chart SBER 4h|1d|3d)"),
    ("compare", "Сравнение 2 тикеров на графике (/compare SBER GAZP)"),
    ("corr", "Матрица корреляций бумаг MOEX (/corr SBER GAZP LKOH)"),
    ("heatmap", "Тепловая карта секторов MOEX"),
    ("sectors", "Сравнение динамики секторов MOEX на графике"),
    ("leaders", "Визуальная карточка лидеров роста и падения MOEX"),
    ("movers", "Лидеры роста, падения и 5-мин импульсы"),
    ("vol", "Радар волатильности, пробоев PDH/PDL и сжатия диапазона"),
    ("session", "Расписание торгов MOEX/FORTS и таймер до клиринга"),
    ("pulse", "Пульс рынка и индекс настроения (0-100)"),
    ("news", "Свежие финансовые новости РФ (/news SBER)"),
    ("basis", "Базис вечных и срочных фьючерсов MOEX"),
    ("pairs", "Спреды обычка/преф (SBER, TATN, SNGS)"),
    ("alert", "Ценовые и уровневые алерты (/alert SBER > 305)"),
    ("journal", "Дневник закрытых сделок и статистика"),
    ("portfolio", "Сводка портфеля, риска по секторам и алертов"),
    ("week", "Личная карточка итогов за 7 дней"),
    ("recap", "Сводка текущей сессии с картой рынка и уровнями"),
    ("signals", "Последние доставленные сигналы (/signals 5)"),
    ("stats", "Рейтинг результативности типов сигналов (/stats 7|14|30)"),
    ("snap", "Мгновенная сводка по тикеру: цена, PDH/PDL, новости, сигналы"),
    ("paper", "Виртуальный портфель 1 000 000 ₽ и рейтинг"),
    ("bet", "Прогноз-дуэль на 30 минут (/bet SBER)"),
    ("whatif", "Симулятор: что если торговать все сигналы"),
    ("quiz", "Квиз по рынку РФ (36 вопросов)"),
    ("mood", "Индекс эмоций рынка MOEX (0-100)"),
    ("rating", "Рейтинг участников дуэлей и квиза"),
    ("glossary", "Словарь сигналов и терминов простым языком"),
    ("metals", "Паритет сырья и металлов: Global vs MOEX"),
    ("parity", "Визуальный паритет сырья и металлов: Global vs MOEX"),
    ("divergence", "Радар расхождений Global/MOEX, рубль/экспортёры и обычка/преф"),
    ("digest", "Личный сводный брифинг: рынок, позиции, ближайшие алерты и новости"),
    ("rub", "Валютный контур, рубль и календарь ЦБ"),
    ("levels", "Ключевые уровни PDH/PDL и текущие цены"),
    ("calendar", "Календарь MOEX и макро РФ на 7 дней"),
    ("watch", "Избранные тикеры (/watch SBER GD NG)"),
    ("pos", "Открытые позиции и P&L (/pos long SBER 270)"),
    ("risk", "Риск на сделку в рублях (/risk 5000)"),
    ("riskcalc", "Калькулятор размера позиции и целей 1:2 / 1:3"),
    ("check", "Предторговый чек-лист дисциплины (/check SBER long)"),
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
    head = _COMMAND_ALIASES.get(head, head)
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
    ready: list[str] = []
    testing: list[str] = []
    rejected: list[str] = []
    for row in shadow_rows[:16]:
        name = html.escape(str(row.get("signal_type") or ""))
        n = int(row.get("n") or 0)  # type: ignore[arg-type]
        win = float(row.get("positive_rate_pct") or 0.0)  # type: ignore[arg-type]
        avg_bps = float(row.get("avg_return_bps") or 0.0)  # type: ignore[arg-type]
        status = str(row.get("gate_status") or "SHADOW").upper()
        line = f"• <code>{name}</code>: n={n}, win={win:.0f}%, avg={avg_bps:+.1f} б.п."
        if status in {"CANDIDATE", "READY_FOR_REVIEW", "PROMOTE"}:
            ready.append(line)
        elif status in {"REJECTED", "FAIL"}:
            rejected.append(line)
        else:
            testing.append(line)
    if ready:
        lines.append("\n<b>✅ Готовы к проверке (READY_FOR_REVIEW):</b>")
        lines.extend(ready)
    if testing:
        lines.append("\n<b>🧪 Накопление статистики (SHADOW):</b>")
        lines.extend(testing)
    if rejected:
        lines.append("\n<b>⛔ Отклонены:</b>")
        lines.extend(rejected)
    lines.append("\n<i>Перевод кандидатов в основной канал сигналов — только после вашего подтверждения.</i>")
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


def format_help_command_html(bot_username: str) -> str:
    """Format a practical, jargon-free Telegram HTML guide to all bot commands."""
    safe_bot = html.escape((bot_username or "ost_ap_bot").lstrip("@"))
    return (
        "<b>Справка по командам</b>\n\n"
        "• <code>/menu</code> — главное меню с кнопками для навигации в один клик\n\n"
        "<b>Обзор рынка и контур РФ</b>\n"
        "• <code>/market</code> — фаза сессии, индекс IMOEX, валютный фон, глобальные рынки и ближайшие события\n"
        "• <code>/metals</code> — сравнение цен на металлы и сырьё в мире и на MOEX (лаг в б.п.)\n"
        "• <code>/parity</code> — визуальный паритет сырья и металлов: Global vs MOEX\n"
        "• <code>/divergence</code> — радар расхождений Global/MOEX, рубль/экспортёры и обычка/преф\n"
        "• <code>/digest</code> — личный брифинг: фаза, позиции, ближайшие алерты и новости\n"
        "• <code>/rub</code> — валютный контур, динамика Si/CR, USD/CNY и факторы рубля (налоговый период, день ЦБ)\n"
        "• <code>/basis</code> — базис вечных и срочных фьючерсов MOEX к базовому активу\n"
        "• <code>/pairs</code> — спреды и расхождения пар обычка/преф (SBER, TATN, SNGS, MTLR, RTKM)\n"
        "• <code>/levels</code> — текущие цены и уровни прошлого дня (PDH/PDL); ваши тикеры из <code>/watch</code> идут первыми\n"
        "• <code>/chart SBER</code> — мобильный график с VWAP, PDH/PDL и вашей позицией\n"
        "• <code>/compare SBER GAZP</code> — сравнение двух бумаг на одном графике (4h / 1d / 3d)\n"
        "• <code>/corr</code> — матрица корреляций бумаг MOEX (<code>/corr SBER GAZP LKOH</code>)\n"
        "• <code>/heatmap</code> — тепловая карта секторов MOEX (с кнопками разбора каждого сектора)\n"
        "• <code>/sectors</code> — сравнение динамики секторов MOEX на графике\n"
        "• <code>/leaders</code> — визуальная карточка топ-5 роста и падения\n"
        "• <code>/movers</code> — топ-5 роста, падения и резкие 5-мин импульсы\n"
        "• <code>/vol</code> — радар волатильности, пробоев PDH/PDL и узких пружин\n"
        "• <code>/session</code> — расписание торгов MOEX/FORTS и таймер до клиринга\n"
        "• <code>/news</code> / <code>/news SBER</code> — свежие проверенные финансовые новости РФ\n"
        "• <code>/pulse</code> — индекс настроения рынка (0–100) и ключевые барометры\n"
        "• <code>/glossary</code> — словарь сигналов и терминов простым языком\n"
        "• <code>/calendar</code> — календарь MOEX, ЦБ и макростатистики РФ на 7 дней\n\n"
        "<b>Портфель, избранное и риск</b>\n"
        "Данные хранятся локально в профиле и используются для пометок на сигналах и в разборах.\n"
        "• <code>/watch</code> — показать избранные тикеры\n"
        "  <code>/watch SBER GD NG</code> — задать список · <code>/watch clear</code> — очистить\n"
        "• <code>/pos</code> — открытые позиции и текущий P&amp;L\n"
        "  <code>/pos long SBER 300.5</code> или <code>/pos short NGZ6 3.72</code> — добавить\n"
        "  <code>/pos close SBER</code> — закрыть одну · <code>/pos clear</code> — очистить все\n"
        "• <code>/risk 10000</code> — задать риск на сделку в рублях для расчёта лота (<code>/risk off</code> — выключить)\n"
        "• <code>/riskcalc SBER 1.5%</code> — расчёт размера позиции, стопа и целей 1:2 / 1:3\n"
        "• <code>/check SBER long</code> — 6-факторный предторговый чек-лист дисциплины\n"
        "• <code>/alert SBER &gt; 305</code> / <code>/alert MXH7 pdh</code> — личный ценовой или уровневый алерт (<code>/alert</code> — список)\n"
        "• <code>/journal</code> — дневник закрытых сделок (win rate, profit factor, анти-тильт, кривая)\n"
        "• <code>/portfolio</code> — сводка позиций, концентрации риска по секторам, алертов и журнала\n"
        "• <code>/week</code> — личная визуальная карточка итогов за 7 дней\n"
        "• <code>/recap</code> — сводка сессии (heatmap, лидеры, уровни PDH/PDL и новости)\n"
        "• <code>/signals</code> — последние доставленные сигналы с оценкой результата\n"
        "• <code>/stats 7</code> — рейтинг результативности типов сигналов за 7/14/30 дней\n"
        "• <code>/snap SBER</code> — мгновенное досье по тикеру: цена, PDH/PDL, новости, сигналы\n\n"
        "<b>Разбор инструментов и вопросы</b>\n"
        "• <code>/ask &lt;вопрос&gt;</code>, <code>/desk &lt;вопрос&gt;</code> или <code>/trader &lt;вопрос&gt;</code>\n"
        "  Пример: <code>/desk что сейчас по Сберу и где риск отмены?</code>\n"
        f"• В группе также работают ответ (Reply) на любой сигнал и упоминание <code>@{safe_bot} &lt;вопрос&gt;</code>\n"
        "• В личном чате с ботом можно просто писать вопрос обычным текстом\n\n"
        "<b>Игры и тренажёры</b>\n"
        "• <code>/paper</code> — виртуальный счёт 1 000 000 ₽ (<code>/paper long SBER 100000</code>, <code>/paper close SBER</code>)\n"
        "• <code>/bet SBER</code> — прогноз-дуэль на 30 минут с голосованием кнопками\n"
        "• <code>/whatif 300000 14</code> — симулятор доходности сигналов с кривой капитала\n"
        "• <code>/quiz</code> — квиз по специфике MOEX/FORTS (36 вопросов) · <code>/rating</code> — таблица лидеров\n"
        "• <code>/mood</code> — карточка настроения рынка MOEX (0–100)\n\n"
        "<b>Аналитика и диагностика</b>\n"
        "• <code>/shadow</code> — статистика новых детекторов рынка РФ, которые пока проходят проверку\n"
        "• <code>/health</code> — статус фазы рынка, новостных лент и лимита AI-запросов"
    )


def format_news_command_html(clusters: Sequence[object], *, ticker_filter: str = "") -> str:
    """Format verified financial news digest from NewsHub clusters (0 LLM tokens)."""
    tf = (ticker_filter or "").upper().strip()
    filtered = []
    for c in clusters:
        tickers = tuple(getattr(c, "tickers", ()) or ())
        if tf and not any(t.upper() == tf or t.upper().startswith(tf) for t in tickers):
            continue
        filtered.append(c)
    header = f"<b>📰 Новости РФ · {html.escape(tf)}</b>" if tf else "<b>📰 Главные финансовые новости РФ</b>"
    if not filtered:
        return f"{header}\n• Подходящих свежих кластеров пока нет."
    lines = [header]
    for c in filtered[:8]:
        sent = str(getattr(c, "sentiment", "NEUTRAL")).upper()
        dot = "🟢" if sent == "POSITIVE" else ("🔴" if sent == "NEGATIVE" else "⚪")
        impact = int(getattr(c, "impact_score", 0) or 0)
        title = html.escape(str(getattr(c, "title", ""))[:130])
        sources = ", ".join(str(s) for s in (getattr(c, "sources", ()) or ()))
        tickers = ", ".join(str(t) for t in (getattr(c, "tickers", ()) or ()))
        meta_bits = [f"вес {impact}"]
        if tickers:
            meta_bits.append(tickers)
        if sources:
            meta_bits.append(sources)
        lines.append(f"{dot} {title}\n   <i>{html.escape(' · '.join(meta_bits))}</i>")
    if not tf:
        lines.append("\nФильтр по тикеру: <code>/news SBER</code>, <code>/news BR</code>, <code>/news GD</code>")
    return "\n".join(lines)


def format_glossary_command_html() -> str:
    """Plain-Russian cheat-sheet explaining all signal types and key market terms."""
    return (
        "<b>📘 Словарь сигналов и терминов</b>\n\n"
        "• <b>Импульс цены</b> — резкое ускорение движения за 1–5 мин на повышенном объёме.\n"
        "• <b>Снятие стопов сверху / снизу</b> — короткий вынос за уровень с быстрым возвратом внутрь диапазона.\n"
        "• <b>Ловушка быков / медведей</b> — ложный пробой уровня на 5-мин графике с разворотом против толпы.\n"
        "• <b>Позиционирование</b> — перекос открытых позиций физлиц vs юрлиц на FORTS.\n"
        "• <b>Подтверждённый импульс</b> — движение цены, подкреплённое всплеском сделок и потоком в стакане.\n"
        "• <b>PDH / PDL (Макс. / Мин. вчера)</b> — экстремумы прошлого торгового дня, главные зоны стопов.\n"
        "• <b>VWAP (Средняя цена)</b> — средневзвешенная цена дня, справедливый ориентир баланса.\n"
        "• <b>R:R (Риск / Прибыль)</b> — отношение цели к стопу. При R:R 1:2.5 достаточно ~35–40% плюсов.\n"
        "• <b>Базис / Спред</b> — разница цены фьючерса к споту (контанго / бэквордация) или обычки к префу.\n"
        "• <b>Индекс настроения (0–100)</b> — сводная температура MOEX: от страха (0–22) до эйфории (79–100)."
    )
