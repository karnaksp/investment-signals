"""Zero-token Russian HTML formatters for instant Telegram commands."""

from __future__ import annotations

import html
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.market_regime import (
    CalendarEvent,
    GlobalQuote,
    MarketRegimeSnapshot,
    format_market_compass_html,
)
from tinvest_signal_engine.domain.text_utils import truncate_text_ellipsis

if TYPE_CHECKING:
    from collections.abc import Sequence

    from tinvest_signal_engine.domain.llm_budget import LlmBudgetSnapshot


ZERO_TOKEN_COMMANDS: frozenset[str] = frozenset(
    {
        "/menu", "/market", "/metals", "/rub", "/levels", "/calendar",
        "/chart", "/compare", "/spread", "/corr", "/heatmap", "/sectors", "/breadth", "/pulse", "/basis", "/curve", "/movers", "/vol", "/divergence",
        "/news", "/catalog", "/glossary", "/session", "/digest",
        "/watch", "/connect", "/disconnect", "/pos", "/risk", "/riskcalc", "/rr", "/atr", "/pivot", "/kelly", "/compound", "/fee", "/avg", "/pnl", "/div", "/margin", "/tax", "/bond", "/cbr", "/check", "/stress", "/riskmap", "/mybrief", "/myjournal", "/crowd", "/oi", "/anomalies", "/newsspeed", "/gaps", "/carry", "/quiz", "/alert", "/note", "/journal", "/portfolio", "/week", "/recap", "/signals", "/stats", "/hours", "/weekdays", "/toptickers", "/exp", "/snap",
        "/shadow", "/health",
    }
)
_COMMAND_ALIASES: dict[str, str] = {
    "/mood": "/pulse",
    "/leaders": "/movers",
    "/breakouts": "/levels",
    "/parity": "/metals",
    "/fx": "/rub",
    "/events": "/calendar",
    "/types": "/stats",
    "/pairs": "/spread",
    "/topspreads": "/spread",
    "/desk": "/ask",
    "/trader": "/ask",
    "/patterns": "/catalog",
    "/guide": "/catalog",
    "/detectors": "/catalog",
    "/tinvest": "/connect",
    "/broker": "/connect",
    "/global": "/divergence",
    "/venues": "/divergence",
    "/neo": "/divergence",
    "/crypto": "/divergence",
    "/positions": "/oi",
    "/futoi": "/oi",
}

BOT_MENU_COMMANDS: tuple[tuple[str, str], ...] = (
    ("menu", "Меню разделов с кнопками"),
    ("market", "Компас рынка MOEX, глобальный фон и режим"),
    ("digest", "Сводный брифинг: рынок, позиции, алерты, новости"),
    ("pulse", "Пульс и настроение рынка MOEX (0–100)"),
    ("session", "Расписание MOEX/FORTS и таймер до клиринга"),
    ("chart", "График тикера (/chart SBER 1d|3d|7d)"),
    ("compare", "Сравнение 2 тикеров (/compare SBER GAZP)"),
    ("spread", "Пары обычка/преф и Z-Score (/spread SBER SBERP)"),
    ("corr", "Матрица корреляций (/corr SBER GAZP LKOH)"),
    ("heatmap", "Тепловая карта секторов MOEX"),
    ("sectors", "Сравнение динамики секторов MOEX"),
    ("breadth", "Ширина рынка: рост/падение и пробои PDH/PDL"),
    ("movers", "Лидеры роста, падения и 5-мин импульсы"),
    ("vol", "Волатильность, сжатие диапазона и пробои"),
    ("levels", "Уровни PDH/PDL и подходы к пробоям"),
    ("metals", "Сырьё и металлы: Global vs MOEX паритет"),
    ("rub", "Валютный контур РФ, Si/CR паритет и ЦБ"),
    ("basis", "Базис вечных и срочных фьючерсов MOEX"),
    ("curve", "Кривая фьючерсов FORTS: контанго и кэри"),
    ("divergence", "Радар расхождений Global/MOEX и секторов"),
    ("exp", "Календарь экспирации фьючерсов FORTS"),
    ("calendar", "Календарь MOEX, ЦБ, Росстата и макро (7 дней)"),
    ("news", "Свежие финансовые новости РФ (/news SBER)"),
    ("signals", "Последние доставленные сигналы (/signals SBER 5)"),
    ("catalog", "Каталог отслеживаемых сигналов и как их торговать"),
    ("stats", "Статистика и типы сигналов (/stats 7|14|30)"),
    ("oi", "Позиции физ/юр лиц MOEX FORTS (/oi SBER)"),
    ("swing", "Активные среднесрочные свинг-сигналы"),
    ("hours", "Лучшие и шумные часы торговли MOEX"),
    ("weekdays", "Эффективность сигналов по дням недели"),
    ("toptickers", "Лучшие тикеры по отработке сигналов"),
    ("recap", "Сводка текущей сессии и карта рынка"),
    ("snap", "Досье тикера: цена, PDH/PDL, новости, сигналы"),
    ("connect", "Подключить портфель Т-Инвестиций (Read-Only ключ)"),
    ("disconnect", "Отключить ключ Т-Инвестиций и удалить данные"),
    ("portfolio", "Сводка портфеля, риска по секторам и алертов"),
    ("riskmap", "Карта скрытых макро-рисков и плеча портфеля"),
    ("mybrief", "Личный утренний брифинг по вашим позициям"),
    ("myjournal", "Авто-дневник сделок Т-Инвестиций и сверка с сигналами"),
    ("crowd", "Толпа Т-Пульса vs стакан (контртренд 0–100)"),
    ("anomalies", "Движения без новостей и новости «уже в цене»"),
    ("newsspeed", "Рейтинг скорости 40 новостных источников"),
    ("gaps", "Предиктор утренних гэпов MOEX и отработка"),
    ("carry", "Радар аномалий базиса, фандинга и календарных спредов"),
    ("quiz", "Викторина выходного дня «Угадай импульс» и рейтинг"),
    ("pos", "Открытые позиции и P&L из Т-Инвестиций"),
    ("watch", "Избранные тикеры (/watch SBER GD NG)"),
    ("alert", "Ценовые и уровневые алерты (/alert SBER > 305)"),
    ("journal", "Дневник закрытых сделок и статистика"),
    ("week", "Личная сводка за 7 дней"),
    ("note", "Личные торговые заметки (/note SBER тест 275)"),
    ("check", "Предторговый чек-лист (/check SBER long)"),
    ("stress", "Стресс-тест портфеля при шоках MOEX"),
    ("risk", "Риск на сделку в рублях (/risk 5000)"),
    ("riskcalc", "Размер позиции и цели 1:2 / 1:3"),
    ("rr", "Риск/прибыль (R:R) и безубыточный винрейт"),
    ("atr", "Адаптивный стоп и цели 2R/3R по ATR"),
    ("pivot", "Уровни Пивот (P, R1, R2, S1, S2)"),
    ("fee", "Комиссии MOEX, безубыток и НДФЛ 13%"),
    ("avg", "Средняя цена позиции при усреднении"),
    ("pnl", "Чистая прибыль сделки (комиссия + НДФЛ)"),
    ("div", "Дивидендная доходность и расчёт дивгэпа"),
    ("margin", "Стоимость маржинального плеча и риск"),
    ("tax", "НДФЛ инвестора РФ 13%/15% и сальдирование"),
    ("bond", "Доходность к погашению (YTM) ОФЗ и облигаций"),
    ("cbr", "Ориентир КС ЦБ и фондов ликвидности vs акции"),
    ("kelly", "Формула Келли и оптимальный риск"),
    ("compound", "Сложный процент капитала и выход из просадки"),
    ("ask", "Задать вопрос по рынку: /ask ваш вопрос"),
    ("glossary", "Словарь сигналов и терминов простым языком"),
    ("shadow", "Shadow Lab: аудит новых детекторов РФ"),
    ("health", "Состояние системы, лент и бюджета LLM"),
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


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def _fmt_bps_1(val: float) -> str:
    return "0.0" if abs(val) < 0.05 else f"{val:+.1f}"


def format_metals_command_html(quotes: Sequence[GlobalQuote]) -> str:
    metal_symbols = ("GC=F", "SI=F", "PL=F", "PA=F", "HG=F", "BZ=F", "NG=F")
    by_sym = {q.symbol: q for q in quotes}
    lines = ["<b>🪙 Глобальное сырьё и металлы</b>", ""]
    found = False
    for sym in metal_symbols:
        q = by_sym.get(sym)
        if q is None:
            continue
        found = True
        if q.change_pct is not None and not getattr(q, "market_closed", False):
            chg = f" ({_fmt_pct_2(q.change_pct)})"
        elif getattr(q, "market_closed", False):
            chg = " · <i>закрыт</i>"
        else:
            chg = ""
        lines.append(f"• {html.escape(q.label_ru)}: <code>{q.price:.2f}</code>{chg}")
    if not found:
        lines.append("• Котировки обновляются; повторите запрос через минуту.")
    return "\n".join(lines)


def format_rub_command_html(
    regime: MarketRegimeSnapshot | None,
    quotes: Sequence[GlobalQuote],
    *,
    moex_prices: dict[str, object] | None = None,
) -> str:
    lines = ["<b>💱 Валютный контур и рубль</b>", ""]
    if regime is not None:
        lines.append(f"• <b>Режим:</b> {html.escape(regime.fx_contour_regime.value)}")
        if regime.rub_change_pct is not None:
            lines.append(f"• <b>Движение Si/CR:</b> {_fmt_pct_2(regime.rub_change_pct)}")
        if "TAX_PERIOD_25_28" in regime.calendar_flags:
            lines.append("• <b>Фактор:</b> налоговый период (продажи валюты экспортёрами)")
        if "CBR_RATE_DAY" in regime.calendar_flags:
            lines.append("• <b>Фактор:</b> день заседания ЦБ РФ по ставке")
    cny = next((q for q in quotes if q.symbol == "CNY=X"), None)
    if cny is not None:
        if cny.change_pct is not None and not getattr(cny, "market_closed", False):
            chg = f" ({_fmt_pct_2(cny.change_pct)})"
        elif getattr(cny, "market_closed", False):
            chg = " · <i>закрыт</i>"
        else:
            chg = ""
        lines.append(f"• <b>USD/CNY (global):</b> <code>{cny.price:.4f}</code>{chg}")
    if moex_prices:
        brent_q = next((q for q in quotes if q.symbol == "BZ=F" and q.price > 0), None)
        if brent_q is not None:
            from tinvest_signal_engine.domain.fx_contour import (
                compute_fx_contour_snapshot,
            )

            si_px = compute_fx_contour_snapshot(moex_prices, quotes).si_usdrub
            if si_px is not None and si_px > 0:
                rub_barrel = brent_q.price * si_px
                lines.append(
                    f"• <b>Бочка Brent в рублях:</b> <code>{rub_barrel:,.0f} ₽/барр.</code>".replace(",", " ")
                    + " (ориентир бюджета ~6 700 ₽)"
                )
    if len(lines) == 1:
        lines.append("• Данные обновляются; повторите запрос через минуту.")
    return "\n".join(lines)


def format_calendar_command_html(events: Sequence[CalendarEvent]) -> str:
    lines = ["<b>📅 Календарь MOEX и макро РФ (7 дней)</b>", ""]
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
    for row in shadow_rows[:24]:
        name = html.escape(str(row.get("signal_type") or ""))
        n = int(row.get("n") or 0)  # type: ignore[arg-type]
        win = float(row.get("positive_rate_pct") or 0.0)  # type: ignore[arg-type]
        avg_bps = float(row.get("avg_return_bps") or 0.0)  # type: ignore[arg-type]
        status = str(row.get("gate_status") or "SHADOW").upper()
        line = f"• <code>{name}</code>: n={n}, в плюс {win:.0f}%, ср. {_fmt_bps_1(avg_bps)} б.п."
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
    lines = ["<b>🩺 Состояние системы</b>", ""]
    if regime is not None:
        lines.append(f"• <b>Фаза рынка:</b> {html.escape(regime.session_phase.value)}")
        lines.append(f"• <b>Обновление режима:</b> <code>{regime.captured_at.strftime('%H:%M:%S UTC')}</code>")
    if budget is not None:
        lines.append(
            f"• <b>LLM бюджет ({budget.day_utc} UTC, сброс 03:00 МСК):</b> "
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
    """Format a compact, jargon-free Telegram HTML guide strictly below 4096 chars."""
    safe_bot = html.escape((bot_username or "ost_ap_bot").lstrip("@"))
    return (
        "<b>❓ Справка по командам</b>\n"
        "• <code>/menu</code> — меню с кнопками по разделам\n\n"
        "<b>🧭 Рынок и графики</b>\n"
        "• <code>/market</code> · <code>/digest</code> · <code>/pulse</code> · <code>/session</code> — фаза, сводка, настроение и клиринг\n"
        "• <code>/chart SBER 1d</code> · <code>/compare SBER GAZP</code> · <code>/spread</code> · <code>/corr</code> — графики, пары и корреляции\n"
        "• <code>/heatmap</code> · <code>/sectors</code> · <code>/breadth</code> · <code>/movers</code> · <code>/vol</code> · <code>/levels</code> — карта, ширина, пробои\n"
        "• <code>/metals</code> · <code>/rub</code> · <code>/basis</code> · <code>/curve</code> · <code>/divergence</code> · <code>/exp</code> — сырьё, FX, базис, кривые\n"
        "• <code>/news SBER</code> · <code>/calendar</code> · <code>/glossary</code> — новости, календарь, словарь\n\n"
        "<b>📈 Сигналы и аналитика</b>\n"
        "• <code>/signals SBER 5</code> · <code>/swing</code> · <code>/catalog</code> — интрадей, свинг и гид\n"
        "• <code>/stats 14</code> · <code>/hours 14</code> · <code>/weekdays 14</code> · <code>/toptickers</code> · <code>/recap</code> · <code>/snap SBER</code>\n"
        "• <code>/crowd</code> · <code>/oi SBER</code> · <code>/anomalies</code> · <code>/newsspeed</code> · <code>/gaps</code> · <code>/carry</code> — толпа Пульса, позиции MOEX физ/юр, аномалии, скорость новостей, гэпы, кэри\n"
        "• <code>/quiz</code> — викторина «Угадай импульс» по выходным\n\n"
        "<b>💼 Портфель Т-Инвестиций и риск</b>\n"
        "• <code>/connect</code> · <code>/disconnect</code> — Read-Only синхронизация портфеля (в ЛС)\n"
        "• <code>/portfolio</code> — полная сводка портфеля, риска по секторам и алертов\n"
        "• <code>/pos</code> — компактный список открытых позиций и P&amp;L\n"
        "• <code>/watch SBER GD NG</code> · <code>/alert SBER &gt; 305</code> · <code>/note</code> · <code>/journal</code> · <code>/week</code>\n"
        "• <code>/check SBER long</code> · <code>/stress</code> · <code>/riskmap</code> — чек-лист, стресс-тест, карта рисков\n"
        "• <code>/mybrief</code> · <code>/myjournal</code> — личный брифинг и авто-дневник сделок\n\n"
        "<b>🧮 Калькуляторы</b>\n"
        "• <code>/risk 10000</code> · <code>/riskcalc</code> · <code>/rr</code> · <code>/atr SBER</code> · <code>/pivot SBER</code>\n"
        "• <code>/fee</code> · <code>/avg</code> · <code>/pnl</code> · <code>/div</code> · <code>/margin</code> · <code>/tax</code> · <code>/bond</code> · <code>/cbr</code> · <code>/kelly</code> · <code>/compound</code>\n\n"
        "<b>💬 Вопросы и диагностика</b>\n"
        f"• <code>/ask &lt;вопрос&gt;</code>, reply на сигнал или <code>@{safe_bot} &lt;вопрос&gt;</code>\n"
        "• <code>/shadow</code> · <code>/health</code> — Shadow Lab и статус системы"
    )


def _news_relevance_score(cluster: object) -> int:
    impact = int(getattr(cluster, "impact_score", 0) or 0)
    sources = {str(s) for s in (getattr(cluster, "sources", ()) or ())}
    sent = str(getattr(cluster, "sentiment", "NEUTRAL")).upper()
    tickers = tuple(getattr(cluster, "tickers", ()) or ())
    score = impact
    if sources & {"Finam", "CBR", "Prime", "Kommersant", "VedomostiEco", "VedomostiFin", "SmartLab"}:
        score += 18
    elif "Interfax" in sources:
        score += 10
    if sent in {"POSITIVE", "NEGATIVE"}:
        score += 12
    if tickers:
        score += 5
    if len(sources) >= 2:
        score += 4
    if sources == {"TASS"} and not tickers and sent == "NEUTRAL":
        score -= 15
    return score


def cluster_published_ts(cluster: object) -> float:
    """Return cluster publication epoch seconds, or 0.0 when missing/invalid."""
    ts = getattr(cluster, "published_at", None)
    if ts is None:
        return 0.0
    try:
        return float(ts.timestamp())
    except (AttributeError, TypeError, ValueError, OSError):
        return 0.0


def rank_diverse_news(
    clusters: Sequence[object],
    *,
    limit: int = 6,
    max_per_lead: int = 1,
    max_per_category: int = 2,
    diversify: bool = True,
) -> list[object]:
    """Sort clusters by relevance and recency safely, optionally diversifying top slots."""
    ranked = sorted(
        clusters,
        key=lambda c: (_news_relevance_score(c), cluster_published_ts(c)),
        reverse=True,
    )
    if diversify and limit > 0 and len(ranked) > 1:
        from tinvest_signal_engine.domain.news_intelligence import (
            select_diverse_top_news,
        )

        return select_diverse_top_news(
            ranked,
            limit=limit,
            max_per_lead=max_per_lead,
            max_per_category=max_per_category,
        )
    return ranked


def format_news_command_html(clusters: Sequence[object], *, ticker_filter: str = "") -> str:
    """Format verified financial news digest from NewsHub clusters (0 LLM tokens)."""
    from tinvest_signal_engine.domain.futures_expiration import (
        normalize_user_ticker_query,
    )
    from tinvest_signal_engine.domain.news_intelligence import (
        clean_news_headline,
        cluster_matches_ticker,
        format_cluster_sources_html,
    )

    tf = normalize_user_ticker_query(ticker_filter)
    filtered = []
    for c in clusters:
        tickers = tuple(getattr(c, "tickers", ()) or ())
        if tf and not cluster_matches_ticker(tickers, tf):
            continue
        filtered.append(c)
    header = f"<b>📰 Новости РФ · {html.escape(tf)}</b>" if tf else "<b>📰 Главные финансовые новости РФ</b>"
    if not filtered:
        return f"{header}\n• Подходящих свежих кластеров пока нет."

    if not tf:
        filtered = rank_diverse_news(
            filtered,
            limit=8,
            max_per_lead=1,
            max_per_category=2,
        )

    pos_cnt = sum(1 for c in filtered if str(getattr(c, "sentiment", "")).upper() == "POSITIVE")
    neg_cnt = sum(1 for c in filtered if str(getattr(c, "sentiment", "")).upper() == "NEGATIVE")
    neu_cnt = len(filtered) - pos_cnt - neg_cnt

    n_flt = len(filtered)
    cl_gen = "кластера" if (n_flt % 10 == 1 and n_flt % 100 != 11) else "кластеров"
    lines = [
        header,
        f"<i>Фон ленты: 🟢 {pos_cnt} · ⚪ {neu_cnt} · 🔴 {neg_cnt} (из {n_flt} {cl_gen})</i>",
    ]
    for c in filtered[:8]:
        sent = str(getattr(c, "sentiment", "NEUTRAL")).upper()
        dot = "🟢" if sent == "POSITIVE" else ("🔴" if sent == "NEGATIVE" else "⚪")
        impact = int(getattr(c, "impact_score", 0) or 0)
        title_raw = truncate_text_ellipsis(clean_news_headline(str(getattr(c, "title", ""))), 130)
        title = html.escape(title_raw)
        url = str(getattr(c, "url", "") or "").strip()
        if url.startswith(("http://", "https://")):
            title = f'<a href="{html.escape(url, quote=True)}">{title}</a>'
        src_html = format_cluster_sources_html(c, max_sources=3)
        tickers = ", ".join(str(t) for t in (getattr(c, "tickers", ()) or ()))
        meta_bits = [html.escape(f"вес {impact}")]
        pub_dt = getattr(c, "published_at", None)
        if isinstance(pub_dt, datetime):
            dt_u = pub_dt if pub_dt.tzinfo is not None else pub_dt.replace(tzinfo=UTC)
            meta_bits.append(html.escape(f"{(dt_u.astimezone(UTC) + timedelta(hours=3)).strftime('%H:%M')} МСК"))
        if tickers:
            meta_bits.append(html.escape(tickers))
        if src_html:
            meta_bits.append(src_html)
        lines.append(f"{dot} {title}\n   <i>{' · '.join(meta_bits)}</i>")
    if not tf:
        lines.append("\nФильтр по тикеру: <code>/news SBER</code>, <code>/news BR</code>, <code>/news GD</code>")
    return "\n".join(lines)


_GLOSSARY_ENTRIES: tuple[tuple[str, str], ...] = (
    ("Импульс цены", "резкое ускорение движения за 1–5 мин на повышенном объёме."),
    ("Снятие стопов сверху / снизу", "короткий вынос за уровень с быстрым возвратом внутрь диапазона."),
    ("Ловушка быков / медведей", "ложный пробой уровня на 5-мин графике с разворотом против толпы."),
    ("Позиционирование", "перекос открытых позиций физлиц vs юрлиц на FORTS."),
    ("Подтверждённый импульс", "движение цены, подкреплённое всплеском сделок и потоком в стакане."),
    ("PDH / PDL (Макс. / Мин. пред. сессии)", "экстремумы предыдущей торговой сессии, главные зоны стопов."),
    ("VWAP (Средняя цена)", "средневзвешенная цена дня, справедливый ориентир баланса."),
    ("R:R (Риск / Прибыль)", "отношение цели к стопу. При R:R 1:2.5 достаточно ~35–40% плюсов."),
    ("Базис / Спред", "разница цены фьючерса к споту (контанго / бэквордация) или обычки к префу."),
    ("Контанго / Бэквордация / Carry", "дальний фьючерс дороже (контанго, заложена ставка) или дешевле ближнего (бэквордация: дивиденды/дефицит)."),
    ("Ширина рынка (A/D)", "доля растущих бумаг MOEX к падающим; сильный тренд подтверждается широким ростом."),
    ("ATR и уровни Pivot (P / R1 / S1)", "адаптивный стоп по реальной волатильности и расчётные опоры/сопротивления дня."),
    ("Окно перекладки FORTS", "3–7 дней до экспирации (H март, M июнь, U сен, Z дек), когда ликвидность уходит в следующий контракт."),
    ("YTM облигаций", "полная эффективная доходность к погашению с учётом купонов и дисконта/премии к номиналу."),
    ("Индекс настроения (0–100)", "сводная температура MOEX: от страха (0–22) до эйфории (79–100)."),
    ("Келли (Критерий Келли)", "формула оптимальной доли риска по винрейту и среднему P&L; на практике используют 1/2 или 1/4 Келли (лимит до 25%)."),
    ("LQDT / TMON (Фонды ликвидности)", "денежный рынок РФ около ставки ЦБ (RUSFAR) — безрисковый ориентир доходности."),
    ("НДФЛ 13% / 15% и сальдирование", "прогрессивный налог РФ на прибыль с инвестиций (15% свыше 2,4 млн ₽/год) с учётом переноса убытков."),
    ("Клиринг FORTS (14:00 и 18:50 МСК)", "дневная (5 мин) и вечерняя (15 мин) паузы для пересчёта вариационной маржи."),
    ("Дивидендный гэп (T+1)", "снижение цены на размер чистого дивиденда (-13% НДФЛ) на следующий день после отсечки."),
    ("Открытый интерес (ОИ)", "число открытых контрактов на FORTS; рост ОИ на импульсе подтверждает приток новых денег."),
    ("Дисбаланс стакана (OBI)", "перевес объёма заявок покупателей vs продавцов в лучших уровнях стакана."),
    ("Планка ±3% (выходные MOEX)", "узкий ценовой коридор на торгах в субботу и воскресенье при тонком стакане."),
    ("Закрытый валютный контур (Si / CR)", "расхождение курса USD/RUB и кросса через юань (CNY/RUB) внутри РФ."),
    ("Shadow Lab (Кандидат / Тест)", "проверка новых стратегий на живых данных ClickHouse до допуска в канал."),
    ("ЛДВ (Льгота от 3 лет)", "освобождение от НДФЛ до 3 млн ₽/год при удержании бумаг РФ более 3 лет."),
)

GLOSSARY_ENTRIES: tuple[tuple[str, str], ...] = _GLOSSARY_ENTRIES


def format_glossary_command_html(query: str = "") -> str:
    """Plain-Russian searchable cheat-sheet explaining signal types and key market terms."""
    q_raw = (query or "").strip()
    if q_raw:
        q_low = q_raw.lower()
        matches = [
            (title, desc)
            for title, desc in _GLOSSARY_ENTRIES
            if q_low in title.lower() or q_low in desc.lower()
        ]
        if not matches:
            return (
                f"<b>📘 Словарь · «{html.escape(q_raw)}»</b>\n"
                "• Точного совпадения не найдено.\n"
                "• Попробуйте <code>/glossary контанго</code>, <code>/glossary atr</code> или откройте весь список: <code>/glossary</code>."
            )
        lines = [f"<b>📘 Словарь · «{html.escape(q_raw)}» ({len(matches)})</b>", ""]
        for title, desc in matches:
            lines.append(f"• <b>{html.escape(title)}</b> — {html.escape(desc)}")
        return "\n".join(lines)

    lines = ["<b>📘 Словарь сигналов и терминов</b>", ""]
    for title, desc in _GLOSSARY_ENTRIES:
        lines.append(f"• <b>{html.escape(title)}</b> — {html.escape(desc)}")
    lines.append("\n<i>Поиск по термину: <code>/glossary контанго</code>, <code>/glossary atr</code>, <code>/glossary келли</code></i>")
    return "\n".join(lines)
