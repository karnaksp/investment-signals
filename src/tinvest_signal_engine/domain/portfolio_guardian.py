"""Pure domain formatters & event matcher for Personal Portfolio Guardian DMs."""

from __future__ import annotations

import html
import re
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.futures_expiration import (
    third_thursday,
)
from tinvest_signal_engine.domain.news_intelligence import (
    are_similar_headlines,
    expand_news_ticker_tags,
    format_cluster_sources_html,
    is_digest_or_reprint,
)
from tinvest_signal_engine.domain.number_format import signed_float
from tinvest_signal_engine.domain.text_utils import truncate_text_ellipsis

if TYPE_CHECKING:
    from collections.abc import Sequence

    from tinvest_signal_engine.domain.broker_portfolio import (
        BrokerPortfolioSnapshot,
        BrokerPosition,
    )
    from tinvest_signal_engine.domain.market_regime import CalendarEvent, GlobalQuote
    from tinvest_signal_engine.domain.news_intelligence import NewsCluster


def position_matches_ticker(pos_ticker: str, event_ticker: str) -> bool:
    """Return True if a held position ticker matches a signal/news ticker or FORTS root."""
    p_tags = expand_news_ticker_tags(pos_ticker)
    e_tags = expand_news_ticker_tags(event_ticker)
    return bool(p_tags and e_tags and (p_tags & e_tags))


def build_personal_signal_dm_html(
    *,
    position: BrokerPosition,
    signal_ticker: str,
    signal_headline_ru: str,
    signal_direction: str,
    current_price: float | None = None,
) -> str:
    low = (signal_direction or "").lower()
    is_long_sig = any(k in low for k in ("long", "buy", "up", "вверх"))
    is_short_sig = any(k in low for k in ("short", "sell", "down", "вниз"))
    if is_long_sig:
        align = "по тренду вашей позиции ✅" if position.side == "long" else "⚠️ ПРОТИВ вашей шорт-позиции"
    elif is_short_sig:
        align = "по тренду вашей позиции ✅" if position.side == "short" else "⚠️ ПРОТИВ вашей лонг-позиции"
    else:
        align = "усиленный всплеск по вашей бумаге"
    side_ru = "ЛОНГ" if position.side == "long" else "ШОРТ"
    px_line = f" (<code>{current_price:g}</code>)" if current_price and current_price > 0 else ""
    return (
        f"<b>🛡 Телохранитель портфеля · {html.escape(position.ticker)}</b>\n"
        f"• Ваша позиция: <b>{side_ru}</b> ({position.quantity:g} шт., P&amp;L <b>{signed_float(position.pnl_pct, 2)}%</b>)\n"
        f"• Сигнал по <b>{html.escape(signal_ticker)}</b>{px_line}: {html.escape(align)}\n"
        f"• {html.escape(truncate_text_ellipsis(signal_headline_ru, 220))}"
    )


_GUARDIAN_OPINION_PREFIXES: tuple[str, ...] = (
    "мнение:",
    "комментарий:",
    "интервью:",
    "эксперты оценили",
    "аналитики оценили",
)
_GUARDIAN_TOPIC_STEMS: tuple[str, ...] = (
    "санац",
    "дивиденд",
    "отчет",
    "выручк",
    "прибыл",
    "убыт",
    "собрани",
    "допэмисс",
    "облигац",
    "дефолт",
    "банкрот",
    "байбэк",
    "выкуп",
    "делистинг",
    "санкц",
    "арест",
    "обыск",
    "штраф",
    "пожар",
    "авари",
    "поглощен",
    "реструктуриз",
    "купон",
    "кредитор",
    "листинг",
    "ipo",
    "spo",
)
_SHORT_GUARDIAN_STEMS: frozenset[str] = frozenset({"ipo", "spo"})


def _extract_guardian_topic_stems(text: str) -> set[str]:
    low = (text or "").lower()
    stems: set[str] = set()
    for stem in _GUARDIAN_TOPIC_STEMS:
        if stem in _SHORT_GUARDIAN_STEMS:
            if re.search(rf"(?<!\w){re.escape(stem)}(?!\w)", low):
                stems.add(stem)
        elif stem in low:
            stems.add(stem)
    return stems


def is_guardian_news_duplicate_or_low_value(
    cluster: NewsCluster,
    *,
    recent_titles: Sequence[str] = (),
) -> bool:
    """Return True if a cluster is a TV roundup/digest, opinion piece, or rehash of a recent alert."""
    if is_digest_or_reprint(cluster.title, cluster.summary, url=cluster.url):
        return True
    title_low = " ".join((cluster.title or "").lower().split())
    if any(title_low.startswith(prefix) for prefix in _GUARDIAN_OPINION_PREFIXES):
        return True
    cur_stems = _extract_guardian_topic_stems(cluster.title)
    for prev in recent_titles:
        if not prev:
            continue
        if are_similar_headlines(
            cluster.title,
            prev,
            tickers_a=cluster.tickers,
            tickers_b=cluster.tickers,
        ):
            return True
        if cur_stems and (cur_stems & _extract_guardian_topic_stems(prev)):
            return True
    return False


def build_personal_news_dm_html(
    *,
    position: BrokerPosition,
    cluster: NewsCluster,
) -> str:
    sent_icon = "🟢" if cluster.sentiment == "POSITIVE" else ("🔴" if cluster.sentiment == "NEGATIVE" else "📰")
    src_html = format_cluster_sources_html(cluster, max_sources=2, default_label="NewsHub")
    src_title = "Источники" if len(cluster.sources) > 1 else "Источник"
    link_part = f"\n• {src_title}: {src_html}"
    return (
        f"<b>🛡 Новость по вашей бумаге · {html.escape(position.ticker)}</b>\n"
        f"{sent_icon} {html.escape(truncate_text_ellipsis(cluster.title, 220))}"
        f"{link_part}"
    )


_QUARTER_CODE_TO_MONTH = {"H": 3, "M": 6, "U": 9, "Z": 12}


def find_portfolio_upcoming_events(
    positions: Sequence[BrokerPosition],
    calendar_events: Sequence[CalendarEvent],
    *,
    today_msk: date,
    horizon_days: int = 3,
) -> tuple[str, ...]:
    """Return Russian warnings for dividend ex-dates or FORTS expirations within 0..3 days."""
    warnings: list[str] = []
    seen: set[str] = set()

    for pos in positions:
        clean = pos.ticker.upper().split("_", maxsplit=1)[0].strip()
        # Check quarterly FORTS expiration
        if len(clean) == 4 and clean[2] in _QUARTER_CODE_TO_MONTH and clean[3].isdigit():
            decade = (today_msk.year // 10) * 10
            digit = int(clean[3])
            year = min((decade - 10 + digit, decade + digit, decade + 10 + digit), key=lambda y: abs(y - today_msk.year))
            exp_date = third_thursday(year, _QUARTER_CODE_TO_MONTH[clean[2]])
            days_left = (exp_date - today_msk).days
            if 0 <= days_left <= horizon_days:
                msg = (
                    f"⏳ Экспирация фьючерса <b>{html.escape(clean)}</b> через {days_left} дн. "
                    f"({exp_date.isoformat()}) — проверьте ролловер."
                )
                if msg not in seen:
                    seen.add(msg)
                    warnings.append(msg)

        # Check calendar events (dividends / corporate dates)
        for ev in calendar_events:
            if not ev.event_date:
                continue
            try:
                ev_dt = date.fromisoformat(ev.event_date[:10])
            except ValueError:
                continue
            days_left = (ev_dt - today_msk).days
            if not (0 <= days_left <= horizon_days):
                continue
            title_up = (ev.title_ru or "").upper()
            ev_tkr = (ev.ticker or "").upper()
            if (ev_tkr and position_matches_ticker(clean, ev_tkr)) or (len(clean) >= 3 and clean in title_up):
                msg = f"📅 Через {days_left} дн. ({ev.event_date}): {html.escape(ev.title_ru)}"
                if msg not in seen:
                    seen.add(msg)
                    warnings.append(msg)
    return tuple(warnings)


def build_personal_morning_briefing_html(
    *,
    user_name: str,
    snapshot: BrokerPortfolioSnapshot | None,
    global_quotes: Sequence[GlobalQuote],
    overnight_news: Sequence[NewsCluster],
    upcoming_events: Sequence[str],
    trading_date_str: str,
) -> str:
    """Compact 10-second personal morning briefing strictly tailored to held positions (/mybrief)."""
    greeting = f" · {html.escape(user_name)}" if user_name else ""
    if snapshot is None or not snapshot.positions:
        return (
            f"<b>🌅 Личный брифинг ({html.escape(trading_date_str)}){greeting}</b>\n"
            "• Портфель Т-Инвестиций не подключён или в нём нет открытых позиций.\n"
            "• Подключите Read-Only ключ в ЛС: <code>/connect</code>"
        )
    held = [p for p in snapshot.positions if p.instrument_type.lower() != "currency"]
    lines = [
        f"<b>🌅 Личный брифинг · {html.escape(trading_date_str)}{greeting}</b>",
        f"• Позиций в работе: <b>{len(held)}</b> · P&L портфеля: <b>{signed_float(snapshot.expected_yield_rub, 0, thousands=True)} ₽</b>".replace(",", " "),
    ]

    if global_quotes:
        key_syms = {"BZ=F": "Brent", "GC=F": "Золото", "NG=F": "Газ HH", "BTC-USD": "BTC"}
        q_parts = [
            f"{key_syms[q.symbol]} {signed_float(q.change_pct, 2)}%"
            for q in global_quotes
            if q.symbol in key_syms
            and not getattr(q, "market_closed", False)
            and q.change_pct is not None
        ]
        if q_parts:
            lines.append("• <b>Ночной фон:</b> " + " · ".join(q_parts))

    if upcoming_events:
        lines.append("\n<b>События на горизонте 3 дней:</b>")
        lines.extend(f"• {ev}" for ev in upcoming_events[:5])

    matched_news: list[tuple[str, NewsCluster]] = []
    seen_cids: set[str] = set()
    for c in overnight_news:
        if c.cluster_id in seen_cids:
            continue
        for pos in held:
            if any(position_matches_ticker(pos.ticker, nt) for nt in c.tickers):
                seen_cids.add(c.cluster_id)
                matched_news.append((pos.ticker, c))
                break
        if len(matched_news) >= 5:
            break

    if matched_news:
        lines.append("\n<b>Новости именно по вашим бумагам:</b>")
        for pt, c in matched_news:
            icon = "🟢" if c.sentiment == "POSITIVE" else ("🔴" if c.sentiment == "NEGATIVE" else "•")
            src_html = format_cluster_sources_html(c, max_sources=2, default_label="Источник" if c.url else "")
            src_suffix = f" <i>({src_html})</i>" if src_html else ""
            lines.append(f"{icon} <b>{html.escape(pt)}</b>: {html.escape(truncate_text_ellipsis(c.title, 160))}{src_suffix}")
    else:
        lines.append("\n• За ночь значимых новостей по вашим бумагам в 40 лентах не выходило.")

    now_hint = "Открытие основной сессии MOEX в 10:00 МСК — следите за первыми 15 мин."
    if datetime.now(tz=UTC).weekday() >= 5:
        now_hint = "Сегодня выходной — ликвидность понижена, учитывайте расширенный спред."
    lines.append(f"\n<i>{now_hint}</i>")
    return "\n".join(lines)
