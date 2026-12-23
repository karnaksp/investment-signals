"""Pre-Market Briefing service ('Утренний компас сессии') built from real live data."""

from __future__ import annotations

import argparse
import html
import logging
import os
from datetime import UTC, date, datetime, timedelta

from tinvest_signal_engine.adapters.global_quotes import YahooGlobalQuotesAdapter
from tinvest_signal_engine.adapters.moex_calendar import MoexCalendarAdapter
from tinvest_signal_engine.adapters.news_provider import RssNewsProvider
from tinvest_signal_engine.adapters.signal_llm_factory import get_global_llm_service
from tinvest_signal_engine.domain.market_regime import GlobalQuote, is_moex_holiday
from tinvest_signal_engine.domain.signal_llm import (
    NewsArticle,
    PreMarketBriefingContext,
    format_premarket_briefing_html,
)
from tinvest_signal_engine.domain.text_utils import truncate_text_ellipsis

logger = logging.getLogger(__name__)

DEFAULT_TRACKED_EQUITIES: tuple[str, ...] = (
    "SBER", "GAZP", "LKOH", "ROSN", "NVTK", "PLZL", "GMKN", "T", "YDEX", "VTBR", "TATN", "MOEX",
)


def _fmt_pct_2(val: float) -> str:
    """Format signed percentage without negative zero."""
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def _format_quote_line(quote: GlobalQuote | None, fallback: str) -> str:
    if quote is None:
        return fallback
    if quote.change_pct is not None:
        return f"{quote.label_ru}: {quote.price:.2f} ({_fmt_pct_2(quote.change_pct)})"
    return f"{quote.label_ru}: {quote.price:.2f}"


def _load_overnight_news() -> tuple[NewsArticle, ...]:
    """Read ranked high-impact clusters from Redis NewsHub first; fallback to verified RSS."""
    try:
        from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore
        from tinvest_signal_engine.domain.news_intelligence import clean_news_headline
        from tinvest_signal_engine.domain.telegram_commands import rank_diverse_news
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        client = build_redis_client()
        if client is not None:
            hub = RedisNewsHubStore(client)
            clusters = list(hub.recent_clusters(limit=80, min_impact=0))
            if clusters:
                clusters = rank_diverse_news(
                    clusters,
                    limit=10,
                    max_per_lead=1,
                    max_per_category=2,
                )  # type: ignore[assignment]
                return tuple(
                    NewsArticle(
                        title=clean_news_headline(c.title),
                        summary=c.summary,
                        source=", ".join(c.sources),
                        url=c.url,
                        published_at=c.published_at.isoformat(),
                        source_urls=c.source_urls,
                    )
                    for c in clusters[:10]
                )
    except Exception as exc:
        logger.debug("NewsHub unavailable for premarket briefing: %s", exc)

    provider = RssNewsProvider(
        rss_urls=(
            "https://www.vedomosti.ru/rss/rubric/economics.xml",
            "https://www.vedomosti.ru/rss/rubric/finance.xml",
            "https://smart-lab.ru/news/rss/",
            "https://www.finam.ru/analysis/conews/rsspoint/",
            "https://1prime.ru/export/rss2/index.xml",
            "https://www.cbr.ru/rss/eventrss",
            "https://www.interfax.ru/rss.asp",
        )
    )
    try:
        return provider.get_recent_news("IMOEX", max_age_hours=16, limit=6)
    finally:
        provider.close()


def build_premarket_context(
    *,
    trading_date: str | None = None,
    quotes: tuple[GlobalQuote, ...] | None = None,
) -> PreMarketBriefingContext:
    """Assemble pre-market briefing strictly from real quotes, calendar, and news."""
    now = datetime.now(tz=UTC)
    msk_now = now + timedelta(hours=3)
    date_str = trading_date or msk_now.strftime("%Y-%m-%d")

    if quotes is None:
        quote_adapter = YahooGlobalQuotesAdapter()
        try:
            quotes = quote_adapter.fetch_quotes()
        except Exception as exc:
            logger.debug("Yahoo global quotes unavailable for premarket briefing: %s", exc)
            quotes = ()
        finally:
            quote_adapter.close()
        if not quotes:
            try:
                from tinvest_signal_engine.adapters.redis_market_regime import (
                    RedisMarketRegimeStore,
                )
                from tinvest_signal_engine.services.market_pulse import (
                    build_redis_client,
                )

                rc = build_redis_client()
                if rc is not None:
                    quotes = tuple(RedisMarketRegimeStore(rc).load_global_quotes())
            except Exception as exc:
                logger.debug("Redis global quotes fallback failed: %s", exc)

    by_symbol = {q.symbol: q for q in quotes}
    brent = by_symbol.get("BZ=F")
    gold = by_symbol.get("GC=F")
    hsi = by_symbol.get("^HSI")
    n225 = by_symbol.get("^N225")
    es = by_symbol.get("ES=F")

    asia_parts = [
        _format_quote_line(n225, "") if n225 else "",
        _format_quote_line(hsi, "") if hsi else "",
    ]
    asia_sentiment = "; ".join(p for p in asia_parts if p) or "Данные по Азии временно недоступны"
    us_futures_sentiment = _format_quote_line(es, "Данные по фьючерсам США временно недоступны")

    overnight_news = _load_overnight_news()

    calendar_adapter = MoexCalendarAdapter(tracked_tickers=DEFAULT_TRACKED_EQUITIES)
    try:
        cal_events = calendar_adapter.fetch_events(at=now)
    finally:
        calendar_adapter.close()

    today_str = msk_now.date().isoformat()
    corporate_events = tuple(
        f"{ev.event_date}: {ev.title_ru}"
        for ev in cal_events
        if ev.category == "DIVIDEND"
    )[:6]
    macro_events = tuple(
        (f"{ev.time_msk} МСК — " if ev.time_msk else f"{ev.event_date} — ") + ev.title_ru
        for ev in cal_events
        if ev.category in {"CBR", "ROSSTAT", "TAX", "MACRO"} and ev.event_date >= today_str
    )[:6]

    return PreMarketBriefingContext(
        trading_date=date_str,
        brent_price=round(brent.price, 2) if brent else None,
        brent_change_pct=round(brent.change_pct, 2) if (brent and brent.change_pct is not None) else None,
        gold_price=round(gold.price, 2) if gold else None,
        gold_change_pct=round(gold.change_pct, 2) if (gold and gold.change_pct is not None) else None,
        asia_sentiment=asia_sentiment,
        us_futures_sentiment=us_futures_sentiment,
        overnight_news=overnight_news,
        corporate_events=corporate_events,
        macro_events=macro_events,
    )


def run_premarket_briefing(
    *,
    preview: bool = False,
    send: bool = False,
    today_msk: date | None = None,
    ignore_holiday: bool = False,
) -> str | None:
    if send and not preview and not ignore_holiday and is_moex_holiday(today_msk):
        logger.info("Premarket briefing skipped: official MOEX holiday")
        return None
    context = build_premarket_context()
    llm_service = get_global_llm_service()
    html_content: str | None = None

    if llm_service:
        result = llm_service.generate_premarket_briefing(context)
        if result:
            html_content = format_premarket_briefing_html(result)
            if html_content and isinstance(context.overnight_news, (tuple, list)):
                from tinvest_signal_engine.domain.news_intelligence import (
                    clean_news_headline,
                    format_news_article_sources_html,
                    is_safe_http_url,
                )

                src_lines: list[str] = []
                for n in context.overnight_news:
                    if not is_safe_http_url(getattr(n, "url", "")):
                        continue
                    src_html = format_news_article_sources_html(n, max_sources=2)
                    if src_html and "<a href=" in src_html:
                        src_lines.append(
                            f"• {html.escape(truncate_text_ellipsis(clean_news_headline(n.title), 110))} <i>({src_html})</i>"
                        )
                    if len(src_lines) >= 3:
                        break
                if src_lines:
                    html_content += "\n\n<b>Первоисточники:</b>\n" + "\n".join(src_lines)
        else:
            logger.warning("LLM briefing failed; falling back to deterministic summary")

    if not html_content:
        # Deterministic zero-token fallback so briefing never fails silently
        lines = [f"<b>Утренний обзор сессии · {html.escape(context.trading_date)}</b>"]
        if context.brent_price is not None:
            chg = f" ({_fmt_pct_2(context.brent_change_pct)})" if context.brent_change_pct is not None else ""
            lines.append(f"• <b>Brent:</b> ${context.brent_price:.2f}{chg}")
        if context.gold_price is not None:
            chg = f" ({_fmt_pct_2(context.gold_change_pct)})" if context.gold_change_pct is not None else ""
            lines.append(f"• <b>Золото:</b> ${context.gold_price:.2f}{chg}")
        lines.append(f"• <b>Азия:</b> {html.escape(context.asia_sentiment)}")
        lines.append(f"• <b>Фьючерсы США:</b> {html.escape(context.us_futures_sentiment)}")
        if context.corporate_events:
            lines.append("\n<b>Корпоративные события:</b>")
            lines.extend(f"• {html.escape(ev)}" for ev in context.corporate_events)
        if context.macro_events:
            lines.append("\n<b>Макрокалендарь:</b>")
            lines.extend(f"• {html.escape(ev)}" for ev in context.macro_events)
        if context.overnight_news:
            from tinvest_signal_engine.domain.news_intelligence import (
                clean_news_headline,
                format_news_article_sources_html,
            )

            lines.append("\n<b>Ночной фон:</b>")
            for n in context.overnight_news[:4]:
                src_html = format_news_article_sources_html(n, max_sources=2)
                src_suffix = f" <i>({src_html})</i>" if src_html else ""
                lines.append(f"• {html.escape(clean_news_headline(n.title))}{src_suffix}")
        html_content = "\n".join(lines)

    # Append real PDH/PDL key levels from Redis when available (0 LLM tokens)
    try:
        import json as _json

        from tinvest_signal_engine.adapters.redis_trader_profile import (
            RedisTraderProfileStore,
        )
        from tinvest_signal_engine.domain.key_levels import format_key_levels_html
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        rc = build_redis_client()
        if rc is not None:
            raw_lvl = rc.get("market:moex:levels")
            if raw_lvl:
                lvl_map = _json.loads(raw_lvl.decode("utf-8") if isinstance(raw_lvl, (bytes, bytearray)) else str(raw_lvl))
                if isinstance(lvl_map, dict) and lvl_map:
                    prof = RedisTraderProfileStore(rc).load()
                    html_content = (html_content or "") + "\n\n" + format_key_levels_html(lvl_map, priority_tickers=prof.watchlist)
    except Exception as exc:
        logger.debug("Premarket key levels skipped: %s", exc)

    if html_content and len(html_content) > 4096:
        from tinvest_signal_engine.adapters.telegram_command_replies import (
            _safe_truncate_html,
        )

        html_content = _safe_truncate_html(html_content, 4096)

    if preview or not send:
        print("=== ПРЕМАРКЕТ-БРИФИНГ ===")
        print(html_content)
        print("========================")

    if send:
        from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client
        from tinvest_signal_engine.config import load_secret
        from tinvest_signal_engine.sinks import TelegramAlertSink

        token = os.getenv("TELEGRAM_BOT_TOKEN") or load_secret("TELEGRAM_BOT_TOKEN", service_name="delivery_worker")
        chat_id = os.getenv("TELEGRAM_CHAT_ID") or load_secret("TELEGRAM_CHAT_ID", service_name="delivery_worker")
        thread_raw = os.getenv("TELEGRAM_MESSAGE_THREAD_ID") or load_secret("TELEGRAM_MESSAGE_THREAD_ID", service_name="delivery_worker")
        message_thread_id = int(str(thread_raw).strip()) if thread_raw and str(thread_raw).strip() else None

        if token and chat_id:
            sink = TelegramAlertSink(
                bot_token=token,
                chat_id=chat_id,
                message_thread_id=message_thread_id,
                client=telegram_http_client(),
            )
            try:
                sink.send_message(html_content)
                logger.info("Pre-market briefing delivered to Telegram chat %s", chat_id)
            finally:
                sink.close()
        else:
            logger.warning("Telegram credentials not configured; briefing generated but not sent")

    return html_content


def main() -> None:
    parser = argparse.ArgumentParser(description="Pre-market morning briefing generator")
    parser.add_argument("--preview", action="store_true", help="Print briefing to stdout")
    parser.add_argument("--send", action="store_true", help="Send briefing to Telegram")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO)
    run_premarket_briefing(preview=args.preview or not args.send, send=args.send)


if __name__ == "__main__":
    main()
