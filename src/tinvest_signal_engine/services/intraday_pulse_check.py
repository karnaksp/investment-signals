"""Event-driven intraday MOEX pulse checks (silent when market is quiet)."""

from __future__ import annotations

import html
import logging
import os
from typing import TYPE_CHECKING

from tinvest_signal_engine.adapters.global_quotes import YahooGlobalQuotesAdapter
from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
from tinvest_signal_engine.domain.market_regime import (
    MarketRegimeSnapshot,
    format_market_compass_html,
    is_moex_holiday,
)
from tinvest_signal_engine.services.market_pulse import (
    build_redis_client,
    refresh_market_regime_once,
)

if TYPE_CHECKING:
    from datetime import date

logger = logging.getLogger(__name__)


def has_material_trigger(snapshot: MarketRegimeSnapshot) -> bool:
    """Return True only when an intraday update is genuinely worth sending."""
    if snapshot.imoex_change_pct is not None and abs(snapshot.imoex_change_pct) >= 1.0:
        return True
    if snapshot.rub_change_pct is not None and abs(snapshot.rub_change_pct) >= 0.8:
        return True
    for sym in ("GC=F", "SI=F", "BZ=F", "NG=F"):
        val = snapshot.commodity_impulses.get(sym)
        if val is not None and abs(val) >= 1.5:
            return True
    return "CBR_RATE_DAY" in snapshot.calendar_flags or "ROSSTAT_INFLATION_WED" in snapshot.calendar_flags


def run_intraday_check(
    *,
    label: str,
    send: bool = True,
    today_msk: date | None = None,
    ignore_holiday: bool = False,
) -> str | None:
    """Run one event-driven check; returns message HTML if sent, else None."""
    if send and not ignore_holiday and is_moex_holiday(today_msk):
        logger.info("Intraday pulse check skipped: official MOEX holiday (%s)", label)
        return None
    snapshot = refresh_market_regime_once()
    if not has_material_trigger(snapshot):
        logger.info("Intraday check %s: quiet market, staying silent", label)
        return None

    quotes_adapter = YahooGlobalQuotesAdapter()
    try:
        quotes = quotes_adapter.fetch_quotes()
    except Exception as exc:
        logger.debug("Yahoo quotes failed in intraday check: %s", exc)
        quotes = ()
    finally:
        quotes_adapter.close()

    client = build_redis_client()
    if client is not None and not quotes:
        quotes = RedisMarketRegimeStore(client).load_global_quotes()

    html_msg = f"<b>{html.escape(label)}</b>\n\n" + format_market_compass_html(snapshot, global_quotes=quotes)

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
                sink.send_message(html_msg)
            finally:
                sink.close()
    return html_msg
