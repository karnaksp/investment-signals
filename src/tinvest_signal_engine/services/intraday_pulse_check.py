"""Event-driven intraday MOEX pulse checks (silent when market is quiet)."""

from __future__ import annotations

import logging
import os
from typing import TYPE_CHECKING

from tinvest_signal_engine.adapters.global_quotes import YahooGlobalQuotesAdapter
from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
from tinvest_signal_engine.domain.market_regime import (
    MarketRegimeSnapshot,
    is_moex_holiday,
)
from tinvest_signal_engine.domain.us_market_calendar import (
    is_us_market_trading_day,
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
    slot: str = "post_open",
    send: bool = True,
    today_msk: date | None = None,
    ignore_holiday: bool = False,
) -> str | None:
    """Run one specialized event-driven check; silent on quiet days, Alerts topic with 0 buttons."""
    import json as _json
    from datetime import UTC, datetime, timedelta

    from tinvest_signal_engine.domain.intraday_checkpoints import (
        evaluate_post_open_checkpoint,
        evaluate_pre_us_checkpoint,
    )

    if send and not ignore_holiday and is_moex_holiday(today_msk):
        logger.info("Intraday pulse check skipped: official MOEX holiday (%s)", label)
        return None

    client = build_redis_client()
    msk_today = today_msk or (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    if slot == "pre_us" and not ignore_holiday and not is_us_market_trading_day(msk_today):
        logger.info("Intraday pre-US check skipped: US markets closed (%s, %s)", label, msk_today.isoformat())
        return None
    idem_key = f"checkpoint:sent:{msk_today.isoformat()}:{slot}"
    if send and client is not None and client.get(idem_key):
        logger.info("Intraday checkpoint %s already sent today; skipping duplicate", idem_key)
        return None

    snapshot = refresh_market_regime_once()
    quotes = RedisMarketRegimeStore(client).load_global_quotes() if client is not None else ()
    if not quotes:
        quotes_adapter = YahooGlobalQuotesAdapter()
        try:
            quotes = quotes_adapter.fetch_quotes()
        except Exception as exc:
            logger.debug("Yahoo quotes failed in intraday check: %s", exc)
            quotes = ()
        finally:
            quotes_adapter.close()

    moex_prices: dict[str, dict[str, float]] = {}
    calendar_events = ()
    if client is not None:
        if not quotes:
            quotes = RedisMarketRegimeStore(client).load_global_quotes()
        raw_p = client.get("market:moex:prices")
        if raw_p:
            try:
                p_txt = raw_p.decode("utf-8") if isinstance(raw_p, (bytes, bytearray)) else str(raw_p)
                parsed = _json.loads(p_txt)
                if isinstance(parsed, dict):
                    moex_prices = parsed
            except Exception:
                moex_prices = {}
        try:
            calendar_events = RedisMarketRegimeStore(client).load_calendar()
        except Exception:
            calendar_events = ()

    if slot == "pre_us":
        ext_quotes = ()
        cv_snapshot = None
        if client is not None:
            try:
                from tinvest_signal_engine.adapters.redis_global_venues import (
                    RedisGlobalVenueStore,
                )

                gv_store = RedisGlobalVenueStore(client)
                ext_quotes = gv_store.load_quotes()
                cv_snapshot = gv_store.load_snapshot()
            except Exception as exc:
                logger.debug("Pre-US global venues load skipped: %s", exc)
        cp = evaluate_pre_us_checkpoint(
            snapshot,
            global_quotes=quotes,
            calendar_events=calendar_events,
            today_date_iso=msk_today.isoformat(),
            external_quotes=ext_quotes,
            cross_venue_snapshot=cv_snapshot,
        )
    else:
        cp = evaluate_post_open_checkpoint(
            snapshot,
            global_quotes=quotes,
            moex_prices=moex_prices,
        )

    if cp is None:
        logger.info("Intraday check %s (%s): quiet market, staying silent", label, slot)
        return None

    html_msg = cp.body_html

    if send:
        from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client
        from tinvest_signal_engine.config import load_secret
        from tinvest_signal_engine.sinks import TelegramAlertSink

        token = (
            os.getenv("SESSION_ALERT_TELEGRAM_BOT_TOKEN")
            or load_secret("SESSION_ALERT_TELEGRAM_BOT_TOKEN", service_name="delivery_worker")
            or os.getenv("TELEGRAM_BOT_TOKEN")
            or load_secret("TELEGRAM_BOT_TOKEN", service_name="delivery_worker")
        )
        chat_id = (
            os.getenv("SESSION_ALERT_TELEGRAM_CHAT_ID")
            or load_secret("SESSION_ALERT_TELEGRAM_CHAT_ID", service_name="delivery_worker")
            or os.getenv("TELEGRAM_CHAT_ID")
            or load_secret("TELEGRAM_CHAT_ID", service_name="delivery_worker")
        )
        thread_raw = (
            os.getenv("SESSION_ALERT_TELEGRAM_MESSAGE_THREAD_ID")
            or load_secret("SESSION_ALERT_TELEGRAM_MESSAGE_THREAD_ID", service_name="delivery_worker")
            or os.getenv("TELEGRAM_MESSAGE_THREAD_ID")
            or load_secret("TELEGRAM_MESSAGE_THREAD_ID", service_name="delivery_worker")
        )
        message_thread_id = int(str(thread_raw).strip()) if thread_raw and str(thread_raw).strip() else None
        if token and chat_id:
            sink = TelegramAlertSink(
                bot_token=token,
                chat_id=chat_id,
                message_thread_id=message_thread_id,
                client=telegram_http_client(),
                attach_action_keyboard=False,
            )
            try:
                sink.send_message(html_msg)
                if client is not None:
                    client.set(idem_key, "1", ex=86_400)
            finally:
                sink.close()
    return html_msg
