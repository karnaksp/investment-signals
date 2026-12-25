"""Service orchestrating MOEX FORTS positioning refresh, /oi views, and morning Telegram digest."""

from __future__ import annotations

import logging
from dataclasses import replace as _dc_replace
from datetime import UTC, date, datetime, timedelta
from typing import Any

from tinvest_signal_engine.adapters.moex_forts_positioning import (
    ClickHouseFortsPositioningStore,
    RedisFortsPositioningStore,
    fetch_moex_forts_positioning,
)
from tinvest_signal_engine.domain.moex_forts_positioning import (
    FORTS_ZSCORE_WINDOW_DAYS,
    FortsPositioningSnapshot,
    covered_oi_tickers_hint,
    format_oi_overview_html,
    format_oi_ticker_html,
    resolve_positioning_for_ticker,
    resolve_positioning_zscores_for_ticker,
)

logger = logging.getLogger(__name__)


def refresh_forts_positioning_once(
    rc: Any | None = None,
    *,
    ch_store: ClickHouseFortsPositioningStore | None = None,
    target_date: date | None = None,
) -> FortsPositioningSnapshot | None:
    """Fetch MOEX OpenOptionService positioning for all RU equity/index/commodity/FX futures and persist."""
    from tinvest_signal_engine.services.market_pulse import build_redis_client

    redis_client = rc if rc is not None else build_redis_client()
    snapshot = fetch_moex_forts_positioning(target_date=target_date)
    if snapshot is None:
        return None
    try:
        ch = ch_store if ch_store is not None else ClickHouseFortsPositioningStore()
        ch.upsert_snapshot(snapshot)
        stats_map = ch.load_rolling_zscores(window=FORTS_ZSCORE_WINDOW_DAYS)
        if stats_map:
            snapshot = _dc_replace(snapshot, stats_60d=tuple(stats_map.values()))
    except Exception as exc:
        logger.warning("Failed saving FORTS positioning / Z-scores with ClickHouse: %s", exc)
    if redis_client is not None:
        try:
            RedisFortsPositioningStore(redis_client).save(snapshot)
        except Exception as exc:
            logger.warning("Failed saving FORTS positioning to Redis: %s", exc)
    return snapshot


def build_oi_card_or_html(
    rc: Any | None = None,
    ticker: str = "",
) -> tuple[bytes | None, str, dict[str, object] | None]:
    """Return ``(png_or_none, html_text, reply_markup)`` for ``/oi [TICKER]``."""
    from tinvest_signal_engine.adapters.visual_cards import render_forts_positioning_png
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_signal_action_keyboard,
    )
    from tinvest_signal_engine.services.market_pulse import build_redis_client

    redis_client = rc if rc is not None else build_redis_client()
    snapshot = RedisFortsPositioningStore(redis_client).load() if redis_client is not None else None
    if snapshot is None:
        snapshot = refresh_forts_positioning_once(redis_client)
    if snapshot is None:
        return (
            None,
            "<b>👥 Позиции MOEX (/oi)</b>\n• Данные OpenOptionService временно недоступны. Попробуйте позже.",
            None,
        )

    clean = str(ticker or "").strip().upper()
    if clean:
        pos = resolve_positioning_for_ticker(snapshot, clean)
        if pos is None:
            hint = covered_oi_tickers_hint()
            return (
                None,
                (
                    f"<b>👥 Позиции MOEX · {clean}</b>\n"
                    f"• По тикеру <code>{clean}</code> нет фьючерсных данных OpenOptionService на MOEX.\n"
                    f"• Доступны: {hint}."
                ),
                None,
            )
        kb = build_signal_action_keyboard(clean)
        z_scores = resolve_positioning_zscores_for_ticker(snapshot, clean)
        return None, format_oi_ticker_html(pos, requested_ticker=clean, z_scores=z_scores), kb

    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_forts_positioning_png(snapshot, updated_label=f"обновлено {now_msk}")
    caption = format_oi_overview_html(snapshot)
    return png, caption, None


def publish_morning_forts_positioning_digest(
    rc: Any | None = None,
    *,
    send: bool = True,
) -> dict[str, object]:
    """Refresh RU FORTS positioning and publish the morning Dark Pro card once per trade_date."""
    from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client
    from tinvest_signal_engine.adapters.telegram_command_replies import send_photo_bytes
    from tinvest_signal_engine.services.market_pulse import build_redis_client
    from tinvest_signal_engine.services.shadow_evaluator import (
        _resolve_breaking_news_telegram_target,
    )

    redis_client = rc if rc is not None else build_redis_client()
    snapshot = refresh_forts_positioning_once(redis_client)
    if snapshot is None:
        return {"status": "unavailable", "sent": False, "items": 0}

    store = RedisFortsPositioningStore(redis_client) if redis_client is not None else None
    if not send:
        return {"status": "dry_run", "sent": False, "trade_date": snapshot.trade_date, "items": len(snapshot.items)}
    if store is not None and store.is_digest_sent(snapshot.trade_date):
        return {"status": "already_sent", "sent": False, "trade_date": snapshot.trade_date, "items": len(snapshot.items)}

    token, chat_id, thread_id = _resolve_breaking_news_telegram_target()
    if not token or not chat_id:
        return {"status": "no_target", "sent": False, "trade_date": snapshot.trade_date, "items": len(snapshot.items)}

    png, caption, _ = build_oi_card_or_html(redis_client, "")
    if png is None:
        return {"status": "render_failed", "sent": False, "trade_date": snapshot.trade_date, "items": len(snapshot.items)}

    client = telegram_http_client()
    try:
        ok = send_photo_bytes(
            client,
            token,
            chat_id=chat_id,
            png_bytes=png,
            caption=caption,
            message_thread_id=thread_id,
            disable_notification=True,
        )
    finally:
        client.close()

    if ok and store is not None:
        store.mark_digest_sent(snapshot.trade_date)
    return {
        "status": "sent" if ok else "send_failed",
        "sent": bool(ok),
        "trade_date": snapshot.trade_date,
        "items": len(snapshot.items),
    }
