"""Trade Desk Copilot service: interactive CLI and Telegram background listener."""

from __future__ import annotations

import argparse
import contextlib
import html
import logging
import os
import re
import signal
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

from tinvest_signal_engine.adapters.gemini_trader import GeminiTraderCopilotAdapter
from tinvest_signal_engine.adapters.internet_news_search import (
    GoogleNewsRssSearchAdapter,
)
from tinvest_signal_engine.adapters.market_data_provider import (
    CompositeMarketDataProvider,
)
from tinvest_signal_engine.adapters.redis_copilot_memory import (
    RedisCopilotMemoryStore,
    StoredChatMessage,
    build_default_redis_copilot_memory,
    strip_html_for_memory,
)
from tinvest_signal_engine.application.trader_copilot import (
    TraderCopilotUseCase,
    extract_ticker_from_text,
)
from tinvest_signal_engine.config import load_secret
from tinvest_signal_engine.domain.trader_copilot import (
    DialogueMessage,
    TraderDeskQuery,
    format_trader_response_html,
)

logger = logging.getLogger(__name__)


def _fetch_single_ticker_price_fallback(raw_ticker: str) -> tuple[str, float] | None:
    """Fail-open single-ticker ClickHouse price lookup used only on Redis cache miss."""
    from tinvest_signal_engine.config import load_secret
    from tinvest_signal_engine.services.market_pulse import ClickHouseMoexStatsAdapter

    ch_url = (os.getenv("CLICKHOUSE_HTTP_URL") or "").strip()
    ch_pass = ""
    try:
        ch_pass = (
            os.getenv("CLICKHOUSE_PASSWORD")
            or load_secret("CLICKHOUSE_PASSWORD", service_name="delivery_worker")
            or ""
        ).strip()
    except Exception:
        ch_pass = (os.getenv("CLICKHOUSE_PASSWORD") or "").strip()
    if not (ch_url and ch_pass):
        return None
    ch_user = (os.getenv("CLICKHOUSE_USERNAME") or os.getenv("CLICKHOUSE_USER") or "investment_signals").strip()
    ch_db = (os.getenv("CLICKHOUSE_DATABASE") or os.getenv("CLICKHOUSE_DB") or "signal_engine").strip()
    adapter = ClickHouseMoexStatsAdapter(
        base_url=ch_url,
        database=ch_db,
        username=ch_user,
        password=ch_pass,
        timeout_seconds=2.0,
    )
    try:
        return adapter.fetch_latest_price_for_ticker(raw_ticker)
    except Exception as exc:
        logger.debug("Single-ticker fallback error for %s: %s", raw_ticker, exc)
        return None
    finally:
        adapter.close()


def _resolve_ticker_price_for_cmd(
    raw_ticker: str,
    moex_prices: dict[str, Any],
) -> tuple[str, float] | None:
    from tinvest_signal_engine.domain.futures_expiration import lookup_moex_record

    hit = lookup_moex_record(raw_ticker, moex_prices)
    if hit is not None:
        key, rec = hit
        px = float(rec.get("last") or 0.0) if isinstance(rec, dict) else 0.0
        if px > 0:
            return key.split("_", 1)[0].upper(), px
    return _fetch_single_ticker_price_fallback(raw_ticker)

_RECENT_MESSAGES: dict[int, dict[str, Any]] = {}
_CHAT_HISTORY: dict[int | str, list[int]] = {}
_COPILOT_MEMORY_HOLDER: list[RedisCopilotMemoryStore | None] = [None]
_CATALOG_HTML_CACHE: list[Any] = [0.0, ""]


def _get_copilot_memory() -> RedisCopilotMemoryStore:
    store = _COPILOT_MEMORY_HOLDER[0]
    if store is None:
        store = build_default_redis_copilot_memory()
        _COPILOT_MEMORY_HOLDER[0] = store
    return store


def _record_message(
    msg_id: int,
    chat_id: int | str,
    text: str,
    user_name: str,
    *,
    is_bot: bool,
    reply_to_id: int | None,
    user_id: int | None = None,
    command: str | None = None,
    ticker: str | None = None,
    card_summary: str | None = None,
) -> None:
    clean_text = strip_html_for_memory(text, max_len=1400) if is_bot else str(text or "")
    _RECENT_MESSAGES[msg_id] = {
        "text": clean_text,
        "user_name": user_name,
        "user_id": user_id,
        "is_bot": is_bot,
        "reply_to_id": reply_to_id,
        "command": command,
        "ticker": ticker,
        "card_summary": card_summary,
        "timestamp": time.time(),
    }
    if len(_RECENT_MESSAGES) > 300:
        oldest_id = next(iter(_RECENT_MESSAGES))
        _RECENT_MESSAGES.pop(oldest_id, None)

    if len(_CHAT_HISTORY) > 200:
        oldest_chat = next(iter(_CHAT_HISTORY))
        _CHAT_HISTORY.pop(oldest_chat, None)
    hist = _CHAT_HISTORY.pop(chat_id, [])
    _CHAT_HISTORY[chat_id] = hist
    if msg_id not in hist:
        hist.append(msg_id)
        if len(hist) > 40:
            hist.pop(0)

    _get_copilot_memory().record(
        StoredChatMessage(
            message_id=int(msg_id),
            chat_id=str(chat_id),
            user_id=user_id,
            user_name=user_name,
            is_bot=is_bot,
            reply_to_id=int(reply_to_id) if reply_to_id is not None else None,
            command=command,
            ticker=ticker,
            text=clean_text,
            card_summary=strip_html_for_memory(card_summary, max_len=600) if card_summary else None,
            ts=time.time(),
        )
    )


def _record_audience_event(
    *,
    event_type: str,
    user_id: int | str | None = None,
    chat_type: str = "group",
    thread_id: int | None = None,
    name: str = "",
    ticker: str = "",
    count: int = 1,
) -> None:
    """Best-effort anonymized audience engagement tracking in Redis."""
    try:
        from tinvest_signal_engine.adapters.redis_audience_analytics import (
            RedisAudienceAnalyticsStore,
        )
        from tinvest_signal_engine.domain.audience_analytics import (
            AudienceEvent,
            hash_telegram_user_id,
        )
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        rc = build_redis_client()
        if rc is None:
            return
        chat_scope = "private" if chat_type == "private" else "group"
        tid = int(thread_id) if thread_id is not None else None
        RedisAudienceAnalyticsStore(rc).record_event(
            AudienceEvent(
                ts=time.time(),
                event_type=event_type,
                user_hash=hash_telegram_user_id(user_id),
                chat_scope=chat_scope,
                thread_id=tid,
                name=name,
                ticker=ticker,
                count=count,
            )
        )
    except Exception as exc:
        logger.debug("Audience event record failed: %s", type(exc).__name__)


def _sync_audience_presence(
    *,
    bot_token: str,
    command_chat_id: str | int | None,
    trust_env: bool,
) -> None:
    """Poll Bot API member count, public t.me online count, and optional channel views."""
    if not command_chat_id:
        return
    try:
        from tinvest_signal_engine.adapters.redis_audience_analytics import (
            RedisAudienceAnalyticsStore,
            collect_telegram_audience_presence,
        )
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        rc = build_redis_client()
        if rc is None:
            return
        store = RedisAudienceAnalyticsStore(rc)
        existing_meta = store.load_meta()
        broadcast_channel = str(existing_meta.get("broadcast_channel") or "")
        snap = collect_telegram_audience_presence(
            bot_token=bot_token,
            chat_id=command_chat_id,
            broadcast_channel=broadcast_channel,
            trust_env=trust_env,
        )
        if snap["meta"]:
            store.save_meta(snap["meta"])
        if snap["point"] is not None:
            store.record_presence(snap["point"])
        if snap["post_views_channel"] and snap["post_views"]:
            store.save_post_views(
                channel=snap["post_views_channel"],
                posts=snap["post_views"],
            )
    except Exception as exc:
        logger.debug("Audience presence sync failed: %s", type(exc).__name__)


def _probe_due_post_impacts(*, trust_env: bool) -> None:
    """Measure +3m / +10m online deltas when outbound topic posts are inside their probe window."""
    try:
        from tinvest_signal_engine.adapters.redis_audience_analytics import (
            RedisAudienceAnalyticsStore,
            scrape_public_online_count,
        )
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        rc = build_redis_client()
        if rc is None:
            return
        store = RedisAudienceAnalyticsStore(rc)
        if not store.has_due_post_impacts():
            return
        username = str(store.load_meta().get("chat_username") or "")
        if not username:
            return
        online = scrape_public_online_count(username, trust_env=trust_env)
        if online is not None:
            store.update_due_post_impacts(current_online=online)
    except Exception as exc:
        logger.debug("Post impact online probe failed: %s", type(exc).__name__)


def _is_chat_member_active(member_obj: dict[str, Any] | None) -> bool:
    if not isinstance(member_obj, dict):
        return False
    status = str(member_obj.get("status") or "").lower()
    if status in {"creator", "administrator", "member"}:
        return True
    if status == "restricted":
        return bool(member_obj.get("is_member", True))
    return False


def _record_outgoing_bot_event(event: dict[str, Any]) -> None:
    msg_id = event.get("message_id")
    chat_id = event.get("chat_id")
    if not msg_id or chat_id is None:
        return
    raw_text = str(event.get("text_or_caption") or "")
    cmd = event.get("command")
    ticker = event.get("ticker")
    card_summary = event.get("card_summary")
    if not card_summary and event.get("is_photo") and raw_text:
        card_summary = strip_html_for_memory(raw_text, max_len=600)
    if not ticker and raw_text:
        plain = strip_html_for_memory(raw_text, max_len=400)
        # Only infer ticker for non-calculator cards
        if not cmd or str(cmd).lstrip("/").lower() in {
            "chart", "compare", "spread", "pivot", "atr", "snap", "news", "div", "fee", "avg", "pnl", "check", "sig:ask",
        }:
            ticker = extract_ticker_from_text(plain)
    _record_message(
        msg_id=int(msg_id),
        chat_id=chat_id,
        text=raw_text,
        user_name="Деск",
        is_bot=True,
        reply_to_id=event.get("reply_to_id"),
        command=str(cmd) if cmd else None,
        ticker=str(ticker) if ticker else None,
        card_summary=str(card_summary) if card_summary else None,
    )


def _seed_reply_message_if_missing(chat_id: int | str, msg_dict: dict[str, Any] | None) -> None:
    if not msg_dict or "message_id" not in msg_dict:
        return
    r_id = int(msg_dict["message_id"])
    nested_reply = msg_dict.get("reply_to_message")
    nested_id = int(nested_reply["message_id"]) if isinstance(nested_reply, dict) and nested_reply.get("message_id") else None
    if isinstance(nested_reply, dict) and nested_id is not None:
        _seed_reply_message_if_missing(chat_id, nested_reply)
    # Preserve richer stored Redis record if we already captured the bot card/reply
    if _get_copilot_memory().get(chat_id, r_id) is not None:
        return
    r_user = msg_dict.get("from", {}) or {}
    r_is_bot = bool(r_user.get("is_bot"))
    r_name = r_user.get("username") or r_user.get("first_name") or ("Деск" if r_is_bot else "Участник")
    r_text = str(msg_dict.get("text") or msg_dict.get("caption") or "").strip()
    _record_message(
        msg_id=r_id,
        chat_id=chat_id,
        text=r_text,
        user_name=r_name,
        user_id=r_user.get("id"),
        is_bot=r_is_bot,
        reply_to_id=nested_id,
    )


def _build_dialogue_chain(
    chat_id: int | str,
    current_msg_id: int,
    reply_to_dict: dict[str, Any] | None,
) -> tuple[DialogueMessage, ...]:
    _seed_reply_message_if_missing(chat_id, reply_to_dict)
    mem = _get_copilot_memory()
    start_reply_id: int | None = None
    if reply_to_dict and "message_id" in reply_to_dict:
        start_reply_id = int(reply_to_dict["message_id"])
    else:
        curr_rec = mem.get(chat_id, current_msg_id)
        if curr_rec is not None:
            start_reply_id = curr_rec.reply_to_id
    stored_chain = mem.build_reply_chain(chat_id, start_reply_id, max_depth=6)
    dialogue: list[DialogueMessage] = []
    for rec in stored_chain[-5:]:
        role = "trader" if rec.is_bot else "user"
        body = rec.text or rec.card_summary or ""
        if not body and rec.command:
            body = f"Карточка команды {rec.command}"
        if body:
            dialogue.append(
                DialogueMessage(
                    role=role,
                    text=body,
                    user_name=rec.user_name or ("Деск" if rec.is_bot else "Участник"),
                )
            )
    return tuple(dialogue)


def _resolve_reply_context(
    chat_id: int | str,
    reply_to_dict: dict[str, Any] | None,
) -> tuple[str | None, str | None, str | None, str | None]:
    """Return (reply_to_text, reply_meta_command, reply_meta_ticker, reply_rich_context)."""
    if not reply_to_dict:
        return None, None, None, None
    _seed_reply_message_if_missing(chat_id, reply_to_dict)
    raw_text = str(reply_to_dict.get("text") or reply_to_dict.get("caption") or "").strip() or None
    r_id = reply_to_dict.get("message_id")
    stored = _get_copilot_memory().get(chat_id, int(r_id)) if r_id is not None else None
    if stored is None:
        return raw_text, None, None, raw_text
    rich_parts: list[str] = []
    if stored.command:
        rich_parts.append(f"Команда/источник: {stored.command}")
    if stored.ticker:
        rich_parts.append(f"Инструмент: {stored.ticker}")
    if stored.card_summary and stored.card_summary != stored.text:
        rich_parts.append(f"Сводка карточки: {stored.card_summary}")
    if stored.text:
        rich_parts.append(stored.text)
    elif raw_text:
        rich_parts.append(raw_text)
    rich_ctx = "\n".join(rich_parts).strip() or raw_text
    return raw_text or stored.text or None, stored.command, stored.ticker, rich_ctx


def build_copilot_use_case(*, api_key: str | None = None) -> TraderCopilotUseCase:
    effective_key = api_key or os.getenv("GEMINI_API_KEY") or load_secret("GEMINI_API_KEY")
    if not effective_key:
        raise ValueError("GEMINI_API_KEY is required for Trade Desk Copilot")

    from tinvest_signal_engine.adapters.signal_catalog_provider import (
        LiveSignalCatalogProvider,
    )

    copilot_model = (
        os.getenv("GEMINI_COPILOT_MODEL")
        or os.getenv("GEMINI_ANALYZER_MODEL")
        or "gemini-pro-latest"
    ).strip()
    llm_adapter = GeminiTraderCopilotAdapter(api_key=effective_key, model=copilot_model)
    market_provider = CompositeMarketDataProvider()
    news_search = GoogleNewsRssSearchAdapter()
    signal_catalog_provider = LiveSignalCatalogProvider()

    return TraderCopilotUseCase(
        llm=llm_adapter,
        market_data=market_provider,
        news_search=news_search,
        signal_catalog=signal_catalog_provider,
    )


_CATALOG_PROVIDER_HOLDER: list[Any] = [None]


def _get_shared_signal_catalog_provider() -> Any:
    provider = _CATALOG_PROVIDER_HOLDER[0]
    if provider is None:
        from tinvest_signal_engine.adapters.signal_catalog_provider import (
            LiveSignalCatalogProvider,
        )

        provider = LiveSignalCatalogProvider()
        _CATALOG_PROVIDER_HOLDER[0] = provider
    return provider


def _render_zero_token_command(command: str, full_text: str = "") -> str:
    """Serve instant Russian HTML market/health/profile snapshots from Redis with 0 LLM tokens."""
    import json

    from tinvest_signal_engine.adapters.news_hub import (
        KEY_CLUSTERS_ZSET,
        RedisNewsHubStore,
    )
    from tinvest_signal_engine.adapters.redis_llm_budget import RedisLlmBudgetStore
    from tinvest_signal_engine.adapters.redis_market_regime import (
        RedisMarketRegimeStore,
    )
    from tinvest_signal_engine.adapters.redis_trader_profile import (
        RedisTraderProfileStore,
    )
    from tinvest_signal_engine.domain.key_levels import (
        format_key_levels_html,
        format_metals_parity_html,
    )
    from tinvest_signal_engine.domain.telegram_commands import (
        format_calendar_command_html,
        format_health_command_html,
        format_metals_command_html,
        format_rub_command_html,
        format_shadow_command_html,
        render_market_command_html,
    )
    from tinvest_signal_engine.domain.trader_profile import (
        apply_pos_command,
        apply_risk_command,
        apply_watch_command,
    )
    from tinvest_signal_engine.services.market_pulse import build_redis_client

    parts = (full_text or "").strip().split(maxsplit=1)
    args = parts[1].strip() if len(parts) > 1 else ""

    if command == "/catalog":
        from tinvest_signal_engine.domain.signal_catalog import (
            format_signal_catalog_html,
        )

        now_mono = time.monotonic()
        if not args and _CATALOG_HTML_CACHE[1] and (now_mono - _CATALOG_HTML_CACHE[0]) <= 60.0:
            return _CATALOG_HTML_CACHE[1]
        catalog_entries = _get_shared_signal_catalog_provider().get_active_catalog()
        rendered = format_signal_catalog_html(catalog_entries, filter_query=args)
        if not args:
            _CATALOG_HTML_CACHE[0] = now_mono
            _CATALOG_HTML_CACHE[1] = rendered
        return rendered

    rc = build_redis_client()
    if rc is None:
        return "<b>Сервис временно без Redis-кэша</b>\nПовторите команду через минуту."

    def _load_dict(key: str) -> dict[str, Any]:
        raw = rc.get(key)
        if not raw:
            return {}
        try:
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            data = json.loads(text)
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    regime_store = RedisMarketRegimeStore(rc)
    regime = regime_store.load_regime()
    raw_quotes = regime_store.load_global_quotes()
    try:
        from tinvest_signal_engine.adapters.redis_global_venues import (
            RedisGlobalVenueStore,
        )
        from tinvest_signal_engine.domain.market_regime import (
            apply_commodity_spot_overlay,
        )

        quotes = apply_commodity_spot_overlay(
            raw_quotes,
            RedisGlobalVenueStore(rc).load_quotes(),
            now=datetime.now(tz=UTC),
        )
    except Exception:
        quotes = raw_quotes
    moex_prices = _load_dict("market:moex:prices")
    moex_levels = _load_dict("market:moex:levels")
    profile_store = RedisTraderProfileStore(rc)
    profile = profile_store.load()

    if command == "/menu":
        return "<b>Главное меню</b>\nВыберите раздел кнопкой ниже:"
    if command == "/market":
        return render_market_command_html(regime, quotes)
    if command == "/metals":
        base_html = format_metals_parity_html(quotes, moex_prices) if moex_prices else format_metals_command_html(quotes)
        try:
            from tinvest_signal_engine.adapters.redis_global_venues import (
                RedisGlobalVenueStore,
            )
            from tinvest_signal_engine.domain.global_venues import (
                format_metals_global_anchors_html,
            )

            extra_metals = format_metals_global_anchors_html(RedisGlobalVenueStore(rc).load_quotes())
            if extra_metals:
                return f"{base_html}\n{extra_metals}"
        except Exception as exc:
            logger.debug("Metals global anchors skipped: %s", exc)
        return base_html
    if command == "/rub":
        return format_rub_command_html(regime, quotes, moex_prices=moex_prices)
    if command == "/movers":
        from tinvest_signal_engine.domain.chart_models import format_movers_command_html
        return format_movers_command_html(moex_prices)
    if command == "/glossary":
        from tinvest_signal_engine.domain.telegram_commands import (
            format_glossary_command_html,
        )
        return format_glossary_command_html(args)
    if command == "/news":
        from tinvest_signal_engine.domain.telegram_commands import (
            format_news_command_html,
        )
        clusters = RedisNewsHubStore(rc).recent_clusters(limit=60, min_impact=0)
        return format_news_command_html(clusters, ticker_filter=args.split()[0] if args else "")
    if command == "/levels":
        return format_key_levels_html(moex_levels, priority_tickers=profile.watchlist)
    if command == "/watch":
        if not args and profile.watchlist:
            from tinvest_signal_engine.domain.trader_profile import (
                format_watchlist_live_html,
            )
            return format_watchlist_live_html(profile, moex_prices, moex_levels)
        updated, msg = apply_watch_command(profile, args)
        if updated != profile:
            profile_store.save(updated)
        return msg
    if command == "/stats":
        from tinvest_signal_engine.domain.signal_stats_view import (
            format_signal_stats_html,
        )
        from tinvest_signal_engine.services.visual_card_service import (
            fetch_signal_type_stats,
        )

        st_days = 7
        if args:
            try:
                st_days = max(1, min(90, int(args.split()[0])))
            except ValueError:
                st_days = 7
        base_html = format_signal_stats_html(fetch_signal_type_stats(days=st_days), days=st_days)
        try:
            from tinvest_signal_engine.adapters.clickhouse_swing_store import (
                ClickHouseSwingStore,
            )
            from tinvest_signal_engine.domain.swing_lifecycle import (
                format_swing_stats_block_html,
            )

            sw_summary = ClickHouseSwingStore().fetch_summary(days=st_days)
            if sw_summary.open_count > 0 or sw_summary.closed_count > 0:
                return f"{base_html}\n\n{format_swing_stats_block_html(sw_summary)}"
        except Exception as exc:
            logger.debug("SWING stats block skipped in /stats: %s", exc)
        return base_html
    if command == "/risk":
        updated, msg = apply_risk_command(profile, args)
        if updated != profile:
            profile_store.save(updated)
        return msg
    if command == "/pos":
        updated, msg = apply_pos_command(profile, args, moex_prices=moex_prices)
        if updated != profile:
            profile_store.save(updated)
            # Auto-record closed position in trade journal
            toks = args.split()
            if toks and toks[0].lower() in {"close", "del", "rm", "закрыть"} and len(toks) >= 2:
                from tinvest_signal_engine.domain.futures_expiration import (
                    tickers_refer_to_same_instrument,
                )

                closed_t = toks[1].upper()
                old_pos = next((p for p in profile.positions if p.ticker == closed_t), None)
                if old_pos is None:
                    old_pos = next(
                        (p for p in profile.positions if tickers_refer_to_same_instrument(p.ticker, closed_t)),
                        None,
                    )
                if old_pos is not None:
                    from tinvest_signal_engine.adapters.redis_trade_journal import (
                        RedisTradeJournalStore,
                    )
                    from tinvest_signal_engine.domain.trade_journal import (
                        build_closed_trade,
                        detect_anti_tilt_warning,
                    )

                    exit_px = None
                    if len(toks) >= 3:
                        try:
                            exit_px = float(toks[2].replace(",", "."))
                        except ValueError:
                            exit_px = None
                    if exit_px is None or exit_px <= 0:
                        hit_exit = _resolve_ticker_price_for_cmd(old_pos.ticker, moex_prices)
                        if hit_exit is None and closed_t != old_pos.ticker:
                            hit_exit = _resolve_ticker_price_for_cmd(closed_t, moex_prices)
                        exit_px = hit_exit[1] if hit_exit is not None else None
                    if exit_px and exit_px > 0:
                        trade = build_closed_trade(
                            ticker=old_pos.ticker,
                            side=old_pos.side,
                            entry_price=old_pos.entry_price,
                            exit_price=exit_px,
                            opened_at=old_pos.opened_at,
                            note=old_pos.note,
                        )
                        all_trades = RedisTradeJournalStore(rc).append(trade)
                        pnl_s = "0.00%" if abs(trade.pnl_pct) < 0.005 else f"{trade.pnl_pct:+.2f}%"
                        msg += f"\nЗаписано в <code>/journal</code>: <b>{pnl_s}</b>"
                        warn = detect_anti_tilt_warning(all_trades)
                        if warn:
                            msg += f"\n{warn}"
        return msg
    if command == "/divergence":
        from tinvest_signal_engine.domain.divergence_radar import (
            format_divergence_radar_html,
            scan_market_divergences,
        )

        base_div = format_divergence_radar_html(scan_market_divergences(quotes, moex_prices))
        try:
            from tinvest_signal_engine.domain.global_venues import (
                format_global_venues_html,
            )
            from tinvest_signal_engine.services.global_venues_service import (
                load_global_venues_view,
            )

            v_quotes, v_snap = load_global_venues_view(rc)
            extra_venues = format_global_venues_html(v_snap, v_quotes)
            if extra_venues:
                return f"{base_div}\n{extra_venues}"
        except Exception as exc:
            logger.debug("Global venues section skipped in /divergence: %s", exc)
        return base_div
    if command == "/digest":
        from tinvest_signal_engine.services.visual_card_service import (
            build_personal_digest_html,
        )

        return build_personal_digest_html()
    if command == "/session":
        from tinvest_signal_engine.domain.moex_schedule import (
            compute_moex_session_clock,
            format_moex_session_html,
        )

        return format_moex_session_html(compute_moex_session_clock(datetime.now(tz=UTC)))
    if command == "/cbr":
        from tinvest_signal_engine.domain.cbr_benchmark import (
            DEFAULT_CBR_KEY_RATE_PCT,
            compute_cbr_benchmark,
            format_cbr_benchmark_html,
            format_cbr_usage_html,
        )

        toks = args.split()
        try:
            rate_val = (
                float(toks[0].replace(",", ".").replace("%", ""))
                if toks
                else DEFAULT_CBR_KEY_RATE_PCT
            )
            target_val = (
                float(toks[1].replace(",", ".").replace("%", ""))
                if len(toks) >= 2
                else None
            )
            res_cbr = compute_cbr_benchmark(rate_val, target_yield_pct=target_val)
        except ValueError as exc:
            return f"⚠️ {html.escape(str(exc))}\n\n{format_cbr_usage_html()}"
        return format_cbr_benchmark_html(res_cbr)
    if command == "/tax":
        from tinvest_signal_engine.domain.ru_tax_calculator import (
            compute_ru_investment_tax,
            format_ru_tax_html,
            format_ru_tax_usage_html,
        )

        toks = args.split()
        if not toks:
            return format_ru_tax_usage_html()
        try:
            gross_val = float(toks[0].replace(",", ".").replace("₽", "").replace("_", ""))
            loss_val = (
                float(toks[1].replace(",", ".").replace("₽", "").replace("_", ""))
                if len(toks) >= 2
                else 0.0
            )
            res_tax = compute_ru_investment_tax(gross_val, loss_offset_rub=loss_val)
        except ValueError as exc:
            return f"⚠️ {html.escape(str(exc))}\n\n{format_ru_tax_usage_html()}"
        return format_ru_tax_html(res_tax)
    if command == "/bond":
        from tinvest_signal_engine.domain.bond_calculator import (
            compute_bond_yield,
            format_bond_usage_html,
            format_bond_yield_html,
        )

        toks = args.split()
        if len(toks) < 3:
            return format_bond_usage_html()
        try:
            price_pct = float(toks[0].replace(",", ".").replace("%", ""))
            raw_coup = toks[1].strip().replace(",", ".")
            if raw_coup.endswith("%"):
                annual_coupon = float(raw_coup[:-1]) * 10.0
            else:
                annual_coupon = float(raw_coup.replace("₽", ""))
            years_val = float(toks[2].replace(",", "."))
            coups_per_year = int(toks[3]) if len(toks) >= 4 else 2
            res_bond = compute_bond_yield(
                price_pct,
                annual_coupon,
                years_val,
                coupons_per_year=coups_per_year,
            )
        except ValueError as exc:
            return f"⚠️ {html.escape(str(exc))}\n\n{format_bond_usage_html()}"
        return format_bond_yield_html(res_bond)
    if command == "/exp":
        from tinvest_signal_engine.domain.futures_expiration import (
            format_futures_expiration_html,
        )

        return format_futures_expiration_html()
    if command == "/rr":
        from tinvest_signal_engine.domain.rr_calculator import (
            compute_risk_reward,
            format_rr_html,
            format_rr_usage_html,
        )

        toks = args.split()
        if len(toks) < 3:
            return format_rr_usage_html()
        raw_entry = toks[0].strip()
        try:
            stop_val = float(toks[1].replace(",", "."))
            target_val = float(toks[2].replace(",", "."))
        except ValueError:
            return format_rr_usage_html()
        try:
            entry_val = float(raw_entry.replace(",", "."))
            lbl = ""
        except ValueError:
            tkr = raw_entry.upper()
            hit = _resolve_ticker_price_for_cmd(tkr, moex_prices)
            if hit is None:
                return f"Не найдена актуальная цена для <code>{html.escape(tkr)}</code>."
            lbl, entry_val = hit
        try:
            res_rr = compute_risk_reward(entry_val, stop_val, target_val, label=lbl)
        except ValueError as exc:
            return f"⚠️ {html.escape(str(exc))}\n\n{format_rr_usage_html()}"
        return format_rr_html(res_rr)
    if command == "/kelly":
        from tinvest_signal_engine.adapters.redis_trade_journal import (
            RedisTradeJournalStore,
        )
        from tinvest_signal_engine.domain.kelly_calculator import (
            compute_kelly,
            format_kelly_html,
            format_kelly_usage_html,
        )

        toks = args.split()
        if len(toks) >= 3:
            try:
                wr = float(toks[0].replace(",", ".").replace("%", ""))
                aw = float(toks[1].replace(",", ".").replace("%", ""))
                al = abs(float(toks[2].replace(",", ".").replace("%", "")))
            except ValueError:
                return format_kelly_usage_html()
            res_k = compute_kelly(win_rate_pct=wr, avg_win_pct=aw, avg_loss_pct=al, source_label="Ручной ввод")
            return format_kelly_html(res_k) if res_k is not None else format_kelly_usage_html()
        trades = RedisTradeJournalStore(rc).load()
        wins = [t.pnl_pct for t in trades if t.pnl_pct > 0]
        losses = [abs(t.pnl_pct) for t in trades if t.pnl_pct < 0]
        if len(trades) >= 5 and wins and losses:
            res_k = compute_kelly(
                win_rate_pct=(len(wins) / len(trades)) * 100.0,
                avg_win_pct=sum(wins) / len(wins),
                avg_loss_pct=sum(losses) / len(losses),
                source_label=f"Дневник ({len(trades)} сд.)",
            )
            if res_k is not None:
                return format_kelly_html(res_k)
        return format_kelly_usage_html()
    if command == "/compound":
        from tinvest_signal_engine.domain.compound_calculator import (
            compute_compound_growth,
            compute_drawdown_recovery_pct,
            format_compound_html,
            format_compound_usage_html,
            format_drawdown_recovery_html,
        )

        toks = args.split()
        if len(toks) == 1 and toks[0].endswith("%"):
            try:
                dd_val = float(toks[0].replace("%", "").replace(",", "."))
            except ValueError:
                return format_compound_usage_html()
            rec = compute_drawdown_recovery_pct(dd_val)
            return format_drawdown_recovery_html(dd_val, rec) if rec is not None else format_compound_usage_html()
        if len(toks) < 3:
            return format_compound_usage_html()
        try:
            st_val = float(toks[0].replace(",", "."))
            mp_val = float(toks[1].replace(",", ".").replace("%", ""))
            mo_val = int(toks[2])
        except ValueError:
            return format_compound_usage_html()
        res_c = compute_compound_growth(start_rub=st_val, monthly_pct=mp_val, months=mo_val)
        return format_compound_html(res_c) if res_c is not None else format_compound_usage_html()
    if command == "/div":
        from tinvest_signal_engine.domain.dividend_calculator import (
            compute_dividend_math,
            format_div_usage_html,
            format_dividend_math_html,
        )

        toks = args.split()
        if len(toks) < 2:
            return format_div_usage_html()
        raw_p = toks[0].strip()
        try:
            div_val = float(toks[1].replace(",", "."))
        except ValueError:
            return format_div_usage_html()
        qty_arg: float | None = None
        if len(toks) >= 3:
            try:
                qty_arg = float(toks[2].replace(",", "."))
            except ValueError:
                qty_arg = None
        try:
            px_val = float(raw_p.replace(",", "."))
            lbl = f"Цена {px_val:g}"
        except ValueError:
            tkr = raw_p.upper()
            hit = _resolve_ticker_price_for_cmd(tkr, moex_prices)
            if hit is None:
                return f"Не найдена актуальная цена для <code>{html.escape(tkr)}</code>."
            lbl, px_val = hit
        res_div = compute_dividend_math(label=lbl, price=px_val, div_rub=div_val, qty=qty_arg)
        return format_dividend_math_html(res_div) if res_div is not None else format_div_usage_html()
    if command == "/margin":
        from tinvest_signal_engine.domain.margin_calculator import (
            DEFAULT_MARGIN_RATE_PCT,
            compute_margin_carry,
            format_margin_carry_html,
            format_margin_usage_html,
        )

        toks = args.split()
        if len(toks) < 2:
            return format_margin_usage_html()
        try:
            notional_val = float(toks[0].replace(",", "."))
            lev_val = float(toks[1].replace(",", "."))
            rate_val = float(toks[2].replace(",", ".")) if len(toks) >= 3 else DEFAULT_MARGIN_RATE_PCT
        except ValueError:
            return format_margin_usage_html()
        res_m = compute_margin_carry(notional_rub=notional_val, leverage=lev_val, annual_rate_pct=rate_val)
        return format_margin_carry_html(res_m) if res_m is not None else format_margin_usage_html()
    if command == "/avg":
        from tinvest_signal_engine.domain.trade_math import (
            compute_average_entry,
            format_avg_entry_html,
            format_avg_usage_html,
        )

        toks = args.split()
        if len(toks) < 4 or len(toks) % 2 != 0:
            return format_avg_usage_html()
        try:
            legs = [
                (float(toks[i].replace(",", ".")), float(toks[i + 1].replace(",", ".")))
                for i in range(0, len(toks), 2)
            ]
        except ValueError:
            return format_avg_usage_html()
        res = compute_average_entry(legs)
        return format_avg_entry_html(res) if res is not None else format_avg_usage_html()
    if command == "/pnl":
        from tinvest_signal_engine.domain.trade_math import (
            compute_trade_pnl,
            format_pnl_usage_html,
            format_trade_pnl_html,
        )

        toks = args.split()
        if len(toks) < 3:
            return format_pnl_usage_html()
        try:
            e_px = float(toks[0].replace(",", "."))
            x_px = float(toks[1].replace(",", "."))
            q_val = float(toks[2].replace(",", "."))
        except ValueError:
            return format_pnl_usage_html()
        side_arg = toks[3].strip().lower() if len(toks) >= 4 else "long"
        res_pnl = compute_trade_pnl(entry_price=e_px, exit_price=x_px, qty=q_val, side=side_arg)
        return format_trade_pnl_html(res_pnl) if res_pnl is not None else format_pnl_usage_html()
    if command == "/fee":
        from tinvest_signal_engine.domain.moex_fee_calculator import (
            compute_moex_fee_breakdown,
            format_fee_breakdown_html,
            format_fee_usage_html,
        )

        toks = args.split()
        if len(toks) < 2:
            return format_fee_usage_html()
        raw_entry = toks[0].strip()
        try:
            qty_val = float(toks[1].replace(",", ".").replace(" ", ""))
        except ValueError:
            return format_fee_usage_html()
        side_arg = toks[2].strip().lower() if len(toks) >= 3 else "long"
        try:
            entry_val = float(raw_entry.replace(",", "."))
            lbl = f"Вход {entry_val:g}"
        except ValueError:
            tkr = raw_entry.upper()
            hit = _resolve_ticker_price_for_cmd(tkr, moex_prices)
            if hit is None:
                return f"Не найдена актуальная цена для <code>{html.escape(tkr)}</code>."
            lbl, entry_val = hit
        fb = compute_moex_fee_breakdown(label=lbl, entry_price=entry_val, qty=qty_val, side=side_arg)
        return format_fee_breakdown_html(fb) if fb is not None else format_fee_usage_html()
    if command == "/riskcalc":
        from tinvest_signal_engine.domain.risk_calculator import (
            compute_position_size,
            format_position_size_html,
            format_riskcalc_usage_html,
        )

        toks = args.split()
        if len(toks) < 2:
            return format_riskcalc_usage_html()
        rc_ticker = toks[0].upper()
        stop_tok = toks[1]
        risk_arg: float | None = None
        if len(toks) >= 3:
            try:
                risk_arg = float(toks[2].replace(",", ".").replace(" ", ""))
            except ValueError:
                return format_riskcalc_usage_html()
        hit = _resolve_ticker_price_for_cmd(rc_ticker, moex_prices)
        if hit is None:
            return f"Не найдена актуальная цена для <code>{html.escape(rc_ticker)}</code>. Проверьте тикер или повторите через минуту."
        canon_tkr, entry_px = hit
        plan, err = compute_position_size(
            ticker=canon_tkr,
            entry_price=entry_px,
            stop_token=stop_tok,
            risk_rub=risk_arg,
            profile_risk_rub=profile.risk_rub,
        )
        if plan is None:
            return err
        return format_position_size_html(plan)
    if command == "/portfolio":
        from tinvest_signal_engine.adapters.redis_price_alerts import (
            RedisPriceAlertStore,
        )
        from tinvest_signal_engine.adapters.redis_trade_journal import (
            RedisTradeJournalStore,
        )
        from tinvest_signal_engine.domain.portfolio_radar import (
            format_portfolio_radar_html,
        )

        return format_portfolio_radar_html(
            profile=profile,
            alerts=RedisPriceAlertStore(rc).load(),
            journal=RedisTradeJournalStore(rc).load(),
            moex_prices=moex_prices,
        )
    if command == "/journal":
        from tinvest_signal_engine.adapters.redis_trade_journal import (
            RedisTradeJournalStore,
        )
        from tinvest_signal_engine.domain.trade_journal import format_journal_html

        days = 30
        if args:
            with contextlib.suppress(ValueError):
                days = max(1, min(365, int(args.split()[0])))
        return format_journal_html(RedisTradeJournalStore(rc).load(), days=days)
    if command == "/calendar":
        return format_calendar_command_html(regime.calendar_events if regime else ())
    if command == "/crowd":
        from tinvest_signal_engine.adapters.tbank_pulse_crowd import (
            load_pulse_crowd_from_redis,
        )
        from tinvest_signal_engine.domain.futures_expiration import (
            normalize_user_ticker_query,
        )
        from tinvest_signal_engine.domain.pulse_crowd import format_pulse_crowd_html

        t_filter = normalize_user_ticker_query(args.split()[0]) if args.strip() else ""
        return format_pulse_crowd_html(list(load_pulse_crowd_from_redis(rc).values()), ticker_filter=t_filter)
    if command == "/oi":
        from tinvest_signal_engine.services.forts_positioning_service import (
            build_oi_card_or_html,
        )

        oi_ticker = args.split()[0].strip().upper() if args.strip() else ""
        _, oi_html, _ = build_oi_card_or_html(rc, oi_ticker)
        return oi_html
    if command == "/anomalies":
        from tinvest_signal_engine.domain.news_flow_anomaly import (
            NewsFlowAnomaly,
            format_news_flow_anomalies_html,
        )

        raw_an = rc.get("news:anomalies:v1")
        anoms = []
        if raw_an:
            try:
                txt = raw_an.decode("utf-8") if isinstance(raw_an, (bytes, bytearray)) else str(raw_an)
                loaded = json.loads(txt)
                if isinstance(loaded, list):
                    anoms = [NewsFlowAnomaly.from_dict(x) for x in loaded if isinstance(x, dict)]
            except Exception:
                anoms = []
        return format_news_flow_anomalies_html(anoms)
    if command == "/newsspeed":
        from tinvest_signal_engine.domain.news_speed import (
            format_news_speed_html,
            rank_news_speed_stats,
        )

        return format_news_speed_html(rank_news_speed_stats(RedisNewsHubStore(rc).load_speed_stats()))
    if command == "/gaps":
        from tinvest_signal_engine.services.preopen_gap_service import (
            render_preopen_gaps_html,
        )

        return render_preopen_gaps_html(rc)
    if command == "/swing":
        from tinvest_signal_engine.services.swing_scanner_service import (
            format_active_swings_summary_html,
        )

        return format_active_swings_summary_html(rc)
    if command == "/carry":
        from tinvest_signal_engine.domain.carry_anomaly_radar import (
            CarryAnomaly,
            detect_carry_anomalies,
            format_carry_anomalies_html,
        )

        raw_c = rc.get("carry:anomalies:v1")
        c_rows = []
        if raw_c:
            try:
                txt = raw_c.decode("utf-8") if isinstance(raw_c, (bytes, bytearray)) else str(raw_c)
                loaded = json.loads(txt)
                if isinstance(loaded, list):
                    c_rows = [CarryAnomaly.from_dict(x) for x in loaded if isinstance(x, dict)]
            except Exception:
                c_rows = []
        if not c_rows and moex_prices:
            c_rows = list(detect_carry_anomalies(moex_prices))
        return format_carry_anomalies_html(c_rows)
    if command == "/quiz":
        from tinvest_signal_engine.services.weekend_quiz_service import (
            render_quiz_status_html,
        )

        q_html, _ = render_quiz_status_html(rc)
        return q_html
    if command == "/shadow":
        raw = rc.get("shadow:audit:latest")
        rows: list[dict[str, object]] = []
        if raw:
            try:
                text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                rows = list((json.loads(text) or {}).get("detectors") or [])
            except Exception:
                rows = []
        base_html = format_shadow_command_html(rows)
        try:
            from tinvest_signal_engine.adapters.redis_shadow_lifecycle import (
                RedisShadowLifecycleStore,
            )
            from tinvest_signal_engine.domain.shadow_autonomous_lifecycle import (
                format_recent_shadow_transitions_html,
            )
            from tinvest_signal_engine.signal_locale import signal_type_ru

            recent_tr = RedisShadowLifecycleStore(rc).list_recent_transitions(limit=8)
            tr_html = format_recent_shadow_transitions_html(recent_tr, label_fn=signal_type_ru, limit=8)
            if tr_html:
                return f"{base_html}\n\n{tr_html}"
        except Exception as exc:
            logger.debug("Shadow transitions block skipped in /shadow: %s", exc)
        return base_html
    if command == "/health":
        budget = RedisLlmBudgetStore(rc).snapshot()
        news_hub = RedisNewsHubStore(rc)
        feed_health = news_hub.load_feed_health()
        news_count = int(rc.zcard(KEY_CLUSTERS_ZSET) or 0)
        return format_health_command_html(
            budget=budget,
            feed_health=feed_health,
            news_count=news_count,
            regime=regime,
        )
    if command == "/session":
        from tinvest_signal_engine.domain.moex_schedule import (
            compute_moex_session_clock,
            format_moex_session_html,
        )

        return format_moex_session_html(compute_moex_session_clock(datetime.now(tz=UTC)))
    if command == "/exp":
        from tinvest_signal_engine.domain.futures_expiration import (
            format_futures_expiration_html,
        )

        return format_futures_expiration_html()
    if command == "/signals":
        from tinvest_signal_engine.domain.recent_signals_view import (
            format_recent_signals_html,
        )
        from tinvest_signal_engine.services.visual_card_service import (
            fetch_recent_delivered_signals,
        )

        t_arg = args.split()[0] if args.strip() else None
        items = fetch_recent_delivered_signals(limit=6, ticker=t_arg)
        return format_recent_signals_html(items, ticker_filter=t_arg or "")
    if command in {"/riskmap", "/mybrief", "/myjournal", "/stress", "/connect", "/disconnect", "/pos"}:
        _dm_labels = {
            "/riskmap": "Карта рисков портфеля",
            "/mybrief": "Личный утренний брифинг",
            "/myjournal": "Авто-дневник сделок Т-Инвестиций",
            "/stress": "Стресс-тест портфеля",
            "/connect": "Подключение Read-Only ключа Т-Инвестиций",
            "/disconnect": "Отключение ключа Т-Инвестиций",
            "/pos": "Открытые позиции и P&amp;L",
        }
        return (
            f"<b>🔒 {_dm_labels[command]}</b>\n"
            f"• Личные данные портфеля доступны только в личных сообщениях (ЛС) с ботом.\n"
            f"• Напишите <code>{command}</code> в ЛС."
        )
    if command in {
        "/pulse", "/recap", "/heatmap", "/sectors", "/breadth", "/movers", "/vol",
        "/basis", "/divergence", "/corr", "/spread", "/stats", "/hours", "/weekdays",
        "/toptickers", "/chart", "/compare", "/check", "/atr", "/pivot", "/snap",
        "/curve", "/digest", "/alert", "/note", "/week",
    }:
        return (
            f"<b>{html.escape(command)}</b>\n"
            "• Визуальная карточка формируется из свежих данных рынка; повторите команду через минуту."
        )
    return "Неизвестная команда."


def _append_desk_live_context(
    base_text: str | None,
    *,
    user_id: int | str | None = None,
    is_private_chat: bool = False,
) -> str | None:
    """Append live MOEX regime and this specific user's portfolio/alerts/notes/journal from Redis."""
    try:
        import json as _json

        from tinvest_signal_engine.adapters.redis_market_regime import (
            RedisMarketRegimeStore,
        )
        from tinvest_signal_engine.adapters.redis_price_alerts import (
            RedisPriceAlertStore,
        )
        from tinvest_signal_engine.adapters.redis_trade_journal import (
            RedisTradeJournalStore,
        )
        from tinvest_signal_engine.adapters.redis_trader_notes import (
            RedisTraderNotesStore,
        )
        from tinvest_signal_engine.adapters.redis_trader_profile import (
            RedisTraderProfileStore,
        )
        from tinvest_signal_engine.adapters.tinvest_token_vault import (
            RedisTInvestBrokerStore,
        )
        from tinvest_signal_engine.domain.broker_portfolio import (
            format_broker_portfolio_for_copilot,
        )
        from tinvest_signal_engine.domain.trader_profile import (
            format_portfolio_context_for_copilot,
        )
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        _rc = build_redis_client()
        if _rc is not None:
            _raw_p = _rc.get("market:moex:prices")
            _prices = (
                _json.loads(_raw_p.decode("utf-8") if isinstance(_raw_p, (bytes, bytearray)) else str(_raw_p))
                if _raw_p
                else {}
            )
            _broker_snap = (
                RedisTInvestBrokerStore(_rc).load_snapshot(user_id)
                if user_id is not None
                else None
            )
            _prof = RedisTraderProfileStore(_rc, user_id=user_id).load()
            _alerts = RedisPriceAlertStore(_rc, user_id=user_id).load()
            _notes = RedisTraderNotesStore(_rc, user_id=user_id).load()
            _journal = RedisTradeJournalStore(_rc, user_id=user_id).load()

            _reg = RedisMarketRegimeStore(_rc).load_regime()
            _reg_ctx = f"Режим MOEX: {_reg.compact_badge_ru}" if _reg else ""
            if _broker_snap is not None:
                _port_ctx = format_broker_portfolio_for_copilot(
                    _broker_snap,
                    include_amounts=is_private_chat,
                )
            else:
                _port_ctx = format_portfolio_context_for_copilot(_prof, moex_prices=_prices)
            _parts: list[str] = [x for x in (_reg_ctx, _port_ctx) if x]

            if _alerts:
                _a_txt = "; ".join(
                    f"{a.ticker} {a.condition}"
                    + (f" {a.target_price:g}" if a.target_price is not None else "")
                    for a in _alerts[:5]
                )
                _parts.append(f"Активные алерты пользователя: {_a_txt}")
            if _notes:
                _n_txt = "; ".join(n.text[:60] for n in _notes[:3])
                _parts.append(f"Заметки пользователя: {_n_txt}")
            if _journal:
                _wins = sum(1 for t in _journal if float(t.pnl_pct or 0.0) > 0)
                _parts.append(
                    f"Дневник сделок пользователя: {len(_journal)} закрытых сделок (в плюс {_wins})"
                )
            if not _port_ctx and not _alerts and not _notes and not _journal:
                _parts.append(
                    "Портфель Т-Инвестиций пока не подключён (подключить Read-Only ключ в личке: /connect)."
                )
            try:
                from tinvest_signal_engine.adapters.redis_global_venues import (
                    RedisGlobalVenueStore,
                )
                from tinvest_signal_engine.domain.global_venues import (
                    format_global_venue_context_for_copilot,
                )

                _v_quotes = RedisGlobalVenueStore(_rc).load_quotes()
                _v_ctx = format_global_venue_context_for_copilot(_v_quotes, _prices)
                if _v_ctx:
                    _parts.append(_v_ctx)
            except Exception as exc:
                logger.debug("Global venue copilot context skipped: %s", exc)

            _extra = "\n".join(_parts)
            if _extra:
                return f"{base_text}\n\n{_extra}".strip() if base_text else _extra
    except Exception as exc:
        logger.debug("Failed appending extra market context in copilot reply: %s", exc)
    return base_text


_SIGNAL_FEEDBACK_DEDUP_TTL_SECONDS = 86_400
_SIGNAL_FEEDBACK_COOLDOWN_SECONDS = 3


def _handle_signal_feedback_callback(
    *,
    rc: Any,
    client: Any,
    token: str,
    cb_id: str,
    chat_id: int | str,
    chat_type: str,
    msg_id: int | str | None,
    thread_id: int | None,
    user_id: int | str | None,
    vote: str,
    ticker: str,
    answer_callback_query: Any,
) -> None:
    """Handle deterministic 1-tap signal feedback (zero LLM tokens, spam-guarded)."""
    from tinvest_signal_engine.adapters.redis_audience_analytics import (
        RedisAudienceAnalyticsStore,
    )
    from tinvest_signal_engine.domain.audience_analytics import (
        AudienceEvent,
        hash_telegram_user_id,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        SIGNAL_FEEDBACK_LABELS,
    )

    btn_label = SIGNAL_FEEDBACK_LABELS.get(vote)
    if not btn_label:
        answer_callback_query(client, token, cb_id, text="Кнопка устарела")
        return
    if rc is None:
        answer_callback_query(client, token, cb_id, text="Кэш временно недоступен")
        return

    user_hash = hash_telegram_user_id(user_id)
    msg_key = f"{int(msg_id)}" if msg_id is not None else f"t:{ticker}"
    try:
        if user_hash:
            dedup_key = f"tg:sig_fb:v1:{chat_id}:{msg_key}:{user_hash}:{vote}"
            if rc.get(dedup_key):
                answer_callback_query(
                    client, token, cb_id, text=f"Уже учтено: {btn_label}", show_alert=False
                )
                return
            cd_key = f"tg:sig_fb:cd:v1:{chat_id}:{msg_key}:{user_hash}"
            if not rc.set(cd_key, "1", ex=_SIGNAL_FEEDBACK_COOLDOWN_SECONDS, nx=True):
                answer_callback_query(
                    client,
                    token,
                    cb_id,
                    text="Слишком часто — подождите пару секунд",
                    show_alert=False,
                )
                return
            if not rc.set(dedup_key, "1", ex=_SIGNAL_FEEDBACK_DEDUP_TTL_SECONDS, nx=True):
                answer_callback_query(
                    client, token, cb_id, text=f"Уже учтено: {btn_label}", show_alert=False
                )
                return

        chat_scope = "private" if chat_type == "private" else "group"
        tid = int(thread_id) if thread_id is not None else None
        RedisAudienceAnalyticsStore(rc).record_event(
            AudienceEvent(
                ts=time.time(),
                event_type="button",
                user_hash=user_hash,
                chat_scope=chat_scope,
                thread_id=tid,
                name=f"sig:fb:{vote}",
                ticker=ticker,
            )
        )
    except Exception as exc:
        logger.debug("Signal feedback handling failed: %s", type(exc).__name__)
        answer_callback_query(
            client, token, cb_id, text="Кэш временно недоступен", show_alert=False
        )
        return

    answer_callback_query(
        client,
        token,
        cb_id,
        text=f"{btn_label} · {ticker} — учтено",
        show_alert=False,
    )


def _handle_callback_query(
    *,
    client: Any,
    token: str,
    cb_query: dict[str, Any],
    use_case: Any,
    answer_callback_query: Any,
    edit_message_text: Any,
    send_command_reply: Any,
    bot_username: str = "",
) -> None:
    """Handle Telegram inline button callbacks cleanly without blocking or throwing."""
    from tinvest_signal_engine.adapters.redis_trader_profile import (
        RedisTraderProfileStore,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_main_menu_keyboard,
        build_secondary_menu_keyboard,
        parse_callback_data,
    )
    from tinvest_signal_engine.services.market_pulse import build_redis_client

    cb_id = str(cb_query.get("id") or "")
    raw_data = str(cb_query.get("data") or "")
    msg = cb_query.get("message") or {}
    chat = msg.get("chat") or {}
    chat_id = chat.get("id")
    chat_type = str(chat.get("type") or "")
    msg_id = msg.get("message_id")
    thread_id = msg.get("message_thread_id")
    user = cb_query.get("from") or {}
    user_name = str(user.get("username") or user.get("first_name") or "Трейдер")

    action = parse_callback_data(raw_data)
    if action is None or not cb_id or chat_id is None:
        if cb_id:
            answer_callback_query(client, token, cb_id, text="Кнопка устарела")
        return

    # 1. Navigation inside /menu and compass screens (edit message in-place)
    if action.kind == "nav":
        target = action.action
        if target == "menu2":
            answer_callback_query(client, token, cb_id)
            if msg_id is not None:
                edit_message_text(
                    client, token, chat_id=chat_id, message_id=int(msg_id),
                    text="<b>Главное меню · Портфель, контур РФ и сервис</b>\nВыберите раздел:",
                    reply_markup=build_secondary_menu_keyboard(),
                )
            return
        if target == "signals":
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                send_photo_bytes,
            )
            from tinvest_signal_engine.domain.recent_signals_view import (
                format_recent_signals_html,
            )
            from tinvest_signal_engine.domain.telegram_callbacks import (
                build_signals_quick_keyboard,
            )
            from tinvest_signal_engine.services.visual_card_service import (
                build_recent_signals_card,
                fetch_recent_delivered_signals,
            )

            answer_callback_query(client, token, cb_id)
            s_card = build_recent_signals_card(limit=6)
            if s_card is not None:
                s_png, s_cap, s_kb = s_card
                send_photo_bytes(
                    client, token, chat_id=chat_id, png_bytes=s_png, caption=s_cap,
                    message_thread_id=thread_id, reply_markup=s_kb,
                )
            elif msg_id is not None:
                s_items = fetch_recent_delivered_signals(limit=5)
                s_kb = build_signals_quick_keyboard([it.ticker for it in s_items])
                edit_message_text(
                    client, token, chat_id=chat_id, message_id=int(msg_id),
                    text=format_recent_signals_html(s_items, limit=5),
                    reply_markup=s_kb,
                )
            return
        if target == "alert":
            from tinvest_signal_engine.adapters.redis_price_alerts import (
                RedisPriceAlertStore,
            )
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                send_photo_bytes,
            )
            from tinvest_signal_engine.domain.price_alerts import format_alert_list_html
            from tinvest_signal_engine.domain.telegram_callbacks import (
                build_alert_list_keyboard,
            )
            from tinvest_signal_engine.services.visual_card_service import (
                build_alerts_board_card,
            )

            answer_callback_query(client, token, cb_id)
            al_card = build_alerts_board_card()
            if al_card is not None:
                al_png, al_cap, al_kb = al_card
                send_photo_bytes(
                    client, token, chat_id=chat_id, png_bytes=al_png, caption=al_cap,
                    message_thread_id=thread_id, reply_markup=al_kb,
                )
            elif msg_id is not None:
                rc = build_redis_client()
                al_items = RedisPriceAlertStore(rc).load() if rc is not None else ()
                edit_message_text(
                    client, token, chat_id=chat_id, message_id=int(msg_id),
                    text=format_alert_list_html(al_items),
                    reply_markup=build_alert_list_keyboard(al_items),
                )
            return
        if target == "news":
            from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                send_photo_bytes,
            )
            from tinvest_signal_engine.domain.telegram_callbacks import (
                build_news_tickers_keyboard,
            )
            from tinvest_signal_engine.domain.telegram_commands import (
                format_news_command_html,
            )
            from tinvest_signal_engine.services.visual_card_service import (
                build_news_board_card,
            )

            answer_callback_query(client, token, cb_id)
            n_card = build_news_board_card()
            if n_card is not None:
                n_png, n_cap, n_kb = n_card
                send_photo_bytes(
                    client, token, chat_id=chat_id, png_bytes=n_png, caption=n_cap,
                    message_thread_id=thread_id, reply_markup=n_kb,
                )
                return
            rc = build_redis_client()
            n_clusters = RedisNewsHubStore(rc).recent_clusters(limit=60, min_impact=0) if rc is not None else ()
            n_html = format_news_command_html(n_clusters)
            n_kb = build_news_tickers_keyboard(n_clusters)
            if msg_id is not None:
                edit_message_text(
                    client, token, chat_id=chat_id, message_id=int(msg_id),
                    text=n_html, reply_markup=n_kb,
                )
            return
        if target in {"menu", "glossary", "catalog", "connect"}:
            answer_callback_query(client, token, cb_id)
            if target == "connect":
                from tinvest_signal_engine.domain.broker_portfolio import (
                    format_connect_guide_html,
                )

                html_text = format_connect_guide_html()
            elif target == "catalog":
                from tinvest_signal_engine.adapters.signal_catalog_provider import (
                    load_live_signal_catalog_entries,
                )
                from tinvest_signal_engine.domain.signal_catalog import (
                    format_signal_catalog_html,
                )

                html_text = format_signal_catalog_html(load_live_signal_catalog_entries())
            else:
                html_text = _render_zero_token_command(f"/{target}", f"/{target}")
            if msg_id is not None:
                edit_message_text(
                    client,
                    token,
                    chat_id=chat_id,
                    message_id=int(msg_id),
                    text=html_text,
                    reply_markup=build_main_menu_keyboard() if target == "menu" else None,
                )
            return
        if target in {"levels", "metals", "portfolio", "market", "rub", "calendar", "movers", "digest"}:
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                send_photo_bytes,
            )
            from tinvest_signal_engine.services.visual_card_service import (
                build_calendar_card,
                build_fx_contour_card,
                build_key_levels_card,
                build_market_compass_card,
                build_metals_board_card,
                build_movers_chart_card,
                build_personal_digest_card,
                build_portfolio_radar_card,
            )

            if target == "portfolio" and chat_type != "private":
                answer_callback_query(
                    client,
                    token,
                    cb_id,
                    text="Личный портфель доступен только в ЛС с ботом 🔒",
                    show_alert=True,
                )
                return
            answer_callback_query(client, token, cb_id)
            _builders = {
                "levels": build_key_levels_card,
                "metals": build_metals_board_card,
                "portfolio": build_portfolio_radar_card,
                "market": build_market_compass_card,
                "rub": build_fx_contour_card,
                "calendar": build_calendar_card,
                "movers": build_movers_chart_card,
                "digest": build_personal_digest_card,
            }
            t_card = _builders[target]()
            if t_card is not None:
                t_png, t_cap, t_kb = t_card
                send_photo_bytes(
                    client, token, chat_id=chat_id, png_bytes=t_png, caption=t_cap,
                    message_thread_id=thread_id, reply_markup=t_kb,
                )
            elif msg_id is not None:
                edit_message_text(
                    client, token, chat_id=chat_id, message_id=int(msg_id),
                    text=_render_zero_token_command(f"/{target}", f"/{target}"),
                    reply_markup=None,
                )
            return
        if target in {"watch", "journal", "note", "stress"} and chat_type != "private":
            answer_callback_query(
                client,
                token,
                cb_id,
                text="Личные данные доступны только в ЛС с ботом 🔒",
                show_alert=True,
            )
            return
        if target == "watch":
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                send_photo_bytes,
            )
            from tinvest_signal_engine.services.visual_card_service import (
                build_watchlist_board_card,
            )

            answer_callback_query(client, token, cb_id)
            w_card = build_watchlist_board_card()
            if w_card is not None:
                w_png, w_cap, w_kb = w_card
                send_photo_bytes(
                    client, token, chat_id=chat_id, png_bytes=w_png, caption=w_cap,
                    message_thread_id=thread_id, reply_markup=w_kb,
                )
            elif msg_id is not None:
                edit_message_text(
                    client, token, chat_id=chat_id, message_id=int(msg_id),
                    text=_render_zero_token_command("/watch", "/watch"),
                    reply_markup=None,
                )
            return
        if target == "journal":
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                send_photo_bytes,
            )
            from tinvest_signal_engine.services.visual_card_service import (
                build_trade_journal_card,
            )

            answer_callback_query(client, token, cb_id)
            j_card = build_trade_journal_card(days=30)
            if j_card is not None:
                j_png, j_cap, j_kb = j_card
                send_photo_bytes(
                    client, token, chat_id=chat_id, png_bytes=j_png, caption=j_cap,
                    message_thread_id=thread_id, reply_markup=j_kb,
                )
            elif msg_id is not None:
                edit_message_text(
                    client, token, chat_id=chat_id, message_id=int(msg_id),
                    text=_render_zero_token_command("/journal", "/journal"),
                    reply_markup=None,
                )
            return
        if target == "note":
            import json as _json

            from tinvest_signal_engine.adapters.redis_trader_notes import (
                RedisTraderNotesStore,
            )
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                send_photo_bytes,
            )
            from tinvest_signal_engine.domain.telegram_callbacks import (
                build_notes_list_keyboard,
            )
            from tinvest_signal_engine.domain.trader_notes import format_notes_list_html
            from tinvest_signal_engine.services.visual_card_service import (
                build_notes_board_card,
            )

            answer_callback_query(client, token, cb_id)
            n_card = build_notes_board_card()
            if n_card is not None:
                n_png, n_cap, n_kb = n_card
                send_photo_bytes(
                    client, token, chat_id=chat_id, png_bytes=n_png, caption=n_cap,
                    message_thread_id=thread_id, reply_markup=n_kb,
                )
            elif msg_id is not None:
                rc = build_redis_client()
                n_items = RedisTraderNotesStore(rc).load() if rc is not None else ()
                _raw_np = rc.get("market:moex:prices") if rc is not None else None
                _np = _json.loads(_raw_np.decode("utf-8") if isinstance(_raw_np, (bytes, bytearray)) else str(_raw_np)) if _raw_np else {}
                edit_message_text(
                    client, token, chat_id=chat_id, message_id=int(msg_id),
                    text=format_notes_list_html(n_items, moex_prices=_np),
                    reply_markup=build_notes_list_keyboard(n_items),
                )
            return
        if target == "stress":
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                send_photo_bytes,
            )
            from tinvest_signal_engine.services.visual_card_service import (
                build_portfolio_stress_card,
                build_portfolio_stress_html,
            )

            answer_callback_query(client, token, cb_id)
            uid_cb = str(user.get("id") or user_name)
            st_card = build_portfolio_stress_card(user_id=uid_cb, user_name=user_name)
            if st_card is not None:
                st_png, st_cap, st_kb = st_card
                send_photo_bytes(
                    client, token, chat_id=chat_id, png_bytes=st_png, caption=st_cap,
                    message_thread_id=thread_id, reply_markup=st_kb,
                )
            elif msg_id is not None:
                st_txt = build_portfolio_stress_html(user_id=uid_cb, user_name=user_name)
                edit_message_text(
                    client, token, chat_id=chat_id, message_id=int(msg_id),
                    text=st_txt, reply_markup=None,
                )
            return
        if target == "curve":
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                send_photo_bytes,
            )
            from tinvest_signal_engine.services.visual_card_service import (
                build_futures_curves_overview_card,
                build_futures_curves_overview_with_kb,
            )

            answer_callback_query(client, token, cb_id)
            cv_card = build_futures_curves_overview_card()
            if cv_card is not None:
                cv_png, cv_cap, cv_kb = cv_card
                send_photo_bytes(
                    client, token, chat_id=chat_id, png_bytes=cv_png, caption=cv_cap,
                    message_thread_id=thread_id, reply_markup=cv_kb,
                )
            elif msg_id is not None:
                cv_txt, cv_kb = build_futures_curves_overview_with_kb()
                edit_message_text(
                    client, token, chat_id=chat_id, message_id=int(msg_id),
                    text=cv_txt,
                    reply_markup=cv_kb,
                )
            return
        if target in {"heatmap", "pulse", "mood", "sectors", "leaders", "breadth", "corr", "recap", "week", "parity", "fx", "basis", "pairs", "spread", "vol", "shadow", "health", "events", "topspreads", "hours", "weekdays", "types", "divergence", "breakouts", "toptickers", "exp", "session", "stats"}:
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                send_photo_bytes,
            )
            from tinvest_signal_engine.services.visual_card_service import (
                build_basis_card,
                build_breadth_card,
                build_breakout_radar_card,
                build_calendar_card,
                build_correlation_matrix_card,
                build_divergence_card,
                build_futures_expiration_card,
                build_fx_contour_card,
                build_heatmap_card,
                build_hourly_stats_card,
                build_market_pulse_card,
                build_moex_session_card,
                build_movers_chart_card,
                build_pairs_card,
                build_parity_chart_card,
                build_recap_card,
                build_sector_bars_card,
                build_shadow_lab_card,
                build_signal_stats_card,
                build_signal_types_card,
                build_system_health_card,
                build_top_spreads_card,
                build_top_tickers_card,
                build_volatility_card,
                build_weekday_stats_card,
                build_weekly_scorecard_card,
            )

            answer_callback_query(client, token, cb_id, text="Строю карточку…")
            if target == "heatmap":
                card = build_heatmap_card()
            elif target == "shadow":
                card = build_shadow_lab_card()
            elif target == "health":
                card = build_system_health_card()
            elif target == "divergence":
                card = build_divergence_card()
            elif target == "breakouts":
                card = build_breakout_radar_card()
            elif target == "toptickers":
                card = build_top_tickers_card(days=14)
            elif target == "exp":
                card = build_futures_expiration_card()
            elif target == "session":
                card = build_moex_session_card()
            elif target == "stats":
                card = build_signal_stats_card(days=7)
            elif target == "vol":
                card = build_volatility_card()
            elif target == "pairs":
                card = build_pairs_card()
            elif target == "basis":
                card = build_basis_card()
            elif target == "fx":
                card = build_fx_contour_card()
            elif target == "breadth":
                card = build_breadth_card()
            elif target == "types":
                card = build_signal_types_card(days=14)
            elif target == "events":
                card = build_calendar_card()
            elif target in {"topspreads", "spread"}:
                card = build_top_spreads_card()
            elif target == "hours":
                card = build_hourly_stats_card(days=14)
            elif target == "weekdays":
                card = build_weekday_stats_card(days=14)
            elif target == "sectors":
                card = build_sector_bars_card()
            elif target == "leaders":
                card = build_movers_chart_card()
            elif target == "corr":
                card = build_correlation_matrix_card()
            elif target == "recap":
                card = build_recap_card()
            elif target == "parity":
                card = build_parity_chart_card()
            elif target == "week":
                card = build_weekly_scorecard_card(user_id=str(user.get("id") or user_name), user_name=user_name)
            else:
                card = build_market_pulse_card()
            if card is not None:
                png, caption, kb = card
                send_photo_bytes(
                    client, token, chat_id=chat_id, png_bytes=png, caption=caption,
                    message_thread_id=thread_id, reply_markup=kb,
                )
            return
        answer_callback_query(client, token, cb_id, text=f"Раздел /{target} скоро откроется")
        return

    # 2. Quiz, Sector Drill-Down & Prediction Duel callbacks
    if action.kind == "sec":
        import json as _json

        from tinvest_signal_engine.domain.chart_models import format_sector_detail_html

        answer_callback_query(client, token, cb_id)
        rc = build_redis_client()
        if rc is None:
            return
        raw_p = rc.get("market:moex:prices")
        raw_l = rc.get("market:moex:levels")
        prices = _json.loads(raw_p.decode("utf-8") if isinstance(raw_p, (bytes, bytearray)) else str(raw_p)) if raw_p else {}
        levels = _json.loads(raw_l.decode("utf-8") if isinstance(raw_l, (bytes, bytearray)) else str(raw_l)) if raw_l else {}
        from tinvest_signal_engine.adapters.telegram_command_replies import (
            _safe_truncate_html,
        )

        s_html = _safe_truncate_html(format_sector_detail_html(prices, levels, action.action), 4096)
        send_command_reply(
            client,
            f"https://api.telegram.org/bot{token}/sendMessage",
            {
                "chat_id": chat_id,
                "text": s_html,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
                **({"message_thread_id": thread_id} if thread_id is not None else {}),
            },
        )
        return

    if action.kind == "spd" and action.action == "tf" and ":" in action.arg2:
        from tinvest_signal_engine.adapters.telegram_command_replies import (
            send_photo_bytes,
        )
        from tinvest_signal_engine.services.visual_card_service import (
            build_spread_chart_card,
        )

        tf_code = action.arg1
        ta, tb = action.arg2.split(":", 1)
        answer_callback_query(client, token, cb_id, text=f"Спред {ta}/{tb} ({tf_code})…")
        card = build_spread_chart_card(ta, tb, timeframe=tf_code)
        if card is not None:
            png, caption, kb = card
            send_photo_bytes(
                client, token, chat_id=chat_id, png_bytes=png, caption=caption,
                reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=kb,
            )
        return

    if action.kind == "cmp" and action.action == "tf" and ":" in action.arg2:
        from tinvest_signal_engine.adapters.telegram_command_replies import (
            send_photo_bytes,
        )
        from tinvest_signal_engine.services.visual_card_service import (
            build_compare_chart_card,
        )

        tf_code = action.arg1
        ta, tb = action.arg2.split(":", 1)
        answer_callback_query(client, token, cb_id, text=f"{ta} vs {tb} ({tf_code})…")
        card = build_compare_chart_card(ta, tb, timeframe=tf_code)
        if card is not None:
            png, caption, kb = card
            send_photo_bytes(
                client, token, chat_id=chat_id, png_bytes=png, caption=caption,
                reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=kb,
            )
        return

    if action.kind == "quiz" and action.action == "vote":
        from tinvest_signal_engine.services.weekend_quiz_service import record_quiz_vote

        rc = build_redis_client()
        if rc is None:
            answer_callback_query(client, token, cb_id, text="Кэш недоступен")
            return
        cb_uid = str(user.get("id") or "")
        cb_name = user_name
        reply_note = record_quiz_vote(
            rc,
            quiz_id=action.arg1,
            user_id=cb_uid,
            user_name=cb_name,
            choice=action.arg2,
        )
        answer_callback_query(client, token, cb_id, text=reply_note, show_alert=False)
        return

    if action.kind == "note" and action.action == "del":
        from tinvest_signal_engine.adapters.redis_trader_notes import (
            RedisTraderNotesStore,
        )
        from tinvest_signal_engine.domain.telegram_callbacks import (
            build_notes_list_keyboard,
        )
        from tinvest_signal_engine.domain.trader_notes import format_notes_list_html

        rc = build_redis_client()
        if rc is None:
            answer_callback_query(client, token, cb_id, text="Кэш недоступен")
            return
        nstore = RedisTraderNotesStore(rc)
        cur = nstore.load()
        rem = tuple(n for n in cur if n.note_id != action.arg1)
        if len(rem) != len(cur):
            nstore.save(rem)
            answer_callback_query(client, token, cb_id, text="Заметка удалена")
        else:
            answer_callback_query(client, token, cb_id, text="Заметка уже удалена")
        if msg_id is not None:
            import json as _json

            _raw_np = rc.get("market:moex:prices")
            _np = _json.loads(_raw_np.decode("utf-8") if isinstance(_raw_np, (bytes, bytearray)) else str(_raw_np)) if _raw_np else {}
            _is_photo_msg = bool(msg.get("photo"))
            _n_text = format_notes_list_html(rem, moex_prices=_np)
            _n_kb = build_notes_list_keyboard(rem)
            if _is_photo_msg:
                import contextlib as _ctx

                from tinvest_signal_engine.adapters.telegram_command_replies import (
                    _safe_truncate_html as _trunc_html,
                )

                with _ctx.suppress(Exception):
                    client.post(
                        f"https://api.telegram.org/bot{token}/editMessageCaption",
                        json={
                            "chat_id": chat_id,
                            "message_id": int(msg_id),
                            "caption": _trunc_html(_n_text, 1024),
                            "parse_mode": "HTML",
                            "reply_markup": _n_kb or {"inline_keyboard": []},
                        },
                    )
            else:
                edit_message_text(
                    client, token, chat_id=chat_id, message_id=int(msg_id),
                    text=_n_text, reply_markup=_n_kb,
                )
        return

    if action.kind == "alert" and action.action == "repeat":
        from tinvest_signal_engine.adapters.redis_price_alerts import (
            RedisPriceAlertStore,
        )

        rc = build_redis_client()
        if rc is None:
            answer_callback_query(client, token, cb_id, text="Кэш недоступен")
            return
        cur = RedisPriceAlertStore(rc).load()
        found = next((a for a in cur if a.alert_id == action.arg1), None)
        if found is not None:
            answer_callback_query(
                client,
                token,
                cb_id,
                text=f"Алерт {found.ticker} уже активен",
            )
        else:
            answer_callback_query(
                client,
                token,
                cb_id,
                text="Создайте новый алерт: /alert TICKER > ЦЕНА",
                show_alert=True,
            )
        return

    if action.kind == "alert" and action.action == "del":
        from tinvest_signal_engine.adapters.redis_price_alerts import (
            RedisPriceAlertStore,
        )
        from tinvest_signal_engine.domain.price_alerts import format_alert_list_html
        from tinvest_signal_engine.domain.telegram_callbacks import (
            build_alert_list_keyboard,
        )

        rc = build_redis_client()
        if rc is None:
            answer_callback_query(client, token, cb_id, text="Кэш недоступен")
            return
        astore = RedisPriceAlertStore(rc)
        cur = astore.load()
        rem = tuple(a for a in cur if a.alert_id != action.arg1)
        if len(rem) != len(cur):
            astore.save(rem)
            answer_callback_query(client, token, cb_id, text="Алерт удалён")
        else:
            answer_callback_query(client, token, cb_id, text="Алерт уже удалён")
        if msg_id is not None:
            _a_text = format_alert_list_html(rem)
            _a_kb = build_alert_list_keyboard(rem)
            if msg.get("photo"):
                import contextlib as _ctx

                from tinvest_signal_engine.adapters.telegram_command_replies import (
                    _safe_truncate_html as _trunc_html,
                )

                with _ctx.suppress(Exception):
                    client.post(
                        f"https://api.telegram.org/bot{token}/editMessageCaption",
                        json={
                            "chat_id": chat_id,
                            "message_id": int(msg_id),
                            "caption": _trunc_html(_a_text, 1024),
                            "parse_mode": "HTML",
                            "reply_markup": _a_kb or {"inline_keyboard": []},
                        },
                    )
            else:
                edit_message_text(
                    client,
                    token,
                    chat_id=chat_id,
                    message_id=int(msg_id),
                    text=_a_text,
                    reply_markup=_a_kb,
                )
        return

    # Curve root-switcher buttons
    if action.kind == "crv" and action.arg1:
        from tinvest_signal_engine.adapters.telegram_command_replies import (
            send_photo_bytes,
        )
        from tinvest_signal_engine.services.visual_card_service import (
            build_futures_curve_card,
        )

        answer_callback_query(client, token, cb_id, text=f"Строю кривую {action.arg1}…")
        cv_card = build_futures_curve_card(action.arg1)
        if cv_card is not None:
            cv_png, cv_cap, cv_kb = cv_card
            send_photo_bytes(
                client, token, chat_id=chat_id, png_bytes=cv_png, caption=cv_cap,
                reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=cv_kb,
            )
        return

    # Stats window (7 / 14 / 30d) switcher buttons
    if action.kind == "win" and action.action in {"hr", "wd", "tp", "tt", "st"} and action.arg1 in {"7", "14", "30"}:
        from tinvest_signal_engine.adapters.telegram_command_replies import (
            send_photo_bytes,
        )
        from tinvest_signal_engine.services.visual_card_service import (
            build_hourly_stats_card,
            build_signal_stats_card,
            build_signal_types_card,
            build_top_tickers_card,
            build_weekday_stats_card,
        )

        w_days = int(action.arg1)
        answer_callback_query(client, token, cb_id, text=f"Период: {w_days} дн.…")
        if action.action == "hr":
            w_card = build_hourly_stats_card(days=w_days)
        elif action.action == "wd":
            w_card = build_weekday_stats_card(days=w_days)
        elif action.action == "tt":
            w_card = build_top_tickers_card(days=w_days)
        elif action.action == "st":
            w_card = build_signal_stats_card(days=w_days)
        else:
            w_card = build_signal_types_card(days=w_days)
        if w_card is not None:
            w_png, w_cap, w_kb = w_card
            send_photo_bytes(
                client, token, chat_id=chat_id, png_bytes=w_png, caption=w_cap,
                reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=w_kb,
            )
        return

    # News 1-tap ticker filter buttons
    if action.kind == "news" and action.action in {"all", "ticker"}:
        from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore
        from tinvest_signal_engine.adapters.telegram_command_replies import (
            send_photo_bytes,
        )
        from tinvest_signal_engine.domain.telegram_callbacks import (
            build_news_tickers_keyboard,
        )
        from tinvest_signal_engine.domain.telegram_commands import (
            format_news_command_html,
        )
        from tinvest_signal_engine.services.visual_card_service import (
            build_news_board_card,
        )

        t_filter = action.arg1 if action.action == "ticker" else ""
        answer_callback_query(client, token, cb_id, text=f"Новости {t_filter}…" if t_filter else "Все новости…")
        n_card = build_news_board_card(ticker_filter=t_filter)
        if n_card is not None:
            n_png, n_cap, n_kb = n_card
            send_photo_bytes(
                client, token, chat_id=chat_id, png_bytes=n_png, caption=n_cap,
                message_thread_id=thread_id, reply_markup=n_kb,
            )
            return
        rc = build_redis_client()
        n_clusters = RedisNewsHubStore(rc).recent_clusters(limit=60, min_impact=0) if rc is not None else ()
        n_html = format_news_command_html(n_clusters, ticker_filter=t_filter)
        n_kb = build_news_tickers_keyboard(n_clusters, active_ticker=t_filter)
        if msg_id is not None:
            edit_message_text(
                client, token, chat_id=chat_id, message_id=int(msg_id),
                text=n_html, reply_markup=n_kb,
            )
        else:
            send_command_reply(
                client,
                f"https://api.telegram.org/bot{token}/sendMessage",
                {
                    "chat_id": chat_id,
                    "text": n_html,
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                    "reply_markup": n_kb,
                    **({"message_thread_id": thread_id} if thread_id is not None else {}),
                },
            )
        return

    # 2b. Morning Plan ('План дня') quick-query ticker & profile setup buttons (0 LLM tokens)
    if action.kind == "plan":
        if action.action == "ticker" and action.arg1:
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                send_photo_bytes,
            )
            from tinvest_signal_engine.services.visual_card_service import (
                build_ticker_chart_card,
            )

            plan_ticker = action.arg1
            answer_callback_query(client, token, cb_id, text=f"Строю график {plan_ticker}…")
            card = build_ticker_chart_card(plan_ticker)
            if card is not None:
                png, caption, kb = card
                send_photo_bytes(
                    client, token, chat_id=chat_id, png_bytes=png, caption=caption,
                    reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=kb,
                )
            else:
                send_command_reply(
                    client,
                    f"https://api.telegram.org/bot{token}/sendMessage",
                    {
                        "chat_id": chat_id,
                        "text": (
                            f"Нет свежих свечей по <b>{html.escape(plan_ticker)}</b>; "
                            f"попробуйте <code>/snap {html.escape(plan_ticker)}</code>."
                        ),
                        "parse_mode": "HTML",
                        "disable_web_page_preview": True,
                        **({"reply_to_message_id": msg_id} if msg_id is not None else {}),
                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                    },
                )
            return
        if action.action == "profile":
            from tinvest_signal_engine.domain.trader_profile import (
                TraderProfile,
                format_profile_setup_html,
            )

            rc = build_redis_client()
            prof = RedisTraderProfileStore(rc).load() if rc is not None else TraderProfile()
            safe_bot = (bot_username or "ost_ap_bot").lstrip("@")
            answer_callback_query(client, token, cb_id, text="Настройка профиля…")
            reply_payload: dict[str, Any] = {
                "chat_id": chat_id,
                "text": format_profile_setup_html(prof, bot_username=safe_bot),
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
                "reply_markup": {
                    "inline_keyboard": [
                        [
                            {
                                "text": "🔐 Настроить в ЛС бота",
                                "url": f"https://t.me/{safe_bot}?start=profile",
                            }
                        ]
                    ]
                },
            }
            if msg_id is not None:
                reply_payload["reply_to_message_id"] = msg_id
            if thread_id is not None:
                reply_payload["message_thread_id"] = thread_id
            send_command_reply(
                client,
                f"https://api.telegram.org/bot{token}/sendMessage",
                reply_payload,
            )
            return
        answer_callback_query(client, token, cb_id, text="Кнопка устарела")
        return

    # 3. Signal quick-action buttons
    if action.kind == "sig":
        if action.action == "fb" and action.arg1 and action.arg2:
            _handle_signal_feedback_callback(
                rc=build_redis_client(),
                client=client,
                token=token,
                cb_id=cb_id,
                chat_id=chat_id,
                chat_type=str(chat.get("type") or "group"),
                msg_id=msg_id,
                thread_id=thread_id,
                user_id=user.get("id"),
                vote=action.arg1,
                ticker=action.arg2,
                answer_callback_query=answer_callback_query,
            )
            return
        ticker = action.arg1 if action.action != "paper" else action.arg2
        if action.action == "pivot" and ticker:
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                send_photo_bytes,
            )
            from tinvest_signal_engine.services.visual_card_service import (
                build_pivot_levels_card,
                build_pivot_levels_html,
            )

            answer_callback_query(client, token, cb_id, text=f"Пивот {ticker}…")
            pv_card = build_pivot_levels_card(ticker)
            if pv_card is not None:
                pv_png, pv_cap, pv_kb = pv_card
                send_photo_bytes(
                    client, token, chat_id=chat_id, png_bytes=pv_png, caption=pv_cap,
                    reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=pv_kb,
                )
            else:
                pv_txt, _ = build_pivot_levels_html(ticker)
                send_command_reply(
                    client,
                    f"https://api.telegram.org/bot{token}/sendMessage",
                    {
                        "chat_id": chat_id,
                        "text": pv_txt,
                        "parse_mode": "HTML",
                        "disable_web_page_preview": True,
                        "reply_to_message_id": msg_id,
                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                    },
                )
            return
        if action.action == "debrief" and ticker:
            from tinvest_signal_engine.adapters.redis_signal_lifecycle import (
                RedisSignalLifecycleStore,
            )
            from tinvest_signal_engine.domain.signal_lifecycle import (
                format_signal_debrief_html,
            )

            answer_callback_query(client, token, cb_id, text=f"Статус сигнала {ticker}…")
            rc = build_redis_client()
            rec = None
            if rc is not None:
                lstore = RedisSignalLifecycleStore(rc)
                rec = lstore.load_followup_by_message(chat_id, msg_id)
            send_command_reply(
                client,
                f"https://api.telegram.org/bot{token}/sendMessage",
                {
                    "chat_id": chat_id,
                    "text": format_signal_debrief_html(rec, ticker=ticker),
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                    "reply_to_message_id": msg_id,
                    **({"message_thread_id": thread_id} if thread_id is not None else {}),
                },
            )
            return
        if action.action == "atr" and ticker:
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                send_photo_bytes,
            )
            from tinvest_signal_engine.services.visual_card_service import (
                build_atr_stop_plan_card,
                build_atr_stop_plan_html,
            )

            answer_callback_query(client, token, cb_id, text=f"ATR-стоп {ticker}…")
            atr_card = build_atr_stop_plan_card(ticker, multiplier=1.5)
            if atr_card is not None:
                atr_png, atr_cap, atr_kb = atr_card
                send_photo_bytes(
                    client, token, chat_id=chat_id, png_bytes=atr_png, caption=atr_cap,
                    reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=atr_kb,
                )
            else:
                atr_txt, _ = build_atr_stop_plan_html(ticker, multiplier=1.5)
                send_command_reply(
                    client,
                    f"https://api.telegram.org/bot{token}/sendMessage",
                    {
                        "chat_id": chat_id,
                        "text": atr_txt,
                        "parse_mode": "HTML",
                        "disable_web_page_preview": True,
                        "reply_to_message_id": msg_id,
                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                    },
                )
            return
        if action.action == "tf" and action.arg2:
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                send_photo_bytes,
            )
            from tinvest_signal_engine.services.visual_card_service import (
                build_ticker_chart_card,
            )

            tf_code = action.arg1
            tf_ticker = action.arg2
            tf_ru = {"1d": "Сегодня", "3d": "3 дня", "7d": "7 дней", "4h": "Сегодня"}.get(tf_code, tf_code)
            answer_callback_query(client, token, cb_id, text=f"График {tf_ticker} ({tf_ru})…")
            card = build_ticker_chart_card(tf_ticker, timeframe=tf_code)
            if card is not None:
                png, caption, kb = card
                send_photo_bytes(
                    client, token, chat_id=chat_id, png_bytes=png, caption=caption,
                    reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=kb,
                )
            return
        if action.action == "chart" and ticker:
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                send_photo_bytes,
            )
            from tinvest_signal_engine.services.visual_card_service import (
                build_ticker_chart_card,
            )

            answer_callback_query(client, token, cb_id, text=f"Строю график {ticker}…")
            card = build_ticker_chart_card(ticker)
            if card is not None:
                png, caption, kb = card
                send_photo_bytes(
                    client, token, chat_id=chat_id, png_bytes=png, caption=caption,
                    reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=kb,
                )
            return
        if action.action == "watch" and ticker:
            from dataclasses import replace as _replace

            from tinvest_signal_engine.domain.futures_expiration import (
                tickers_refer_to_same_instrument,
            )
            from tinvest_signal_engine.domain.trader_profile import (
                _EQUITY_RENAME_ALIASES,
            )

            rc = build_redis_client()
            if rc is None:
                answer_callback_query(client, token, cb_id, text="Кэш временно недоступен")
                return
            store = RedisTraderProfileStore(rc)
            prof = store.load()
            norm_t = _EQUITY_RENAME_ALIASES.get(ticker.upper().strip(), ticker.upper().strip())
            matched = next(
                (w for w in prof.watchlist if w == norm_t or tickers_refer_to_same_instrument(w, norm_t)),
                None,
            )
            if matched is not None:
                updated = _replace(prof, watchlist=tuple(t for t in prof.watchlist if t != matched))
                store.save(updated)
                answer_callback_query(client, token, cb_id, text=f"Убрано из избранного: {matched}")
            else:
                updated = _replace(prof, watchlist=tuple(dict.fromkeys((*prof.watchlist, norm_t)))[:30])
                store.save(updated)
                answer_callback_query(client, token, cb_id, text=f"★ {norm_t} добавлен в избранное")
            return

        if action.action == "ask" and ticker:
            from tinvest_signal_engine.adapters.telegram_command_replies import (
                reply_memory_context,
            )

            answer_callback_query(client, token, cb_id, text=f"Готовлю разбор по {ticker}…")
            raw_msg_ctx = str(msg.get("text") or msg.get("caption") or "")[:1200] or None
            desk_query = TraderDeskQuery(
                query_text=f"Кратко разбери {ticker}: текущий контекст, уровни и где риск отмены",
                ticker=ticker,
                user_id=user.get("id"),
                user_name=user_name,
                chat_id=chat_id,
                message_id=msg_id,
                reply_to_text=raw_msg_ctx,
                reply_meta_command="sig:ask",
                reply_meta_ticker=ticker,
                reply_rich_context=raw_msg_ctx,
                desk_context=_append_desk_live_context(None, user_id=user.get("id")),
            )
            copilot_resp, market_ctx = use_case.answer_query(desk_query)
            out_html = format_trader_response_html(
                copilot_resp, market_context=market_ctx
            )
            reply_payload: dict[str, Any] = {
                "chat_id": chat_id,
                "text": out_html,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            }
            if msg_id is not None:
                reply_payload["reply_to_message_id"] = msg_id
            if thread_id is not None:
                reply_payload["message_thread_id"] = thread_id
            with reply_memory_context(command="sig:ask", ticker=ticker):
                send_resp = send_command_reply(
                    client,
                    f"https://api.telegram.org/bot{token}/sendMessage",
                    reply_payload,
                )
            if send_resp.status_code == 200:
                try:
                    sent_msg_id = (send_resp.json().get("result") or {}).get("message_id")
                except Exception:
                    sent_msg_id = None
                if sent_msg_id:
                    _record_message(
                        msg_id=int(sent_msg_id),
                        chat_id=chat_id,
                        text=out_html,
                        user_name="Деск",
                        is_bot=True,
                        reply_to_id=msg_id,
                        command="sig:ask",
                        ticker=ticker,
                    )
            return

        answer_callback_query(client, token, cb_id, text="Функция подключается на следующем этапе")
        return

    answer_callback_query(client, token, cb_id, text="Функция подключается на следующем этапе")


def run_cli_query(query_text: str, *, ticker: str | None = None) -> None:
    use_case = build_copilot_use_case()
    query = TraderDeskQuery(query_text=query_text, ticker=ticker)
    response, market = use_case.answer_query(query)
    html_output = format_trader_response_html(response, market_context=market)
    print("\n=== КОНСУЛЬТАЦИЯ ТРЕЙДИНГ-ДЕСКА ===")
    print(html_output)
    print("===================================\n")


def run_telegram_listener(
    *,
    bot_token: str | None = None,
    poll_timeout_seconds: int = 20,
    stop_event: Any | None = None,
) -> None:
    from tinvest_signal_engine.adapters.telegram_command_replies import (
        answer_callback_query,
        edit_message_text,
        reply_memory_context,
        send_command_reply,
        set_outgoing_message_observer,
        set_reply_memory_context,
    )
    from tinvest_signal_engine.adapters.telegram_command_routing import (
        accepts_command_topic,
        command_text_for_bot,
    )
    from tinvest_signal_engine.adapters.user_scope import (
        active_user_scope,
        set_active_user_id,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_main_menu_keyboard,
    )

    command_chat_id = load_secret("TELEGRAM_CHAT_ID", service_name="delivery_worker")
    command_thread_raw = load_secret("TELEGRAM_COMMAND_MESSAGE_THREAD_ID", service_name="delivery_worker")
    command_thread_id = int(command_thread_raw) if command_thread_raw and command_thread_raw.strip() else None
    token = (
        bot_token
        or os.getenv("TELEGRAM_BOT_TOKEN")
        or load_secret("TELEGRAM_BOT_TOKEN", service_name="delivery_worker")
    )
    if not token:
        token_file = os.getenv("TELEGRAM_BOT_TOKEN_FILE")
        if token_file and Path(token_file).is_file():
            try:
                with Path(token_file).open(encoding="utf-8") as fh:
                    token = fh.read().strip()
            except Exception as exc:
                logger.debug("Failed reading Telegram token file: %s", type(exc).__name__)

    if not token:
        logger.error("TELEGRAM_BOT_TOKEN is not configured")
        sys.exit(1)

    use_case = build_copilot_use_case()
    logger.info("Trade Desk Copilot Telegram listener starting...")

    # Identify bot username
    bot_username = "ost_ap_bot"
    bot_id: int | None = None
    from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client

    trust_telegram_env = os.environ.get("TELEGRAM_DIRECT_EGRESS", "false").lower() not in {
        "1",
        "true",
        "yes",
    }
    with telegram_http_client(timeout=10.0) as http_client:
        try:
            me_resp = http_client.get(f"https://api.telegram.org/bot{token}/getMe")
            if me_resp.status_code == 200:
                bot_info = me_resp.json().get("result", {})
                bot_username = str(bot_info.get("username") or "ost_ap_bot").lower()
                bot_id = bot_info.get("id")
                logger.info("Connected as bot @%s", bot_username)
        except Exception as ex:
            logger.warning("Could not fetch getMe: %s", ex)
        from tinvest_signal_engine.adapters.telegram_command_replies import (
            sync_bot_commands,
        )
        from tinvest_signal_engine.domain.telegram_commands import (
            build_bot_menu_commands_payload,
        )

        menu_commands = build_bot_menu_commands_payload()
        if sync_bot_commands(http_client, token, menu_commands, chat_id=command_chat_id):
            logger.info("Synced %d Telegram bot menu commands", len(menu_commands))
        else:
            logger.warning("Failed to sync Telegram bot menu commands")

    stop_requested = False

    def _sig_handler(_signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        logger.info("Shutdown requested")
        stop_requested = True

    import threading
    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGINT, _sig_handler)
        signal.signal(signal.SIGTERM, _sig_handler)

    offset = 0
    next_presence_poll_at = 0.0
    next_impact_probe_at = 0.0
    reaction_totals: dict[tuple[str, int], int] = {}
    client = telegram_http_client(timeout=poll_timeout_seconds + 5.0)
    set_outgoing_message_observer(_record_outgoing_bot_event)

    try:
        while not stop_requested and (stop_event is None or not stop_event.is_set()):
            try:
                now_mono = time.monotonic()
                if command_chat_id and now_mono >= next_presence_poll_at:
                    _sync_audience_presence(
                        bot_token=token,
                        command_chat_id=command_chat_id,
                        trust_env=trust_telegram_env,
                    )
                    next_presence_poll_at = now_mono + 900.0
                    next_impact_probe_at = now_mono + 60.0
                elif command_chat_id and now_mono >= next_impact_probe_at:
                    _probe_due_post_impacts(trust_env=trust_telegram_env)
                    next_impact_probe_at = now_mono + 60.0

                url = (
                    f"https://api.telegram.org/bot{token}/getUpdates"
                    f"?offset={offset}&timeout={poll_timeout_seconds}"
                    f"&allowed_updates=%5B%22message%22%2C%22callback_query%22"
                    f"%2C%22chat_member%22%2C%22message_reaction%22"
                    f"%2C%22message_reaction_count%22%5D"
                )
                resp = client.get(url)
                if resp.status_code == 409:
                    logger.warning(
                        "getUpdates returned 409 Conflict: another instance is polling Telegram with this bot token. Backing off for 15s..."
                    )
                    time.sleep(15.0)
                    continue
                if resp.status_code != 200:
                    logger.warning("getUpdates returned status %s: %s", resp.status_code, resp.text)
                    time.sleep(3.0)
                    continue

                data = resp.json()
                updates = data.get("result", [])
                for upd in updates:
                    set_reply_memory_context()
                    set_active_user_id(None)
                    upd_id = upd.get("update_id", 0)
                    offset = max(offset, upd_id + 1)

                    cm_upd = upd.get("chat_member")
                    if isinstance(cm_upd, dict):
                        cm_chat = cm_upd.get("chat") or {}
                        cm_chat_id = str(cm_chat.get("id") or "")
                        if not command_chat_id or cm_chat_id == str(command_chat_id):
                            was_active = _is_chat_member_active(cm_upd.get("old_chat_member"))
                            is_active = _is_chat_member_active(cm_upd.get("new_chat_member"))
                            cm_user = (cm_upd.get("new_chat_member") or {}).get("user") or cm_upd.get("from") or {}
                            if not bool(cm_user.get("is_bot")):
                                if not was_active and is_active:
                                    _record_audience_event(
                                        event_type="join",
                                        user_id=cm_user.get("id"),
                                        chat_type=str(cm_chat.get("type") or "supergroup"),
                                        name="member_joined",
                                    )
                                elif was_active and not is_active:
                                    _record_audience_event(
                                        event_type="leave",
                                        user_id=cm_user.get("id"),
                                        chat_type=str(cm_chat.get("type") or "supergroup"),
                                        name="member_left",
                                    )
                        continue

                    mr_upd = upd.get("message_reaction")
                    if isinstance(mr_upd, dict):
                        mr_chat = mr_upd.get("chat") or {}
                        mr_chat_id = str(mr_chat.get("id") or "")
                        if not command_chat_id or mr_chat_id == str(command_chat_id):
                            mr_user = mr_upd.get("user") or {}
                            if not bool(mr_user.get("is_bot")):
                                old_r = mr_upd.get("old_reaction") or []
                                new_r = mr_upd.get("new_reaction") or []
                                delta_r = len(new_r) - len(old_r)
                                if delta_r > 0:
                                    _record_audience_event(
                                        event_type="reaction",
                                        user_id=mr_user.get("id"),
                                        chat_type=str(mr_chat.get("type") or "supergroup"),
                                        name="reaction",
                                        count=delta_r,
                                    )
                        continue

                    mrc_upd = upd.get("message_reaction_count")
                    if isinstance(mrc_upd, dict):
                        mrc_chat = mrc_upd.get("chat") or {}
                        mrc_chat_id = str(mrc_chat.get("id") or "")
                        mrc_msg_id = mrc_upd.get("message_id")
                        if mrc_msg_id is not None and (not command_chat_id or mrc_chat_id == str(command_chat_id)):
                            total_cnt = sum(
                                int(item.get("total_count") or 0)
                                for item in (mrc_upd.get("reactions") or [])
                                if isinstance(item, dict)
                            )
                            rk = (mrc_chat_id, int(mrc_msg_id))
                            prev_cnt = reaction_totals.get(rk, 0)
                            if len(reaction_totals) > 1000:
                                for _old_rk in list(reaction_totals.keys())[:200]:
                                    reaction_totals.pop(_old_rk, None)
                            reaction_totals[rk] = total_cnt
                            if prev_cnt > 0 and total_cnt > prev_cnt:
                                _record_audience_event(
                                    event_type="reaction",
                                    chat_type=str(mrc_chat.get("type") or "channel"),
                                    name="reaction_anon",
                                    count=total_cnt - prev_cnt,
                                )
                        continue

                    cb_query = upd.get("callback_query")
                    if cb_query:
                        cb_data_raw = str(cb_query.get("data") or "")
                        cb_uid = (cb_query.get("from") or {}).get("id")
                        cb_msg = cb_query.get("message") or {}
                        cb_chat = cb_msg.get("chat") or {}
                        if not cb_data_raw.startswith("sig:fb:"):
                            cb_parts = cb_data_raw.split(":")
                            cb_label = ":".join(cb_parts[:2]) if len(cb_parts) >= 2 else cb_data_raw
                            cb_ticker = (
                                cb_parts[2].upper()
                                if len(cb_parts) >= 3
                                and re.fullmatch(r"[A-Za-z0-9._-]{1,16}", cb_parts[2])
                                else ""
                            )
                            _record_audience_event(
                                event_type="button",
                                user_id=cb_uid,
                                chat_type=str(cb_chat.get("type") or "group"),
                                thread_id=cb_msg.get("message_thread_id"),
                                name=cb_label,
                                ticker=cb_ticker,
                            )
                        with (
                            active_user_scope(cb_uid),
                            reply_memory_context(command=f"cb:{cb_data_raw.split(':', 2)[0]}" if cb_data_raw else "cb"),
                        ):
                            _handle_callback_query(
                                client=client,
                                token=token,
                                cb_query=cb_query,
                                use_case=use_case,
                                answer_callback_query=answer_callback_query,
                                edit_message_text=edit_message_text,
                                send_command_reply=send_command_reply,
                                bot_username=bot_username,
                            )
                        continue

                    message = upd.get("message")
                    if not message or "text" not in message:
                        continue

                    text = str(message.get("text") or "").strip()
                    chat = message.get("chat", {})
                    chat_id = chat.get("id")
                    chat_type = chat.get("type", "private")
                    msg_id = message.get("message_id")
                    thread_id = message.get("message_thread_id")
                    msg_user = message.get("from", {}) or {}
                    if not bool(msg_user.get("is_bot")) and (
                        chat_type == "private"
                        or not command_chat_id
                        or str(chat_id) == str(command_chat_id)
                    ):
                        from tinvest_signal_engine.domain.telegram_commands import (
                            parse_zero_token_command as _parse_ztc,
                        )

                        _ev_cmd = _parse_ztc(text)
                        _ev_ticker = extract_ticker_from_text(text) if (_ev_cmd or text.startswith("/")) else None
                        if _ev_cmd or text.startswith("/"):
                            _cmd_parts = text.split(maxsplit=2)
                            _base_cmd = _cmd_parts[0].split("@", 1)[0].lower()
                            if _base_cmd == "/start" and len(_cmd_parts) >= 2 and _cmd_parts[1].lower() == "profile":
                                _cmd_token = "/start:profile"
                            else:
                                _cmd_token = _ev_cmd or _base_cmd
                            _record_audience_event(
                                event_type="command",
                                user_id=msg_user.get("id"),
                                chat_type=str(chat_type),
                                thread_id=thread_id,
                                name=str(_cmd_token)[:40],
                                ticker=str(_ev_ticker or ""),
                            )
                        else:
                            _record_audience_event(
                                event_type="message",
                                user_id=msg_user.get("id"),
                                chat_type=str(chat_type),
                                thread_id=thread_id,
                                name="text",
                                ticker=str(extract_ticker_from_text(text) or ""),
                            )
                    reply_to = message.get("reply_to_message")
                    is_reply_to_bot = bool(
                        reply_to
                        and bot_id is not None
                        and reply_to.get("from", {}).get("id") == bot_id
                    )
                    is_mention = f"@{bot_username}" in text.lower()
                    if not accepts_command_topic(
                        chat_id=chat_id,
                        chat_type=chat_type,
                        thread_id=thread_id,
                        configured_chat_id=command_chat_id,
                        command_thread_id=command_thread_id,
                        is_reply_to_bot=is_reply_to_bot,
                        is_mention=is_mention,
                    ):
                        continue
                    routed_text = command_text_for_bot(text, bot_username)
                    if routed_text is None:
                        continue
                    text = routed_text
                    user = message.get("from", {})
                    user_name = user.get("username") or user.get("first_name") or "Трейдер"
                    set_active_user_id(user.get("id"))

                    # Determine if message is addressed to the bot
                    from tinvest_signal_engine.domain.telegram_commands import (
                        format_help_command_html,
                        parse_zero_token_command,
                    )

                    zero_token_cmd = parse_zero_token_command(text)
                    is_direct_chat = chat_type == "private"
                    _first_tok = (text.split(maxsplit=1)[0] if text.strip() else "").lower().split("@", 1)[0]
                    if zero_token_cmd is None and _first_tok == "/swing":
                        zero_token_cmd = "/swing"
                    is_help_command = _first_tok in {
                        "/start",
                        "/help",
                        "/commands",
                        "/команды",
                        "помощь",
                        "справка",
                    }
                    is_command = _first_tok in {
                        "/ask",
                        "/trader",
                        "/copilot",
                        "/ai",
                        "/desk",
                        "/анализ",
                        "/вопрос",
                    }

                    if not (is_direct_chat or is_command or is_mention or is_reply_to_bot or is_help_command or zero_token_cmd):
                        continue

                    set_reply_memory_context(
                        command=zero_token_cmd,
                        ticker=extract_ticker_from_text(text) if zero_token_cmd else None,
                    )

                    # T-Invest Read-Only portfolio connection commands (strict DM + token scrubbing)
                    if zero_token_cmd in {"/connect", "/disconnect", "/portfolio", "/pos"}:
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            delete_message as _del_msg,
                        )
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_document_file as _send_doc,
                        )
                        from tinvest_signal_engine.adapters.tinvest_portfolio_sync import (
                            sync_user_portfolio_once as _sync_pf,
                        )
                        from tinvest_signal_engine.adapters.tinvest_portfolio_sync import (
                            validate_and_connect_tinvest_token as _connect_tok,
                        )
                        from tinvest_signal_engine.adapters.tinvest_token_vault import (
                            RedisTInvestBrokerStore as _BrokerStore,
                        )
                        from tinvest_signal_engine.domain.broker_portfolio import (
                            format_broker_portfolio_html as _fmt_pf,
                        )
                        from tinvest_signal_engine.domain.broker_portfolio import (
                            format_connect_guide_html as _fmt_guide,
                        )
                        from tinvest_signal_engine.domain.broker_portfolio import (
                            format_connect_success_html as _fmt_ok,
                        )
                        from tinvest_signal_engine.services.market_pulse import (
                            build_redis_client as _brc_pf,
                        )

                        _pf_rc = _brc_pf()
                        _uid_raw = user.get("id")
                        _parts_cmd = text.split(maxsplit=1)
                        _cmd_arg = _parts_cmd[1].strip() if len(_parts_cmd) > 1 else ""
                        _pdf_candidates = (
                            os.getenv("TINVEST_GUIDE_PDF_PATH") or "",
                            str(Path(__file__).resolve().parents[1] / "assets" / "tinvest_portfolio_setup_guide.pdf"),
                            "/opt/investment-signals-pro/live-code/signal-engine/output/pdf/tinvest_portfolio_setup_guide.pdf",
                            "output/pdf/tinvest_portfolio_setup_guide.pdf",
                        )

                        if zero_token_cmd == "/connect":
                            looks_like_token = (
                                not any(ch.isspace() for ch in _cmd_arg)
                                and (len(_cmd_arg) >= 20 or _cmd_arg.startswith("t."))
                            )
                            if looks_like_token:
                                # Always scrub the raw token message immediately from Telegram history
                                if msg_id is not None:
                                    _del_msg(client, token, chat_id=chat_id, message_id=int(msg_id))
                                if not is_direct_chat:
                                    send_command_reply(
                                        client,
                                        f"https://api.telegram.org/bot{token}/sendMessage",
                                        {
                                            "chat_id": chat_id,
                                            "text": (
                                                "<b>Никогда не отправляйте API-токен в общий чат.</b>\n"
                                                "Сообщение удалено. Срочно отзовите этот ключ в Т-Инвестициях, "
                                                "выпустите новый Read-Only токен и отправьте его "
                                                f"<b>только в личку</b> @{html.escape(bot_username)}."
                                            ),
                                            "parse_mode": "HTML",
                                            **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                        },
                                    )
                                    continue
                                if _pf_rc is None or _uid_raw is None:
                                    _conn_reply = "Хранилище временно недоступно. Повторите через минуту."
                                else:
                                    _bstore = _BrokerStore(_pf_rc)
                                    _ok, _msg, _snap = _connect_tok(
                                        token=_cmd_arg,
                                        user_id=_uid_raw,
                                        chat_id=chat_id,
                                        user_name=user_name,
                                        store=_bstore,
                                        redis_client=_pf_rc,
                                    )
                                    _conn_reply = _fmt_ok(_snap) if (_ok and _snap is not None) else _msg
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": _conn_reply,
                                        "parse_mode": "HTML",
                                        "disable_web_page_preview": True,
                                    },
                                )
                                continue

                            # /connect or /connect guide -> send instructions + illustrated PDF guide
                            send_command_reply(
                                client,
                                f"https://api.telegram.org/bot{token}/sendMessage",
                                {
                                    "chat_id": chat_id,
                                    "text": _fmt_guide(bot_username),
                                    "parse_mode": "HTML",
                                    "disable_web_page_preview": True,
                                    "reply_to_message_id": msg_id,
                                    **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                },
                            )
                            for _pdf_p in _pdf_candidates:
                                if _pdf_p and Path(_pdf_p).is_file():
                                    _send_doc(
                                        client,
                                        token,
                                        chat_id=chat_id,
                                        file_path=_pdf_p,
                                        caption="PDF-инструкция: как безопасно выпустить Read-Only токен Т-Инвестиций и подключить портфель.",
                                        message_thread_id=thread_id,
                                    )
                                    break
                            continue

                        if zero_token_cmd == "/disconnect":
                            _removed = (
                                _BrokerStore(_pf_rc).delete_connection(_uid_raw)
                                if (_pf_rc is not None and _uid_raw is not None)
                                else False
                            )
                            _disc_txt = (
                                "<b>Ключ Т-Инвестиций отключён.</b>\n"
                                "Зашифрованный токен, кэш позиций и стрим удалены. "
                                "При желании отзовите ключ в настройках Т-Инвестиций."
                                if _removed
                                else "У вас нет подключённого ключа Т-Инвестиций. Подключение: <code>/connect</code>."
                            )
                            send_command_reply(
                                client,
                                f"https://api.telegram.org/bot{token}/sendMessage",
                                {
                                    "chat_id": chat_id,
                                    "text": _disc_txt,
                                    "parse_mode": "HTML",
                                    "reply_to_message_id": msg_id,
                                    **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                },
                            )
                            continue

                        if zero_token_cmd in {"/portfolio", "/pos"}:
                            _bstore = _BrokerStore(_pf_rc) if _pf_rc is not None else None
                            _snap = _bstore.load_snapshot(_uid_raw) if (_bstore and _uid_raw is not None) else None
                            if _snap is not None and _bstore is not None and is_direct_chat:
                                # Refresh live snapshot if stale > 30s on explicit /portfolio in DM
                                try:
                                    _age_s = (
                                        datetime.now(tz=UTC) - datetime.fromisoformat(_snap.synced_at)
                                    ).total_seconds()
                                except ValueError:
                                    _age_s = 999.0
                                if _age_s > 30.0:
                                    _fresh, _ = _sync_pf(
                                        user_id=_uid_raw,
                                        store=_bstore,
                                        redis_client=_pf_rc,
                                        stream_status=_snap.stream_status if _snap.stream_status == "LIVE" else "POLLING",
                                        notify_changes=False,
                                    )
                                    if _fresh is not None:
                                        _snap = _fresh
                            if _snap is not None:
                                _pf_html = _fmt_pf(_snap, is_private_chat=is_direct_chat, bot_username=bot_username)
                            else:
                                _pf_html = (
                                    "<b>Портфель Т-Инвестиций не подключён</b>\n"
                                    "Бот больше не требует вводить позиции вручную — просто подключите "
                                    "безопасный <b>Read-Only ключ</b> (только чтение, без прав торговли), "
                                    "и позиции будут зеркалироваться в реальном времени.\n\n"
                                    f"Подключение и PDF-инструкция: <code>/connect</code> в личке @{html.escape(bot_username)}."
                                )
                            send_command_reply(
                                client,
                                f"https://api.telegram.org/bot{token}/sendMessage",
                                {
                                    "chat_id": chat_id,
                                    "text": _pf_html,
                                    "parse_mode": "HTML",
                                    "disable_web_page_preview": True,
                                    "reply_to_message_id": msg_id,
                                    **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                },
                            )
                            continue

                    # Instant zero-token Telegram commands (bypass Gemini completely!)
                    if zero_token_cmd in {"/chart", "/compare", "/spread", "/topspreads", "/types", "/hours", "/weekdays", "/corr", "/heatmap", "/sectors", "/leaders", "/breadth", "/parity", "/fx", "/basis", "/pairs", "/vol", "/shadow", "/health", "/events", "/pulse", "/mood", "/week", "/recap", "/divergence", "/breakouts", "/toptickers", "/exp", "/session", "/stats", "/cbr", "/rr", "/bond", "/tax", "/compound", "/div", "/margin", "/kelly", "/riskcalc", "/fee", "/pnl", "/avg"}:
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.services.visual_card_service import (
                            build_avg_entry_card,
                            build_basis_card,
                            build_bond_yield_card,
                            build_breadth_card,
                            build_breakout_radar_card,
                            build_calendar_card,
                            build_cbr_benchmark_card,
                            build_compare_chart_card,
                            build_compound_growth_card,
                            build_correlation_matrix_card,
                            build_divergence_card,
                            build_dividend_card,
                            build_fee_breakdown_card,
                            build_futures_expiration_card,
                            build_fx_contour_card,
                            build_heatmap_card,
                            build_hourly_stats_card,
                            build_kelly_card,
                            build_margin_carry_card,
                            build_market_pulse_card,
                            build_moex_session_card,
                            build_movers_chart_card,
                            build_pairs_card,
                            build_parity_chart_card,
                            build_position_size_card,
                            build_recap_card,
                            build_rr_card,
                            build_ru_tax_card,
                            build_sector_bars_card,
                            build_shadow_lab_card,
                            build_signal_stats_card,
                            build_signal_types_card,
                            build_spread_chart_card,
                            build_system_health_card,
                            build_ticker_chart_card,
                            build_top_spreads_card,
                            build_top_tickers_card,
                            build_trade_pnl_card,
                            build_volatility_card,
                            build_weekday_stats_card,
                            build_weekly_scorecard_card,
                        )

                        card = None
                        if zero_token_cmd == "/shadow":
                            card = build_shadow_lab_card()
                        elif zero_token_cmd == "/health":
                            card = build_system_health_card()
                        elif zero_token_cmd == "/divergence":
                            card = build_divergence_card()
                        elif zero_token_cmd == "/breakouts":
                            card = build_breakout_radar_card()
                        elif zero_token_cmd == "/exp":
                            card = build_futures_expiration_card()
                        elif zero_token_cmd == "/session":
                            card = build_moex_session_card()
                        elif zero_token_cmd == "/stats":
                            st_toks = text.split()[1:]
                            st_days = 7
                            if st_toks:
                                try:
                                    st_days = max(1, min(90, int(st_toks[0])))
                                except ValueError:
                                    st_days = 7
                            card = build_signal_stats_card(days=st_days)
                        elif zero_token_cmd == "/cbr":
                            from tinvest_signal_engine.domain.cbr_benchmark import (
                                format_cbr_usage_html,
                            )

                            c_toks = text.split()[1:]
                            try:
                                c_rate = float(c_toks[0].replace(",", ".").replace("%", "")) if c_toks else None
                                c_target = float(c_toks[1].replace(",", ".").replace("%", "")) if len(c_toks) >= 2 else None
                                card = build_cbr_benchmark_card(key_rate_pct=c_rate, target_yield_pct=c_target)
                            except ValueError as exc:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": f"⚠️ {html.escape(str(exc))}\n\n{format_cbr_usage_html()}",
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                        elif zero_token_cmd == "/rr":
                            from tinvest_signal_engine.domain.rr_calculator import (
                                format_rr_usage_html,
                            )

                            rr_toks = text.split()[1:]
                            if len(rr_toks) < 3:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": format_rr_usage_html(),
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                            try:
                                rr_stop = float(rr_toks[1].replace(",", "."))
                                rr_target = float(rr_toks[2].replace(",", "."))
                                card = build_rr_card(rr_toks[0], rr_stop, rr_target)
                            except ValueError as exc:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": f"⚠️ {html.escape(str(exc))}\n\n{format_rr_usage_html()}",
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                        elif zero_token_cmd == "/bond":
                            from tinvest_signal_engine.domain.bond_calculator import (
                                format_bond_usage_html,
                            )

                            b_toks = text.split()[1:]
                            if len(b_toks) < 3:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": format_bond_usage_html(),
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                            try:
                                b_price = float(b_toks[0].replace(",", ".").replace("%", ""))
                                b_raw_c = b_toks[1].strip().replace(",", ".")
                                b_coup = float(b_raw_c[:-1]) * 10.0 if b_raw_c.endswith("%") else float(b_raw_c.replace("₽", ""))
                                b_years = float(b_toks[2].replace(",", "."))
                                b_cnt = int(b_toks[3]) if len(b_toks) >= 4 else 2
                                card = build_bond_yield_card(b_price, b_coup, b_years, coupons_per_year=b_cnt)
                            except ValueError as exc:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": f"⚠️ {html.escape(str(exc))}\n\n{format_bond_usage_html()}",
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                        elif zero_token_cmd == "/tax":
                            from tinvest_signal_engine.domain.ru_tax_calculator import (
                                format_ru_tax_usage_html,
                            )

                            tx_toks = text.split()[1:]
                            if not tx_toks:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": format_ru_tax_usage_html(),
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                            try:
                                tx_gross = float(tx_toks[0].replace(",", ".").replace("₽", ""))
                                tx_loss = float(tx_toks[1].replace(",", ".").replace("₽", "")) if len(tx_toks) >= 2 else 0.0
                                card = build_ru_tax_card(tx_gross, loss_offset_rub=tx_loss)
                            except ValueError as exc:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": f"⚠️ {html.escape(str(exc))}\n\n{format_ru_tax_usage_html()}",
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                        elif zero_token_cmd == "/compound":
                            from tinvest_signal_engine.domain.compound_calculator import (
                                compute_drawdown_recovery_pct,
                                format_compound_usage_html,
                                format_drawdown_recovery_html,
                            )

                            cp_toks = text.split()[1:]
                            if len(cp_toks) == 1 and cp_toks[0].endswith("%"):
                                try:
                                    dd_val = float(cp_toks[0].replace("%", "").replace(",", "."))
                                except ValueError:
                                    dd_val = 0.0
                                rec = compute_drawdown_recovery_pct(dd_val)
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": format_drawdown_recovery_html(dd_val, rec) if rec is not None else format_compound_usage_html(),
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                            if len(cp_toks) < 3:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": format_compound_usage_html(),
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                            try:
                                cp_start = float(cp_toks[0].replace(",", "."))
                                cp_pct = float(cp_toks[1].replace(",", ".").replace("%", ""))
                                cp_months = int(cp_toks[2])
                                card = build_compound_growth_card(start_rub=cp_start, monthly_pct=cp_pct, months=cp_months)
                            except ValueError:
                                card = None
                            if card is None:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": format_compound_usage_html(),
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                        elif zero_token_cmd == "/div":
                            from tinvest_signal_engine.domain.dividend_calculator import (
                                format_div_usage_html,
                            )

                            dv_toks = text.split()[1:]
                            if len(dv_toks) < 2:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": format_div_usage_html(),
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                            try:
                                dv_val = float(dv_toks[1].replace(",", "."))
                                dv_qty = float(dv_toks[2].replace(",", ".")) if len(dv_toks) >= 3 else None
                                card = build_dividend_card(dv_toks[0], dv_val, qty=dv_qty)
                            except ValueError as exc:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": f"⚠️ {html.escape(str(exc))}\n\n{format_div_usage_html()}",
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                        elif zero_token_cmd == "/margin":
                            from tinvest_signal_engine.domain.margin_calculator import (
                                DEFAULT_MARGIN_RATE_PCT,
                                format_margin_usage_html,
                            )

                            mg_toks = text.split()[1:]
                            if len(mg_toks) < 2:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": format_margin_usage_html(),
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                            try:
                                mg_not = float(mg_toks[0].replace(",", "."))
                                mg_lev = float(mg_toks[1].replace(",", "."))
                                mg_rate = float(mg_toks[2].replace(",", ".")) if len(mg_toks) >= 3 else DEFAULT_MARGIN_RATE_PCT
                                card = build_margin_carry_card(notional_rub=mg_not, leverage=mg_lev, annual_rate_pct=mg_rate)
                            except ValueError:
                                card = None
                            if card is None:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": format_margin_usage_html(),
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                        elif zero_token_cmd == "/kelly":
                            from tinvest_signal_engine.domain.kelly_calculator import (
                                format_kelly_usage_html,
                            )

                            kl_toks = text.split()[1:]
                            if len(kl_toks) >= 3:
                                try:
                                    kl_wr = float(kl_toks[0].replace(",", ".").replace("%", ""))
                                    kl_aw = float(kl_toks[1].replace(",", ".").replace("%", ""))
                                    kl_al = float(kl_toks[2].replace(",", ".").replace("%", ""))
                                    card = build_kelly_card(win_rate_pct=kl_wr, avg_win_pct=kl_aw, avg_loss_pct=kl_al)
                                except ValueError:
                                    card = None
                            else:
                                card = build_kelly_card()
                            if card is None:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": format_kelly_usage_html(),
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                        elif zero_token_cmd == "/riskcalc":
                            from tinvest_signal_engine.domain.risk_calculator import (
                                format_riskcalc_usage_html,
                            )

                            rc_toks = text.split()[1:]
                            if len(rc_toks) < 2:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": format_riskcalc_usage_html(),
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                            try:
                                rc_risk = float(rc_toks[2].replace(",", ".").replace(" ", "")) if len(rc_toks) >= 3 else None
                                card = build_position_size_card(rc_toks[0], rc_toks[1], risk_rub=rc_risk)
                            except ValueError as exc:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": f"⚠️ {html.escape(str(exc))}",
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                        elif zero_token_cmd == "/fee":
                            from tinvest_signal_engine.domain.moex_fee_calculator import (
                                format_fee_usage_html,
                            )

                            f_toks = text.split()[1:]
                            if len(f_toks) < 2:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": format_fee_usage_html(),
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                            try:
                                f_qty = float(f_toks[1].replace(",", ".").replace(" ", ""))
                                f_side = f_toks[2].strip().lower() if len(f_toks) >= 3 else "long"
                                card = build_fee_breakdown_card(f_toks[0], f_qty, side=f_side)
                            except ValueError as exc:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": f"⚠️ {html.escape(str(exc))}\n\n{format_fee_usage_html()}",
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                        elif zero_token_cmd == "/pnl":
                            from tinvest_signal_engine.domain.trade_math import (
                                format_pnl_usage_html,
                            )

                            pn_toks = text.split()[1:]
                            if len(pn_toks) < 3:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": format_pnl_usage_html(),
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                            try:
                                pn_e = float(pn_toks[0].replace(",", "."))
                                pn_x = float(pn_toks[1].replace(",", "."))
                                pn_q = float(pn_toks[2].replace(",", "."))
                                pn_s = pn_toks[3].strip().lower() if len(pn_toks) >= 4 else "long"
                                card = build_trade_pnl_card(pn_e, pn_x, pn_q, side=pn_s)
                            except ValueError:
                                card = None
                            if card is None:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": format_pnl_usage_html(),
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                        elif zero_token_cmd == "/avg":
                            from tinvest_signal_engine.domain.trade_math import (
                                format_avg_usage_html,
                            )

                            av_toks = text.split()[1:]
                            if len(av_toks) < 4 or len(av_toks) % 2 != 0:
                                card = None
                            else:
                                try:
                                    av_legs = [
                                        (float(av_toks[i].replace(",", ".")), float(av_toks[i + 1].replace(",", ".")))
                                        for i in range(0, len(av_toks), 2)
                                    ]
                                    card = build_avg_entry_card(av_legs)
                                except ValueError:
                                    card = None
                            if card is None:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": format_avg_usage_html(),
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                        elif zero_token_cmd == "/toptickers":
                            tt_toks = text.split()[1:]
                            tt_days = 14
                            if tt_toks:
                                try:
                                    tt_days = max(1, min(90, int(tt_toks[0])))
                                except ValueError:
                                    tt_days = 14
                            card = build_top_tickers_card(days=tt_days)
                        elif zero_token_cmd == "/vol":
                            card = build_volatility_card()
                        elif zero_token_cmd == "/pairs":
                            card = build_pairs_card()
                        elif zero_token_cmd == "/basis":
                            card = build_basis_card()
                        elif zero_token_cmd == "/fx":
                            card = build_fx_contour_card()
                        elif zero_token_cmd == "/breadth":
                            card = build_breadth_card()
                        elif zero_token_cmd == "/types":
                            t_toks = text.split()[1:]
                            t_days = 14
                            if t_toks:
                                try:
                                    t_days = max(1, min(90, int(t_toks[0])))
                                except ValueError:
                                    t_days = 14
                            card = build_signal_types_card(days=t_days)
                        elif zero_token_cmd == "/weekdays":
                            w_toks = text.split()[1:]
                            w_days = 14
                            if w_toks:
                                try:
                                    w_days = max(1, min(90, int(w_toks[0])))
                                except ValueError:
                                    w_days = 14
                            card = build_weekday_stats_card(days=w_days)
                        elif zero_token_cmd == "/hours":
                            h_toks = text.split()[1:]
                            h_days = 14
                            if h_toks:
                                try:
                                    h_days = max(1, min(90, int(h_toks[0])))
                                except ValueError:
                                    h_days = 14
                            card = build_hourly_stats_card(days=h_days)
                        elif zero_token_cmd == "/topspreads":
                            card = build_top_spreads_card()
                        elif zero_token_cmd == "/spread":
                            sp_tokens = text.split()[1:]
                            if len(sp_tokens) < 2:
                                card = build_top_spreads_card() or build_pairs_card()
                            else:
                                sp_a = sp_tokens[0].strip().upper()
                                sp_b = sp_tokens[1].strip().upper()
                                sp_tf = sp_tokens[2].strip() if len(sp_tokens) >= 3 else "3d"
                                card = build_spread_chart_card(sp_a, sp_b, timeframe=sp_tf)
                        elif zero_token_cmd == "/events":
                            card = build_calendar_card()
                        elif zero_token_cmd == "/parity":
                            card = build_parity_chart_card()
                        elif zero_token_cmd == "/leaders":
                            card = build_movers_chart_card()
                        elif zero_token_cmd == "/sectors":
                            card = build_sector_bars_card()
                        elif zero_token_cmd == "/corr":
                            corr_tickers = [tok.strip().upper() for tok in text.split()[1:7] if tok.strip()]
                            card = build_correlation_matrix_card(corr_tickers)
                        elif zero_token_cmd == "/recap":
                            card = build_recap_card()
                        elif zero_token_cmd == "/compare":
                            cmp_tokens = text.split()[1:]
                            if len(cmp_tokens) < 2:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": "Укажите 2 тикера. Пример: <code>/compare SBER GAZP</code> или <code>/compare SBER SBERP 3d</code> (4h / 1d / 3d)",
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                            cmp_a = cmp_tokens[0].strip().upper()
                            cmp_b = cmp_tokens[1].strip().upper()
                            cmp_tf = cmp_tokens[2].strip() if len(cmp_tokens) >= 3 else "1d"
                            card = build_compare_chart_card(cmp_a, cmp_b, timeframe=cmp_tf)
                        elif zero_token_cmd == "/chart":
                            c_tokens = text.split()[1:]
                            chart_ticker = c_tokens[0].strip().upper() if c_tokens else ""
                            chart_tf = c_tokens[1].strip() if len(c_tokens) >= 2 else "1d"
                            if not chart_ticker:
                                send_command_reply(
                                    client,
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    {
                                        "chat_id": chat_id,
                                        "text": "Укажите тикер. Пример: <code>/chart SBER</code> или <code>/chart SBER 3d</code> (1d / 3d / 7d)",
                                        "parse_mode": "HTML",
                                        "reply_to_message_id": msg_id,
                                        **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                    },
                                )
                                continue
                            card = build_ticker_chart_card(chart_ticker, timeframe=chart_tf)
                        elif zero_token_cmd == "/heatmap":
                            card = build_heatmap_card()
                        elif zero_token_cmd == "/week":
                            card = build_weekly_scorecard_card(
                                user_id=str(user.get("id") or user_name),
                                user_name=user_name,
                            )
                        elif zero_token_cmd in {"/pulse", "/mood"}:
                            card = build_market_pulse_card()

                        if card is not None:
                            png, caption, kb = card
                            send_photo_bytes(
                                client,
                                token,
                                chat_id=chat_id,
                                png_bytes=png,
                                caption=caption,
                                reply_to_message_id=msg_id,
                                message_thread_id=thread_id,
                                reply_markup=kb,
                            )
                        else:
                            send_command_reply(
                                client,
                                f"https://api.telegram.org/bot{token}/sendMessage",
                                {
                                    "chat_id": chat_id,
                                    "text": "Данных для карточки пока недостаточно — попробуйте через минуту.",
                                    "reply_to_message_id": msg_id,
                                    **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                },
                            )
                        continue

                    if zero_token_cmd == "/stress":
                        if not is_direct_chat:
                            send_command_reply(
                                client,
                                f"https://api.telegram.org/bot{token}/sendMessage",
                                {
                                    "chat_id": chat_id,
                                    "text": "<b>🔒 Стресс-тест портфеля</b>\nЛичные позиции доступны только в ЛС с ботом.",
                                    "parse_mode": "HTML",
                                    "reply_to_message_id": msg_id,
                                    **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                },
                            )
                            continue
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.services.visual_card_service import (
                            build_portfolio_stress_card,
                            build_portfolio_stress_html,
                        )

                        uid_st = str(user.get("id") or user_name)
                        st_card = build_portfolio_stress_card(user_id=uid_st, user_name=user_name)
                        if st_card is not None:
                            st_png, st_cap, st_kb = st_card
                            send_photo_bytes(
                                client, token, chat_id=chat_id, png_bytes=st_png, caption=st_cap,
                                reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=st_kb,
                            )
                            continue
                        st_html = build_portfolio_stress_html(user_id=uid_st, user_name=user_name)
                        send_command_reply(
                            client,
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            {
                                "chat_id": chat_id,
                                "text": st_html,
                                "parse_mode": "HTML",
                                "disable_web_page_preview": True,
                                "reply_to_message_id": msg_id,
                                **({"message_thread_id": thread_id} if thread_id is not None else {}),
                            },
                        )
                        continue

                    if zero_token_cmd in {"/riskmap", "/mybrief", "/myjournal", "/crowd", "/anomalies", "/newsspeed", "/gaps", "/carry", "/quiz", "/swing"}:
                        if zero_token_cmd in {"/riskmap", "/mybrief", "/myjournal"} and not is_direct_chat:
                            send_command_reply(
                                client,
                                f"https://api.telegram.org/bot{token}/sendMessage",
                                {
                                    "chat_id": chat_id,
                                    "text": "<b>🔒 Личные данные портфеля</b>\nКоманда доступна только в ЛС с ботом.",
                                    "parse_mode": "HTML",
                                    "reply_to_message_id": msg_id,
                                    **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                },
                            )
                            continue
                        from tinvest_signal_engine.services.market_pulse import (
                            build_redis_client,
                        )

                        uid_ext = str(user.get("id") or user_name)
                        rc_ext = build_redis_client()
                        ext_kb: dict[str, object] | None = None
                        if zero_token_cmd == "/riskmap":
                            from tinvest_signal_engine.services.portfolio_guardian_worker import (
                                render_riskmap_for_user,
                            )

                            ext_html = render_riskmap_for_user(rc_ext, uid_ext) if rc_ext is not None else "Кэш временно недоступен."
                        elif zero_token_cmd == "/mybrief":
                            from tinvest_signal_engine.services.portfolio_guardian_worker import (
                                render_personal_morning_briefing_for_user,
                            )

                            ext_html = render_personal_morning_briefing_for_user(rc_ext, uid_ext) if rc_ext is not None else "Кэш временно недоступен."
                        elif zero_token_cmd == "/myjournal":
                            from tinvest_signal_engine.services.portfolio_guardian_worker import (
                                render_broker_trade_audit_for_user,
                            )

                            ext_html = render_broker_trade_audit_for_user(rc_ext, uid_ext, days=7) if rc_ext is not None else "Кэш временно недоступен."
                        elif zero_token_cmd == "/quiz":
                            from tinvest_signal_engine.services.weekend_quiz_service import (
                                render_quiz_status_html,
                            )

                            ext_html, ext_kb = render_quiz_status_html(rc_ext)
                        elif zero_token_cmd == "/gaps":
                            from tinvest_signal_engine.adapters.telegram_command_replies import (
                                send_photo_bytes,
                            )
                            from tinvest_signal_engine.services.preopen_gap_service import (
                                build_preopen_gaps_card,
                                render_preopen_gaps_html,
                            )

                            try:
                                gaps_card = build_preopen_gaps_card(rc_ext)
                            except Exception as exc:
                                logger.warning("Interactive /gaps PNG render failed: %s", type(exc).__name__)
                                gaps_card = None
                            if gaps_card is not None:
                                g_png, g_cap, g_kb, _ = gaps_card
                                g_resp = send_photo_bytes(
                                    client,
                                    token,
                                    chat_id=chat_id,
                                    png_bytes=g_png,
                                    caption=g_cap,
                                    reply_to_message_id=msg_id,
                                    message_thread_id=thread_id,
                                    reply_markup=g_kb,
                                )
                                if g_resp is not None and g_resp.status_code == 200:
                                    continue
                            ext_html = render_preopen_gaps_html(rc_ext)
                        else:
                            ext_html = _render_zero_token_command(zero_token_cmd, text)
                        ext_payload: dict[str, Any] = {
                            "chat_id": chat_id,
                            "text": ext_html,
                            "parse_mode": "HTML",
                            "disable_web_page_preview": True,
                            "reply_to_message_id": msg_id,
                            **({"message_thread_id": thread_id} if thread_id is not None else {}),
                        }
                        if ext_kb is not None:
                            ext_payload["reply_markup"] = ext_kb
                        send_command_reply(
                            client,
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            ext_payload,
                        )
                        continue

                    if zero_token_cmd == "/check":
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.domain.futures_expiration import (
                            normalize_user_ticker_query,
                        )
                        from tinvest_signal_engine.domain.telegram_callbacks import (
                            build_signal_action_keyboard,
                        )
                        from tinvest_signal_engine.services.visual_card_service import (
                            build_pretrade_checklist_card,
                            build_pretrade_checklist_html,
                        )

                        ck_tokens = text.split()[1:]
                        ck_ticker = normalize_user_ticker_query(ck_tokens[0]) if ck_tokens else ""
                        ck_side_raw = ck_tokens[1].strip().lower() if len(ck_tokens) >= 2 else "long"
                        ck_side = "short" if ck_side_raw in {"short", "шорт", "продажа", "sell", "ш"} else "long"
                        if ck_ticker:
                            ck_card = build_pretrade_checklist_card(ck_ticker, ck_side)
                            if ck_card is not None:
                                ck_png, ck_cap, ck_kb = ck_card
                                send_photo_bytes(
                                    client, token, chat_id=chat_id, png_bytes=ck_png, caption=ck_cap,
                                    reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=ck_kb,
                                )
                                continue
                        ck_html, ck_resolved = build_pretrade_checklist_html(ck_ticker, ck_side)
                        ck_payload: dict[str, Any] = {
                            "chat_id": chat_id,
                            "text": ck_html,
                            "parse_mode": "HTML",
                            "disable_web_page_preview": True,
                            "reply_to_message_id": msg_id,
                            **({"message_thread_id": thread_id} if thread_id is not None else {}),
                        }
                        if ck_resolved:
                            ck_kb = build_signal_action_keyboard(ck_resolved, ck_side)
                            if ck_kb is not None:
                                ck_payload["reply_markup"] = ck_kb
                        send_command_reply(
                            client,
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            ck_payload,
                        )
                        continue

                    if zero_token_cmd == "/atr":
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.domain.atr_stops import (
                            format_atr_usage_html,
                        )
                        from tinvest_signal_engine.domain.telegram_callbacks import (
                            build_signal_action_keyboard,
                        )
                        from tinvest_signal_engine.services.visual_card_service import (
                            build_atr_stop_plan_card,
                            build_atr_stop_plan_html,
                        )

                        atr_tokens = text.split()[1:]
                        if not atr_tokens:
                            atr_html, atr_resolved = format_atr_usage_html(), ""
                        else:
                            atr_mult = 1.5
                            if len(atr_tokens) >= 2:
                                try:
                                    atr_mult = float(atr_tokens[1].replace(",", ".").replace("x", "").replace("×", ""))
                                except ValueError:
                                    atr_mult = 1.5
                            atr_card = build_atr_stop_plan_card(atr_tokens[0], multiplier=atr_mult)
                            if atr_card is not None:
                                atr_png, atr_cap, atr_kb = atr_card
                                send_photo_bytes(
                                    client, token, chat_id=chat_id, png_bytes=atr_png, caption=atr_cap,
                                    reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=atr_kb,
                                )
                                continue
                            atr_html, atr_resolved = build_atr_stop_plan_html(atr_tokens[0], multiplier=atr_mult)
                        atr_payload: dict[str, Any] = {
                            "chat_id": chat_id,
                            "text": atr_html,
                            "parse_mode": "HTML",
                            "disable_web_page_preview": True,
                            "reply_to_message_id": msg_id,
                            **({"message_thread_id": thread_id} if thread_id is not None else {}),
                        }
                        if atr_resolved:
                            atr_kb = build_signal_action_keyboard(atr_resolved, exclude_actions=frozenset({"atr"}))
                            if atr_kb is not None:
                                atr_payload["reply_markup"] = atr_kb
                        send_command_reply(client, f"https://api.telegram.org/bot{token}/sendMessage", atr_payload)
                        continue

                    if zero_token_cmd == "/pivot":
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.domain.pivot_levels import (
                            format_pivot_usage_html,
                        )
                        from tinvest_signal_engine.domain.telegram_callbacks import (
                            build_signal_action_keyboard,
                        )
                        from tinvest_signal_engine.services.visual_card_service import (
                            build_pivot_levels_card,
                            build_pivot_levels_html,
                        )

                        pv_tokens = text.split()[1:]
                        if not pv_tokens:
                            pv_html, pv_resolved = format_pivot_usage_html(), ""
                        else:
                            pv_card = build_pivot_levels_card(pv_tokens[0])
                            if pv_card is not None:
                                pv_png, pv_cap, pv_kb = pv_card
                                send_photo_bytes(
                                    client, token, chat_id=chat_id, png_bytes=pv_png, caption=pv_cap,
                                    reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=pv_kb,
                                )
                                continue
                            pv_html, pv_resolved = build_pivot_levels_html(pv_tokens[0])
                        pv_payload: dict[str, Any] = {
                            "chat_id": chat_id,
                            "text": pv_html,
                            "parse_mode": "HTML",
                            "disable_web_page_preview": True,
                            "reply_to_message_id": msg_id,
                            **({"message_thread_id": thread_id} if thread_id is not None else {}),
                        }
                        if pv_resolved:
                            pv_kb = build_signal_action_keyboard(pv_resolved, exclude_actions=frozenset({"pivot"}))
                            if pv_kb is not None:
                                pv_payload["reply_markup"] = pv_kb
                        send_command_reply(client, f"https://api.telegram.org/bot{token}/sendMessage", pv_payload)
                        continue

                    if zero_token_cmd == "/oi":
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.services.forts_positioning_service import (
                            build_oi_card_or_html,
                        )
                        from tinvest_signal_engine.services.market_pulse import (
                            build_redis_client,
                        )

                        oi_tokens = text.split()[1:]
                        oi_ticker = oi_tokens[0].strip().upper() if oi_tokens else ""
                        oi_png, oi_html, oi_kb = build_oi_card_or_html(build_redis_client(), oi_ticker)
                        if oi_png is not None:
                            send_photo_bytes(
                                client,
                                token,
                                chat_id=chat_id,
                                png_bytes=oi_png,
                                caption=oi_html,
                                reply_to_message_id=msg_id,
                                message_thread_id=thread_id,
                                reply_markup=oi_kb,
                            )
                            continue
                        oi_payload: dict[str, Any] = {
                            "chat_id": chat_id,
                            "text": oi_html,
                            "parse_mode": "HTML",
                            "disable_web_page_preview": True,
                            "reply_to_message_id": msg_id,
                            **({"message_thread_id": thread_id} if thread_id is not None else {}),
                        }
                        if oi_kb is not None:
                            oi_payload["reply_markup"] = oi_kb
                        send_command_reply(client, f"https://api.telegram.org/bot{token}/sendMessage", oi_payload)
                        continue

                    if zero_token_cmd == "/snap":
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.domain.telegram_callbacks import (
                            build_signal_action_keyboard,
                        )
                        from tinvest_signal_engine.services.visual_card_service import (
                            build_ticker_snapshot_card,
                            build_ticker_snapshot_html,
                        )

                        sn_tokens = text.split()[1:]
                        sn_ticker = sn_tokens[0].strip().upper() if sn_tokens else ""
                        if sn_ticker:
                            sn_card = build_ticker_snapshot_card(sn_ticker)
                            if sn_card is not None:
                                sn_png, sn_cap, sn_kb = sn_card
                                send_photo_bytes(
                                    client, token, chat_id=chat_id, png_bytes=sn_png, caption=sn_cap,
                                    reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=sn_kb,
                                )
                                continue
                        sn_html, sn_resolved = build_ticker_snapshot_html(sn_ticker)
                        sn_payload: dict[str, Any] = {
                            "chat_id": chat_id,
                            "text": sn_html,
                            "parse_mode": "HTML",
                            "disable_web_page_preview": True,
                            "reply_to_message_id": msg_id,
                            **({"message_thread_id": thread_id} if thread_id is not None else {}),
                        }
                        if sn_resolved:
                            sn_kb = build_signal_action_keyboard(sn_resolved)
                            if sn_kb is not None:
                                sn_payload["reply_markup"] = sn_kb
                        send_command_reply(
                            client,
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            sn_payload,
                        )
                        continue

                    if zero_token_cmd == "/curve":
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.services.visual_card_service import (
                            build_futures_curve_card,
                            build_futures_curves_overview_card,
                            build_futures_curves_overview_html,
                            build_futures_curves_overview_with_kb,
                        )

                        cv_tokens = text.split()[1:]
                        if not cv_tokens:
                            cv_ov_card = build_futures_curves_overview_card()
                            if cv_ov_card is not None:
                                cv_png, cv_cap, cv_kb = cv_ov_card
                                send_photo_bytes(
                                    client, token, chat_id=chat_id, png_bytes=cv_png, caption=cv_cap,
                                    reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=cv_kb,
                                )
                                continue
                            cv_txt, cv_kb = build_futures_curves_overview_with_kb()
                            cv_payload: dict[str, Any] = {
                                "chat_id": chat_id,
                                "text": cv_txt,
                                "parse_mode": "HTML",
                                "disable_web_page_preview": True,
                                "reply_to_message_id": msg_id,
                                **({"message_thread_id": thread_id} if thread_id is not None else {}),
                            }
                            if cv_kb is not None:
                                cv_payload["reply_markup"] = cv_kb
                            send_command_reply(
                                client,
                                f"https://api.telegram.org/bot{token}/sendMessage",
                                cv_payload,
                            )
                            continue
                        cv_card = build_futures_curve_card(cv_tokens[0])
                        if cv_card is not None:
                            cv_png, cv_cap, cv_kb = cv_card
                            send_photo_bytes(
                                client,
                                token,
                                chat_id=chat_id,
                                png_bytes=cv_png,
                                caption=cv_cap,
                                reply_to_message_id=msg_id,
                                message_thread_id=thread_id,
                                reply_markup=cv_kb,
                            )
                        else:
                            send_command_reply(
                                client,
                                f"https://api.telegram.org/bot{token}/sendMessage",
                                {
                                    "chat_id": chat_id,
                                    "text": f"Не найдено минимум 2 активных контракта для <code>{html.escape(cv_tokens[0].upper())}</code>.\n\n"
                                    + build_futures_curves_overview_html(),
                                    "parse_mode": "HTML",
                                    "disable_web_page_preview": True,
                                    "reply_to_message_id": msg_id,
                                    **({"message_thread_id": thread_id} if thread_id is not None else {}),
                                },
                            )
                        continue

                    if zero_token_cmd == "/news":
                        from tinvest_signal_engine.adapters.news_hub import (
                            RedisNewsHubStore,
                        )
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.domain.telegram_callbacks import (
                            build_news_tickers_keyboard,
                        )
                        from tinvest_signal_engine.domain.telegram_commands import (
                            format_news_command_html,
                        )
                        from tinvest_signal_engine.services.market_pulse import (
                            build_redis_client as _brc,
                        )
                        from tinvest_signal_engine.services.visual_card_service import (
                            build_news_board_card,
                        )

                        _n_toks = text.split()[1:]
                        _n_filter = _n_toks[0].strip().upper() if _n_toks else ""
                        _n_card = build_news_board_card(ticker_filter=_n_filter)
                        if _n_card is not None:
                            _n_png, _n_cap, _n_kb = _n_card
                            send_photo_bytes(
                                client, token, chat_id=chat_id, png_bytes=_n_png, caption=_n_cap,
                                reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=_n_kb,
                            )
                            continue
                        _n_rc = _brc()
                        _n_clusters = RedisNewsHubStore(_n_rc).recent_clusters(limit=60, min_impact=0) if _n_rc is not None else ()
                        _n_html = format_news_command_html(_n_clusters, ticker_filter=_n_filter)
                        _n_kb = build_news_tickers_keyboard(_n_clusters, active_ticker=_n_filter)
                        _n_payload: dict[str, Any] = {
                            "chat_id": chat_id,
                            "text": _n_html,
                            "parse_mode": "HTML",
                            "disable_web_page_preview": True,
                            "reply_to_message_id": msg_id,
                            **({"message_thread_id": thread_id} if thread_id is not None else {}),
                        }
                        if _n_kb is not None:
                            _n_payload["reply_markup"] = _n_kb
                        send_command_reply(client, f"https://api.telegram.org/bot{token}/sendMessage", _n_payload)
                        continue

                    if zero_token_cmd == "/signals":
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.domain.recent_signals_view import (
                            format_recent_signals_html,
                        )
                        from tinvest_signal_engine.domain.telegram_callbacks import (
                            build_signals_quick_keyboard,
                        )
                        from tinvest_signal_engine.services.visual_card_service import (
                            build_recent_signals_card,
                            fetch_recent_delivered_signals,
                        )

                        s_tokens = text.split()[1:]
                        s_lim = 6
                        s_ticker = ""
                        for tok in s_tokens[:2]:
                            if tok.isascii() and tok.isdigit():
                                s_lim = max(1, min(10, int(tok)))
                            elif not s_ticker:
                                s_ticker = tok.upper().split("_")[0].strip()
                        s_card = build_recent_signals_card(limit=min(8, s_lim), ticker=s_ticker or None)
                        if s_card is not None:
                            s_png, s_cap, s_kb = s_card
                            send_photo_bytes(
                                client, token, chat_id=chat_id, png_bytes=s_png, caption=s_cap,
                                reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=s_kb,
                            )
                            continue
                        s_items = fetch_recent_delivered_signals(limit=s_lim, ticker=s_ticker or None)
                        s_html = format_recent_signals_html(s_items, limit=s_lim, ticker_filter=s_ticker)
                        s_kb = build_signals_quick_keyboard([it.ticker for it in s_items])
                        s_payload: dict[str, Any] = {
                            "chat_id": chat_id,
                            "text": s_html,
                            "parse_mode": "HTML",
                            "disable_web_page_preview": True,
                            "reply_to_message_id": msg_id,
                            **({"message_thread_id": thread_id} if thread_id is not None else {}),
                        }
                        if s_kb is not None:
                            s_payload["reply_markup"] = s_kb
                        send_command_reply(
                            client,
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            s_payload,
                        )
                        continue

                    if zero_token_cmd == "/journal":
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.services.visual_card_service import (
                            build_trade_journal_card,
                        )

                        j_tokens = text.split()[1:]
                        j_days = 30
                        if j_tokens:
                            try:
                                j_days = max(1, min(365, int(j_tokens[0])))
                            except ValueError:
                                j_days = 30
                        j_card = build_trade_journal_card(days=j_days)
                        if j_card is not None:
                            j_png, j_cap, j_kb = j_card
                            send_photo_bytes(
                                client, token, chat_id=chat_id, png_bytes=j_png, caption=j_cap,
                                reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=j_kb,
                            )
                            continue
                        send_command_reply(
                            client,
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            {
                                "chat_id": chat_id,
                                "text": _render_zero_token_command("/journal", text),
                                "parse_mode": "HTML",
                                "disable_web_page_preview": True,
                                "reply_to_message_id": msg_id,
                                **({"message_thread_id": thread_id} if thread_id is not None else {}),
                            },
                        )
                        continue

                    if zero_token_cmd in {"/levels", "/metals", "/portfolio", "/market", "/rub", "/calendar", "/movers", "/digest"}:
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.services.visual_card_service import (
                            build_calendar_card,
                            build_fx_contour_card,
                            build_key_levels_card,
                            build_market_compass_card,
                            build_metals_board_card,
                            build_movers_chart_card,
                            build_personal_digest_card,
                            build_portfolio_radar_card,
                        )

                        _cmd_builders = {
                            "/levels": build_key_levels_card,
                            "/metals": build_metals_board_card,
                            "/portfolio": build_portfolio_radar_card,
                            "/market": build_market_compass_card,
                            "/rub": build_fx_contour_card,
                            "/calendar": build_calendar_card,
                            "/movers": build_movers_chart_card,
                            "/digest": build_personal_digest_card,
                        }
                        lm_card = _cmd_builders[zero_token_cmd]()
                        if lm_card is not None:
                            lm_png, lm_cap, lm_kb = lm_card
                            send_photo_bytes(
                                client, token, chat_id=chat_id, png_bytes=lm_png, caption=lm_cap,
                                reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=lm_kb,
                            )
                            continue
                        send_command_reply(
                            client,
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            {
                                "chat_id": chat_id,
                                "text": _render_zero_token_command(zero_token_cmd, text),
                                "parse_mode": "HTML",
                                "disable_web_page_preview": True,
                                "reply_to_message_id": msg_id,
                                **({"message_thread_id": thread_id} if thread_id is not None else {}),
                            },
                        )
                        continue

                    if zero_token_cmd == "/watch" and len(text.split()) == 1:
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.services.visual_card_service import (
                            build_watchlist_board_card,
                        )

                        w_card = build_watchlist_board_card()
                        if w_card is not None:
                            w_png, w_cap, w_kb = w_card
                            send_photo_bytes(
                                client, token, chat_id=chat_id, png_bytes=w_png, caption=w_cap,
                                reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=w_kb,
                            )
                            continue
                        send_command_reply(
                            client,
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            {
                                "chat_id": chat_id,
                                "text": _render_zero_token_command("/watch", text),
                                "parse_mode": "HTML",
                                "disable_web_page_preview": True,
                                "reply_to_message_id": msg_id,
                                **({"message_thread_id": thread_id} if thread_id is not None else {}),
                            },
                        )
                        continue

                    if zero_token_cmd == "/pos" and len(text.split()) == 1:
                        from tinvest_signal_engine.adapters.redis_trader_profile import (
                            RedisTraderProfileStore,
                        )
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.services.market_pulse import (
                            build_redis_client as _brc,
                        )
                        from tinvest_signal_engine.services.visual_card_service import (
                            build_portfolio_radar_card,
                        )

                        _pos_rc = _brc()
                        if _pos_rc is not None and RedisTraderProfileStore(_pos_rc).load().positions:
                            p_card = build_portfolio_radar_card()
                            if p_card is not None:
                                p_png, p_cap, p_kb = p_card
                                send_photo_bytes(
                                    client, token, chat_id=chat_id, png_bytes=p_png, caption=p_cap,
                                    reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=p_kb,
                                )
                                continue

                    if zero_token_cmd == "/note":
                        from tinvest_signal_engine.adapters.redis_trader_notes import (
                            RedisTraderNotesStore,
                        )
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.domain.telegram_callbacks import (
                            build_notes_list_keyboard,
                        )
                        from tinvest_signal_engine.domain.trader_notes import (
                            apply_note_command,
                        )
                        from tinvest_signal_engine.services.market_pulse import (
                            build_redis_client as _brc,
                        )
                        from tinvest_signal_engine.services.visual_card_service import (
                            build_notes_board_card,
                        )

                        _nargs = text.split(maxsplit=1)[1].strip() if len(text.split(maxsplit=1)) > 1 else ""
                        if not _nargs:
                            n_card = build_notes_board_card()
                            if n_card is not None:
                                n_png, n_cap, n_kb = n_card
                                send_photo_bytes(
                                    client, token, chat_id=chat_id, png_bytes=n_png, caption=n_cap,
                                    reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=n_kb,
                                )
                                continue
                        _rc = _brc()
                        _note_kb = None
                        if _rc is None:
                            note_msg = "Redis временно недоступен."
                        else:
                            import json as _json

                            _raw_np = _rc.get("market:moex:prices")
                            _np = _json.loads(_raw_np.decode("utf-8") if isinstance(_raw_np, (bytes, bytearray)) else str(_raw_np)) if _raw_np else {}
                            _nstore = RedisTraderNotesStore(_rc)
                            _ncur = _nstore.load()
                            _nupd, note_msg = apply_note_command(_ncur, _nargs, moex_prices=_np)
                            if _nupd != _ncur:
                                _nstore.save(_nupd)
                            if not _nargs or _nargs.lower().split()[0] in {"del", "rm", "delete", "удалить"}:
                                _note_kb = build_notes_list_keyboard(_nupd)
                        _npayload: dict[str, Any] = {
                            "chat_id": chat_id,
                            "text": note_msg,
                            "parse_mode": "HTML",
                            "reply_to_message_id": msg_id,
                            **({"message_thread_id": thread_id} if thread_id is not None else {}),
                        }
                        if _note_kb is not None:
                            _npayload["reply_markup"] = _note_kb
                        send_command_reply(
                            client,
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            _npayload,
                        )
                        continue

                    if zero_token_cmd == "/alert":
                        from tinvest_signal_engine.adapters.redis_price_alerts import (
                            RedisPriceAlertStore,
                        )
                        from tinvest_signal_engine.adapters.telegram_command_replies import (
                            send_photo_bytes,
                        )
                        from tinvest_signal_engine.domain.price_alerts import (
                            apply_alert_command,
                        )
                        from tinvest_signal_engine.domain.telegram_callbacks import (
                            build_alert_list_keyboard,
                        )
                        from tinvest_signal_engine.services.market_pulse import (
                            build_redis_client as _brc,
                        )
                        from tinvest_signal_engine.services.visual_card_service import (
                            build_alerts_board_card,
                        )

                        _args = text.split(maxsplit=1)[1].strip() if len(text.split(maxsplit=1)) > 1 else ""
                        if not _args:
                            al_card = build_alerts_board_card()
                            if al_card is not None:
                                al_png, al_cap, al_kb = al_card
                                send_photo_bytes(
                                    client, token, chat_id=chat_id, png_bytes=al_png, caption=al_cap,
                                    reply_to_message_id=msg_id, message_thread_id=thread_id, reply_markup=al_kb,
                                )
                                continue
                        _rc = _brc()
                        _alert_kb = None
                        if _rc is None:
                            alert_msg = "Redis временно недоступен."
                        else:
                            import json as _json

                            _raw_ap = _rc.get("market:moex:prices")
                            _ap = _json.loads(_raw_ap.decode("utf-8") if isinstance(_raw_ap, (bytes, bytearray)) else str(_raw_ap)) if _raw_ap else {}
                            _astore = RedisPriceAlertStore(_rc)
                            _cur = _astore.load()
                            _upd, alert_msg = apply_alert_command(
                                _cur, _args, chat_id=str(chat_id), thread_id=thread_id, moex_prices=_ap
                            )
                            if _upd != _cur:
                                _astore.save(_upd)
                            if not _args or _args.lower().split()[0] in {"del", "rm", "delete", "удалить"}:
                                _alert_kb = build_alert_list_keyboard(_upd)
                        _apayload: dict[str, Any] = {
                            "chat_id": chat_id,
                            "text": alert_msg,
                            "parse_mode": "HTML",
                            "reply_to_message_id": msg_id,
                            **({"message_thread_id": thread_id} if thread_id is not None else {}),
                        }
                        if _alert_kb is not None:
                            _apayload["reply_markup"] = _alert_kb
                        send_command_reply(
                            client,
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            _apayload,
                        )
                        continue

                    if zero_token_cmd is not None:
                        reply_html = _render_zero_token_command(zero_token_cmd, text)
                        z_payload: dict[str, Any] = {
                            "chat_id": chat_id,
                            "text": reply_html,
                            "parse_mode": "HTML",
                            "disable_web_page_preview": True,
                            "reply_to_message_id": msg_id,
                        }
                        if thread_id is not None:
                            z_payload["message_thread_id"] = thread_id
                        if zero_token_cmd == "/menu":
                            z_payload["reply_markup"] = build_main_menu_keyboard()
                        send_command_reply(
                            client,
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            z_payload,
                        )
                        continue

                    # Clean prefix/mention
                    cleaned_text = text
                    if is_mention:
                        cleaned_text = re.sub(
                            rf"@{re.escape(bot_username)}\b",
                            "",
                            cleaned_text,
                            flags=re.IGNORECASE,
                        ).strip()

                    # Handle /start profile deep-link (0 LLM tokens)
                    if cleaned_text.lower().split()[:2] == ["/start", "profile"]:
                        from tinvest_signal_engine.adapters.redis_trader_profile import (
                            RedisTraderProfileStore as _ProfStore,
                        )
                        from tinvest_signal_engine.domain.trader_profile import (
                            TraderProfile as _TraderProf,
                        )
                        from tinvest_signal_engine.domain.trader_profile import (
                            format_profile_setup_html as _fmt_prof_setup,
                        )
                        from tinvest_signal_engine.services.market_pulse import (
                            build_redis_client as _brc_prof,
                        )

                        _prof_rc = _brc_prof()
                        _prof = _ProfStore(_prof_rc).load() if _prof_rc is not None else _TraderProf()
                        _prof_payload: dict[str, Any] = {
                            "chat_id": chat_id,
                            "text": _fmt_prof_setup(_prof, bot_username=bot_username),
                            "parse_mode": "HTML",
                            "disable_web_page_preview": True,
                            "reply_to_message_id": msg_id,
                        }
                        if thread_id is not None:
                            _prof_payload["message_thread_id"] = thread_id
                        with reply_memory_context(command="/start:profile"):
                            send_command_reply(
                                client,
                                f"https://api.telegram.org/bot{token}/sendMessage",
                                _prof_payload,
                            )
                        continue

                    # Handle help / start commands
                    if is_help_command or cleaned_text.lower() in (
                        "/start",
                        "/help",
                        "/commands",
                        "/команды",
                        "помощь",
                        "справка",
                    ):
                        help_html = format_help_command_html(bot_username)
                        send_payload: dict[str, Any] = {
                            "chat_id": chat_id,
                            "text": help_html,
                            "parse_mode": "HTML",
                            "disable_web_page_preview": True,
                            "reply_to_message_id": msg_id,
                        }
                        if thread_id is not None:
                            send_payload["message_thread_id"] = thread_id
                        with reply_memory_context(command="/help"):
                            send_resp = send_command_reply(
                                client,
                                f"https://api.telegram.org/bot{token}/sendMessage",
                                send_payload,
                            )
                        if send_resp.status_code != 200:
                            logger.error("Failed to send copilot help: HTTP %s", send_resp.status_code)
                        continue

                    reply_to_id = reply_to.get("message_id") if reply_to else None
                    _record_message(
                        msg_id=msg_id,
                        chat_id=chat_id,
                        text=text,
                        user_name=user_name,
                        user_id=user.get("id"),
                        is_bot=False,
                        reply_to_id=reply_to_id,
                    )

                    dialogue_history = _build_dialogue_chain(chat_id, msg_id, reply_to)
                    raw_reply_text, reply_meta_cmd, reply_meta_ticker, reply_rich_ctx = (
                        _resolve_reply_context(chat_id, reply_to)
                    )
                    if reply_to_id is not None:
                        try:
                            from tinvest_signal_engine.adapters.redis_signal_lifecycle import (
                                RedisSignalLifecycleStore,
                            )
                            from tinvest_signal_engine.domain.signal_lifecycle import (
                                format_signal_followup_for_copilot,
                            )
                            from tinvest_signal_engine.services.market_pulse import (
                                build_redis_client as _brc_lc,
                            )

                            _lc_rc = _brc_lc()
                            if _lc_rc is not None:
                                _fup = RedisSignalLifecycleStore(_lc_rc).load_followup_by_message(
                                    chat_id, int(reply_to_id)
                                )
                                if _fup is not None:
                                    _fup_txt = format_signal_followup_for_copilot(_fup)
                                    reply_rich_ctx = f"{reply_rich_ctx}\n{_fup_txt}".strip() if reply_rich_ctx else _fup_txt
                        except Exception as exc:
                            logger.debug("Followup lookup skipped: %s", exc)

                    _ct_head = (cleaned_text.split(maxsplit=1)[0] if cleaned_text.strip() else "").lower().split("@", 1)[0]
                    if _ct_head in {"/ask", "/trader", "/copilot", "/ai", "/desk", "/анализ", "/вопрос"}:
                        _ct_parts = cleaned_text.split(maxsplit=1)
                        cleaned_text = _ct_parts[1].strip() if len(_ct_parts) > 1 else ""

                    if not cleaned_text:
                        if reply_to:
                            cleaned_text = "Поясни и разбери это сообщение подробнее."
                        else:
                            hint_html = (
                                "Задайте вопрос после <code>/ask</code>, например:\n"
                                "• <code>/ask разбери SBER</code>\n"
                                "• <code>/ask что сегодня с рынком?</code>\n"
                                "• <code>/ask какая команда считает НДФЛ?</code>\n"
                                "• или ответьте реплаем на любое сообщение или карточку бота."
                            )
                            hint_payload: dict[str, Any] = {
                                "chat_id": chat_id,
                                "text": hint_html,
                                "parse_mode": "HTML",
                                "disable_web_page_preview": True,
                                "reply_to_message_id": msg_id,
                            }
                            if thread_id is not None:
                                hint_payload["message_thread_id"] = thread_id
                            send_command_reply(
                                client,
                                f"https://api.telegram.org/bot{token}/sendMessage",
                                hint_payload,
                            )
                            continue

                    # Keep portfolio & live regime separate; use case gates it by intent
                    desk_live_context = _append_desk_live_context(
                        None,
                        user_id=user.get("id"),
                        is_private_chat=is_direct_chat,
                    )

                    logger.info(
                        "Processing copilot query from %s (uid=%s): '%s' (history: %d msgs, reply_cmd=%s)",
                        user_name,
                        user.get("id"),
                        cleaned_text,
                        len(dialogue_history),
                        reply_meta_cmd,
                    )

                    desk_query = TraderDeskQuery(
                        query_text=cleaned_text,
                        user_id=user.get("id"),
                        user_name=user_name,
                        chat_id=chat_id,
                        message_id=msg_id,
                        reply_to_text=raw_reply_text,
                        reply_meta_command=reply_meta_cmd,
                        reply_meta_ticker=reply_meta_ticker,
                        reply_rich_context=reply_rich_ctx,
                        desk_context=desk_live_context,
                        dialogue_history=dialogue_history,
                    )

                    copilot_resp, market_ctx = use_case.answer_query(desk_query)
                    out_html = format_trader_response_html(
                        copilot_resp, market_context=market_ctx
                    )

                    # Send reply back
                    send_payload: dict[str, Any] = {
                        "chat_id": chat_id,
                        "text": out_html,
                        "parse_mode": "HTML",
                        "disable_web_page_preview": True,
                        "reply_to_message_id": msg_id,
                    }
                    if thread_id is not None:
                        send_payload["message_thread_id"] = thread_id

                    with reply_memory_context(
                        command="/ask",
                        ticker=copilot_resp.ticker,
                    ):
                        send_resp = send_command_reply(
                            client,
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            send_payload,
                        )
                    if send_resp.status_code != 200:
                        logger.error("Failed to send copilot reply: %s %s", send_resp.status_code, send_resp.text)
                    else:
                        logger.info("Sent copilot consultation to chat %s (message %s)", chat_id, msg_id)
                        sent_result = send_resp.json().get("result", {})
                        sent_msg_id = sent_result.get("message_id")
                        if sent_msg_id:
                            _record_message(
                                msg_id=sent_msg_id,
                                chat_id=chat_id,
                                text=out_html,
                                user_name="Деск",
                                is_bot=True,
                                reply_to_id=msg_id,
                                command="/ask",
                                ticker=copilot_resp.ticker,
                            )

            except httpx.TimeoutException:
                continue
            except Exception as ex:
                if not stop_requested:
                    logger.exception(
                        "Error in Telegram listener loop (%s)",
                        type(ex).__name__,
                    )
                    time.sleep(2.0)
    finally:
        set_active_user_id(None)
        set_outgoing_message_observer(None)
        client.close()
        logger.info("Telegram listener stopped")


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    parser = argparse.ArgumentParser(description="Trade Desk Copilot")
    parser.add_argument("--ask", type=str, help="Question to the Trade Desk")
    parser.add_argument("--ticker", type=str, help="Specific instrument ticker")
    parser.add_argument("--listen", action="store_true", help="Start background Telegram listener")
    args = parser.parse_args()

    if args.listen:
        run_telegram_listener()
    elif args.ask:
        run_cli_query(args.ask, ticker=args.ticker)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
