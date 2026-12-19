"""Trade Desk Copilot service: interactive CLI and Telegram background listener."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import logging
import os
import signal
import sys
import time
from typing import Any

import httpx

from tinvest_signal_engine.adapters.gemini_trader import GeminiTraderCopilotAdapter
from tinvest_signal_engine.adapters.internet_news_search import GoogleNewsRssSearchAdapter
from tinvest_signal_engine.adapters.market_data_provider import CompositeMarketDataProvider
from tinvest_signal_engine.application.trader_copilot import TraderCopilotUseCase
from tinvest_signal_engine.config import load_secret
from tinvest_signal_engine.domain.trader_copilot import (
    DialogueMessage,
    TraderDeskQuery,
    format_trader_response_html,
)

logger = logging.getLogger(__name__)

_RECENT_MESSAGES: dict[int, dict[str, Any]] = {}
_CHAT_HISTORY: dict[int | str, list[int]] = {}


def _record_message(
    msg_id: int,
    chat_id: int | str,
    text: str,
    user_name: str,
    is_bot: bool,
    reply_to_id: int | None,
) -> None:
    _RECENT_MESSAGES[msg_id] = {
        "text": text,
        "user_name": user_name,
        "is_bot": is_bot,
        "reply_to_id": reply_to_id,
        "timestamp": time.time(),
    }
    if len(_RECENT_MESSAGES) > 300:
        oldest_id = next(iter(_RECENT_MESSAGES))
        _RECENT_MESSAGES.pop(oldest_id, None)

    hist = _CHAT_HISTORY.setdefault(chat_id, [])
    if msg_id not in hist:
        hist.append(msg_id)
        if len(hist) > 40:
            hist.pop(0)


def _build_dialogue_chain(
    chat_id: int | str,
    current_msg_id: int,
    reply_to_dict: dict[str, Any] | None,
) -> tuple[DialogueMessage, ...]:
    chain: list[DialogueMessage] = []
    visited: set[int] = set()

    # If the reply_to_message dict is available directly in the update, store it and any nested replies
    if reply_to_dict and "message_id" in reply_to_dict:
        r_id = reply_to_dict["message_id"]
        r_user = reply_to_dict.get("from", {})
        r_is_bot = bool(r_user.get("is_bot"))
        r_name = r_user.get("username") or r_user.get("first_name") or ("Деск" if r_is_bot else "Участник")
        r_text = str(reply_to_dict.get("text") or "").strip()
        nested_reply = reply_to_dict.get("reply_to_message")
        nested_id = nested_reply.get("message_id") if nested_reply else None

        _record_message(
            msg_id=r_id,
            chat_id=chat_id,
            text=r_text,
            user_name=r_name,
            is_bot=r_is_bot,
            reply_to_id=nested_id,
        )

        if nested_reply and nested_id:
            nr_user = nested_reply.get("from", {})
            nr_is_bot = bool(nr_user.get("is_bot"))
            nr_name = nr_user.get("username") or nr_user.get("first_name") or ("Деск" if nr_is_bot else "Участник")
            _record_message(
                msg_id=nested_id,
                chat_id=chat_id,
                text=str(nested_reply.get("text") or "").strip(),
                user_name=nr_name,
                is_bot=nr_is_bot,
                reply_to_id=None,
            )

    # 1. Follow reply chain backwards
    curr_entry = _RECENT_MESSAGES.get(current_msg_id)
    step = 0
    while curr_entry and curr_entry.get("reply_to_id") and step < 5:
        p_id = curr_entry["reply_to_id"]
        if p_id in visited or p_id not in _RECENT_MESSAGES:
            break
        visited.add(p_id)
        p = _RECENT_MESSAGES[p_id]
        role = "trader" if p.get("is_bot") else "user"
        chain.append(
            DialogueMessage(
                role=role,
                text=p["text"],
                user_name=p.get("user_name", ""),
            )
        )
        curr_entry = p
        step += 1

    chain.reverse()

    # 2. If chain has less than 2 messages, also include recent messages from chat history
    if len(chain) < 2 and chat_id in _CHAT_HISTORY:
        chat_recent_ids = [mid for mid in _CHAT_HISTORY[chat_id] if mid != current_msg_id]
        for mid in chat_recent_ids[-3:]:
            if mid not in visited and mid in _RECENT_MESSAGES:
                m = _RECENT_MESSAGES[mid]
                role = "trader" if m.get("is_bot") else "user"
                chain.append(
                    DialogueMessage(
                        role=role,
                        text=m["text"],
                        user_name=m.get("user_name", ""),
                    )
                )
                visited.add(mid)

    return tuple(chain[-4:])


def build_copilot_use_case(*, api_key: str | None = None) -> TraderCopilotUseCase:
    effective_key = api_key or os.getenv("GEMINI_API_KEY") or load_secret("GEMINI_API_KEY")
    if not effective_key:
        raise ValueError("GEMINI_API_KEY is required for Trade Desk Copilot")

    llm_adapter = GeminiTraderCopilotAdapter(api_key=effective_key)
    market_provider = CompositeMarketDataProvider()
    news_search = GoogleNewsRssSearchAdapter()

    return TraderCopilotUseCase(
        llm=llm_adapter,
        market_data=market_provider,
        news_search=news_search,
    )


def _render_zero_token_command(command: str, full_text: str = "") -> str:
    """Serve instant Russian HTML market/health/profile snapshots from Redis with 0 LLM tokens."""
    from tinvest_signal_engine.adapters.news_hub import KEY_CLUSTERS_ZSET, RedisNewsHubStore
    from tinvest_signal_engine.adapters.redis_llm_budget import RedisLlmBudgetStore
    from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
    from tinvest_signal_engine.adapters.redis_trader_profile import RedisTraderProfileStore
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
    import json

    rc = build_redis_client()
    if rc is None:
        return "<b>Сервис временно без Redis-кэша</b>\nПовторите команду через минуту."

    parts = (full_text or "").strip().split(maxsplit=1)
    args = parts[1].strip() if len(parts) > 1 else ""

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
    quotes = regime_store.load_global_quotes()
    moex_prices = _load_dict("market:moex:prices")
    moex_levels = _load_dict("market:moex:levels")
    profile_store = RedisTraderProfileStore(rc)
    profile = profile_store.load()

    if command == "/market":
        return render_market_command_html(regime, quotes)
    if command == "/metals":
        if moex_prices:
            return format_metals_parity_html(quotes, moex_prices)
        return format_metals_command_html(quotes)
    if command == "/rub":
        return format_rub_command_html(regime, quotes)
    if command == "/levels":
        return format_key_levels_html(moex_levels, priority_tickers=profile.watchlist)
    if command == "/watch":
        updated, msg = apply_watch_command(profile, args)
        if updated != profile:
            profile_store.save(updated)
        return msg
    if command == "/risk":
        updated, msg = apply_risk_command(profile, args)
        if updated != profile:
            profile_store.save(updated)
        return msg
    if command == "/pos":
        updated, msg = apply_pos_command(profile, args, moex_prices=moex_prices)
        if updated != profile:
            profile_store.save(updated)
        return msg
    if command == "/calendar":
        return format_calendar_command_html(regime.calendar_events if regime else ())
    if command == "/shadow":
        raw = rc.get("shadow:audit:latest")
        rows: list[dict[str, object]] = []
        if raw:
            try:
                text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                rows = list((json.loads(text) or {}).get("detectors") or [])
            except Exception:
                rows = []
        return format_shadow_command_html(rows)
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
    return "Неизвестная команда."


def run_cli_query(query_text: str, *, ticker: str | None = None) -> None:
    use_case = build_copilot_use_case()
    query = TraderDeskQuery(query_text=query_text, ticker=ticker)
    response, market = use_case.answer_query(query)
    html_output = format_trader_response_html(response, market_context=market, query_text=query_text)
    print("\n=== КОНСУЛЬТАЦИЯ ТРЕЙДИНГ-ДЕСКА ===")
    print(html_output)
    print("===================================\n")


def run_telegram_listener(
    *,
    bot_token: str | None = None,
    poll_timeout_seconds: int = 20,
) -> None:
    from tinvest_signal_engine.adapters.telegram_command_replies import send_command_reply
    from tinvest_signal_engine.adapters.telegram_command_routing import (
        accepts_command_topic, command_text_for_bot,
    )

    command_chat_id = load_secret("TELEGRAM_CHAT_ID", service_name="delivery_worker")
    command_thread_raw = load_secret("TELEGRAM_COMMAND_MESSAGE_THREAD_ID", service_name="delivery_worker")
    command_thread_id = int(command_thread_raw) if command_thread_raw and command_thread_raw.strip() else None
    token = (
        bot_token
        or os.getenv("TELEGRAM_BOT_TOKEN")
        or load_secret("TELEGRAM_BOT_TOKEN", service_name="delivery-worker")
    )
    if not token:
        token_file = os.getenv("TELEGRAM_BOT_TOKEN_FILE")
        if token_file and os.path.isfile(token_file):
            try:
                token = open(token_file).read().strip()
            except Exception:
                pass

    if not token:
        logger.error("TELEGRAM_BOT_TOKEN is not configured")
        sys.exit(1)

    use_case = build_copilot_use_case()
    logger.info("Trade Desk Copilot Telegram listener starting...")

    # Identify bot username
    bot_username = "ost_ap_bot"
    bot_id: int | None = None
    trust_telegram_env = os.environ.get("TELEGRAM_DIRECT_EGRESS", "false").lower() not in {
        "1",
        "true",
        "yes",
    }
    with httpx.Client(timeout=10.0, trust_env=trust_telegram_env) as http_client:
        try:
            me_resp = http_client.get(f"https://api.telegram.org/bot{token}/getMe")
            if me_resp.status_code == 200:
                bot_info = me_resp.json().get("result", {})
                bot_username = str(bot_info.get("username") or "ost_ap_bot").lower()
                bot_id = bot_info.get("id")
                logger.info("Connected as bot @%s", bot_username)
        except Exception as ex:
            logger.warning("Could not fetch getMe: %s", ex)
        from tinvest_signal_engine.adapters.telegram_command_replies import sync_bot_commands
        from tinvest_signal_engine.domain.telegram_commands import build_bot_menu_commands_payload

        menu_commands = build_bot_menu_commands_payload()
        if sync_bot_commands(http_client, token, menu_commands, chat_id=command_chat_id):
            logger.info("Synced %d Telegram bot menu commands", len(menu_commands))
        else:
            logger.warning("Failed to sync Telegram bot menu commands")

    stop_requested = False

    def _sig_handler(signum: int, frame: Any) -> None:
        nonlocal stop_requested
        logger.info("Shutdown requested")
        stop_requested = True

    import threading
    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGINT, _sig_handler)
        signal.signal(signal.SIGTERM, _sig_handler)

    offset = 0
    client = httpx.Client(timeout=poll_timeout_seconds + 5.0, trust_env=trust_telegram_env)

    try:
        while not stop_requested:
            try:
                url = f"https://api.telegram.org/bot{token}/getUpdates?offset={offset}&timeout={poll_timeout_seconds}"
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
                    upd_id = upd.get("update_id", 0)
                    offset = max(offset, upd_id + 1)

                    message = upd.get("message")
                    if not message or "text" not in message:
                        continue

                    text = str(message.get("text") or "").strip()
                    chat = message.get("chat", {})
                    chat_id = chat.get("id")
                    chat_type = chat.get("type", "private")
                    msg_id = message.get("message_id")
                    thread_id = message.get("message_thread_id")
                    if not accepts_command_topic(
                        chat_id=chat_id, chat_type=chat_type, thread_id=thread_id,
                        configured_chat_id=command_chat_id, command_thread_id=command_thread_id,
                    ):
                        continue
                    routed_text = command_text_for_bot(text, bot_username)
                    if routed_text is None:
                        continue
                    text = routed_text
                    reply_to = message.get("reply_to_message")
                    user = message.get("from", {})
                    user_name = user.get("username") or user.get("first_name") or "Трейдер"

                    # Determine if message is addressed to the bot
                    from tinvest_signal_engine.domain.telegram_commands import (
                        format_calendar_command_html,
                        format_health_command_html,
                        format_metals_command_html,
                        format_rub_command_html,
                        format_shadow_command_html,
                        parse_zero_token_command,
                        render_market_command_html,
                    )

                    zero_token_cmd = parse_zero_token_command(text)
                    is_direct_chat = chat_type == "private"
                    is_help_command = any(
                        text.startswith(cmd)
                        for cmd in ("/start", "/help", "/commands", "/команды", "помощь", "справка")
                    )
                    is_command = any(
                        text.startswith(cmd)
                        for cmd in ("/ask", "/trader", "/copilot", "/ai", "/desk", "/анализ", "/вопрос")
                    )
                    is_mention = f"@{bot_username}" in text.lower()
                    is_reply_to_bot = bool(reply_to and bot_id is not None
                                           and reply_to.get("from", {}).get("id") == bot_id)

                    if not (is_direct_chat or is_command or is_mention or is_reply_to_bot or is_help_command or zero_token_cmd):
                        continue

                    # Instant zero-token Telegram commands (bypass Gemini completely!)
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
                        send_command_reply(
                            client,
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            z_payload,
                        )
                        continue

                    # Clean prefix/mention
                    cleaned_text = text
                    if is_mention:
                        cleaned_text = cleaned_text.replace(f"@{bot_username}", "").strip()

                    # Handle help / start commands
                    if is_help_command or cleaned_text.lower() in (
                        "/start",
                        "/help",
                        "/commands",
                        "/команды",
                        "помощь",
                        "справка",
                    ):
                        help_html = (
                            "<b>Трейдинг-деск</b> · Справка по командам\n\n"
                            "Аналитический сервис рынка Московской биржи: стакан, котировки, VWAP, новости и баланс позиций участников.\n\n"
                            "<b>Способы обращения в чате:</b>\n"
                            "• <b>В личном диалоге с ботом:</b> напишите любой вопрос обычным текстом (например: <i>Что думаешь по Сберу?</i> или <i>Поясни по шортам в нефти</i>).\n"
                            "• <b>В группе или канале:</b>\n"
                            "  — Команда: <code>/ask &lt;вопрос&gt;</code> или <code>/trader &lt;вопрос&gt;</code>\n"
                            "  — Команда: <code>/desk &lt;вопрос&gt;</code> или <code>/анализ &lt;вопрос&gt;</code>\n"
                            "  — Упоминание бота: <code>@"
                            + bot_username
                            + " &lt;вопрос&gt;</code>\n"
                            "  — Ответ (Reply): ответьте на любой сигнал или сообщение бота со своим вопросом.\n\n"
                            "<b>Что анализируется:</b>\n"
                            "• <b>Рынок:</b> последняя цена, лучший bid/ask, спред и внутридневной VWAP.\n"
                            "• <b>Инфополе:</b> поиск актуальных новостей в интернете в режиме реального времени.\n"
                            "• <b>Позиции:</b> открытый интерес юридических и физических лиц (длинные/короткие позиции).\n"
                            "• <b>Сетап:</b> ключевые уровни поддержки/сопротивления, точка отмены (Stop Loss) и цели.\n\n"
                            "<b>Быстрые команды (мгновенно, 0 токенов):</b>\n"
                            "<code>/market</code> · <code>/metals</code> · <code>/rub</code> · <code>/levels</code> · <code>/calendar</code>\n"
                            "<code>/watch</code> · <code>/pos</code> · <code>/risk</code> · <code>/shadow</code> · <code>/health</code>"
                        )
                        send_payload: dict[str, Any] = {
                            "chat_id": chat_id,
                            "text": help_html,
                            "parse_mode": "HTML",
                            "disable_web_page_preview": True,
                            "reply_to_message_id": msg_id,
                        }
                        if thread_id is not None:
                            send_payload["message_thread_id"] = thread_id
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
                        is_bot=False,
                        reply_to_id=reply_to_id,
                    )

                    dialogue_history = _build_dialogue_chain(chat_id, msg_id, reply_to)

                    for cmd in ("/ask", "/trader", "/copilot", "/ai", "/desk", "/анализ", "/вопрос"):
                        if cleaned_text.startswith(cmd):
                            cleaned_text = cleaned_text[len(cmd):].strip()
                            break

                    reply_text = str(reply_to.get("text") or "") if reply_to else None
                    # Inject portfolio & live market regime context for personalized /desk answers
                    try:
                        import json as _json
                        from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
                        from tinvest_signal_engine.adapters.redis_trader_profile import RedisTraderProfileStore
                        from tinvest_signal_engine.domain.trader_profile import format_portfolio_context_for_copilot
                        from tinvest_signal_engine.services.market_pulse import build_redis_client

                        _rc = build_redis_client()
                        if _rc is not None:
                            _raw_p = _rc.get("market:moex:prices")
                            _prices = _json.loads(_raw_p.decode("utf-8") if isinstance(_raw_p, (bytes, bytearray)) else str(_raw_p)) if _raw_p else {}
                            _prof = RedisTraderProfileStore(_rc).load()
                            _port_ctx = format_portfolio_context_for_copilot(_prof, moex_prices=_prices)
                            _reg = RedisMarketRegimeStore(_rc).load_regime()
                            _reg_ctx = f"Режим MOEX: {_reg.compact_badge_ru}" if _reg else ""
                            _extra = "\n".join(x for x in (_reg_ctx, _port_ctx) if x)
                            if _extra:
                                reply_text = f"{reply_text}\n\n{_extra}".strip() if reply_text else _extra
                    except Exception:
                        pass

                    logger.info(
                        "Processing copilot query from %s: '%s' (history: %d msgs)",
                        user_name,
                        cleaned_text,
                        len(dialogue_history),
                    )

                    desk_query = TraderDeskQuery(
                        query_text=cleaned_text,
                        user_name=user_name,
                        chat_id=chat_id,
                        message_id=msg_id,
                        reply_to_text=reply_text,
                        dialogue_history=dialogue_history,
                    )

                    copilot_resp, market_ctx = use_case.answer_query(desk_query)
                    out_html = format_trader_response_html(
                        copilot_resp, market_context=market_ctx, query_text=cleaned_text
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
                            )

            except httpx.TimeoutException:
                continue
            except Exception as ex:
                if not stop_requested:
                    logger.error(
                        "Error in Telegram listener loop (%s): %s",
                        type(ex).__name__,
                        ex,
                    )
                    time.sleep(2.0)
    finally:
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
