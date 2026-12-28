"""Send one generated asset image, accessible caption, and optional LLM macro analysis reply."""

import logging
import re
import time

from tinvest_signal_engine.adapters.asset_position_cards import (
    ASSET_NAMES,
    render_asset_positions_html,
    render_asset_positions_png,
)

logger = logging.getLogger(__name__)


def send_position_card(
    *,
    client,
    bot_token: str,
    chat_id: str,
    message_thread_id: int | None,
    payload: dict,
    disable_notification: bool = False,
) -> None:
    from tinvest_signal_engine.adapters.telegram_command_replies import (
        _safe_truncate_html,
    )

    caption = _safe_truncate_html(render_asset_positions_html(payload), 1024)
    photo = render_asset_positions_png(payload)
    data = {"chat_id": chat_id, "caption": caption, "parse_mode": "HTML"}
    if message_thread_id is not None:
        data["message_thread_id"] = str(message_thread_id)
    if disable_notification:
        data["disable_notification"] = "true"
    response = client.post(
        f"https://api.telegram.org/bot{bot_token}/sendPhoto",
        data=data,
        files={"photo": (payload["commodity"] + ".png", photo, "image/png")},
    )
    if response.status_code == 400:
        desc = ""
        try:
            err_body = response.json()
            if isinstance(err_body, dict):
                desc = str(err_body.get("description") or "")[:160]
        except Exception:
            desc = ""
        logger.warning(
            "Telegram sendPhoto position card returned HTTP 400 (%s); retrying with plain caption",
            desc,
        )
        plain_data = {k: v for k, v in data.items() if k != "parse_mode"}
        plain_data["caption"] = re.sub(r"<[^>]+>", "", caption)[:900]
        response = client.post(
            f"https://api.telegram.org/bot{bot_token}/sendPhoto",
            data=plain_data,
            files={"photo": (payload["commodity"] + ".png", photo, "image/png")},
        )
    response.raise_for_status()
    body = response.json()
    if not body.get("ok"):
        raise RuntimeError("Telegram rejected position card")

    # Send LLM macro analysis and long/short ratio interpretation as a reply
    _send_llm_analysis_reply(
        client=client,
        bot_token=bot_token,
        chat_id=chat_id,
        message_thread_id=message_thread_id,
        photo_message_id=body.get("result", {}).get("message_id"),
        payload=payload,
        disable_notification=disable_notification,
    )


def _send_llm_analysis_reply(
    *,
    client,
    bot_token: str,
    chat_id: str,
    message_thread_id: int | None,
    photo_message_id: int | None,
    payload: dict,
    disable_notification: bool = False,
) -> None:
    try:
        from tinvest_signal_engine.adapters.signal_llm_factory import (
            get_global_llm_service,
        )
        from tinvest_signal_engine.domain.signal_llm import (
            format_position_analysis_html,
        )

        llm_service = get_global_llm_service()
        if llm_service is None:
            return

        analysis = llm_service.analyze_asset_positions(payload)
        if analysis is None:
            return

        commodity_title = ASSET_NAMES.get(payload.get("commodity", ""), "")
        from tinvest_signal_engine.adapters.telegram_command_replies import (
            _safe_truncate_html,
        )

        reply_text = _safe_truncate_html(
            format_position_analysis_html(analysis, commodity_title=commodity_title),
            4096,
        )
        reply_data = {
            "chat_id": chat_id,
            "text": reply_text,
            "parse_mode": "HTML",
        }
        if photo_message_id is not None:
            reply_data["reply_to_message_id"] = str(photo_message_id)
        if message_thread_id is not None:
            reply_data["message_thread_id"] = str(message_thread_id)
        if disable_notification:
            reply_data["disable_notification"] = "true"

        for attempt in range(3):
            resp = client.post(
                f"https://api.telegram.org/bot{bot_token}/sendMessage",
                data=reply_data,
            )
            if resp.status_code == 429 and attempt < 2:
                retry_after = 20.0
                try:
                    params = resp.json().get("parameters") or {}
                    if params.get("retry_after") is not None:
                        retry_after = float(params["retry_after"])
                except Exception as exc:
                    logger.debug("Failed parsing Telegram retry_after header payload: %s", exc)
                wait_seconds = min(max(1.0, retry_after + 1.0), 35.0)
                logger.info(
                    "Telegram rate-limited position LLM reply (HTTP 429); sleeping %.1fs before retry %d/2",
                    wait_seconds,
                    attempt + 1,
                )
                time.sleep(wait_seconds)
                continue
            if resp.status_code >= 400:
                logger.warning(
                    "Telegram position analysis reply failed (HTTP %s): %s",
                    resp.status_code,
                    resp.text[:150],
                )
            break
    except Exception as ex:
        logger.warning("Error generating LLM position analysis reply: %s", ex)
