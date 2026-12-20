"""Routing checks at the Telegram command adapter boundary."""
from __future__ import annotations


def accepts_command_topic(
    *,
    chat_id: int | str | None,
    chat_type: str,
    thread_id: int | None,
    configured_chat_id: str | None,
    command_thread_id: int | None,
    is_reply_to_bot: bool = False,
    is_mention: bool = False,
) -> bool:
    if is_reply_to_bot or is_mention or chat_type == "private" or command_thread_id is None:
        return True
    if str(chat_id) != configured_chat_id:
        return True
    return thread_id == command_thread_id


def command_text_for_bot(text: str, bot_username: str) -> str | None:
    """Ignore commands for other bots and normalize this bot's command suffix."""
    parts = text.split(maxsplit=1)
    if not parts or not parts[0].startswith("/") or "@" not in parts[0]:
        return text
    command, recipient = parts[0].split("@", 1)
    if recipient.casefold() != bot_username.casefold():
        return None
    return command + (" " + parts[1] if len(parts) > 1 else "")
