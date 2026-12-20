import pytest

from tinvest_signal_engine.adapters.telegram_command_routing import (
    accepts_command_topic,
    command_text_for_bot,
)


@pytest.mark.parametrize(("thread_id", "expected"), [(42, True), (43, False), (None, False)])
def test_group_commands_are_confined_to_the_configured_topic(thread_id, expected):
    assert accepts_command_topic(
        chat_id=-123, chat_type="supergroup", thread_id=thread_id,
        configured_chat_id="-123", command_thread_id=42,
    ) is expected


@pytest.mark.parametrize(("chat_id", "chat_type", "configured_thread"), [
    (123, "private", 42), (-456, "supergroup", 42), (-123, "supergroup", None),
])
def test_private_and_unconfigured_chats_keep_existing_behavior(chat_id, chat_type, configured_thread):
    assert accepts_command_topic(
        chat_id=chat_id, chat_type=chat_type, thread_id=None,
        configured_chat_id="-123", command_thread_id=configured_thread,
    )


@pytest.mark.parametrize(("text", "expected"), [
    ("/ask@signal_bot SBER", "/ask SBER"),
    ("/help@SIGNAL_BOT", "/help"),
    ("/help@chart_bot", None),
    ("/ask@chart_bot SBER", None),
    ("/ask SBER", "/ask SBER"),
    ("SBER @signal_bot", "SBER @signal_bot"),
    ("", ""),
])
def test_commands_are_addressed_to_one_bot(text, expected):
    assert command_text_for_bot(text, "signal_bot") == expected
