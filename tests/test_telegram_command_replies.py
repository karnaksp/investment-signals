import re
from unittest.mock import Mock

import httpx
import pytest

from tinvest_signal_engine.adapters import telegram_command_replies as replies
from tinvest_signal_engine.domain.telegram_commands import (
    ZERO_TOKEN_COMMANDS,
    build_bot_menu_commands_payload,
    format_help_command_html,
)


def test_explicit_slow_mode_delay_retries_the_same_topic_reply(monkeypatch):
    sleep = Mock()
    monkeypatch.setattr(replies.time, "sleep", sleep)
    client = Mock()
    client.post.side_effect = [
        httpx.Response(429, json={"parameters": {"retry_after": 30}}),
        httpx.Response(200, json={"ok": True}),
    ]
    payload = {"chat_id": -123, "message_thread_id": 42, "reply_to_message_id": 99, "text": "help"}
    assert replies.send_command_reply(client, "https://example.test/sendMessage", payload).status_code == 200
    sleep.assert_called_once_with(30)
    assert client.post.call_count == 2
    assert client.post.call_args_list[0] == client.post.call_args_list[1]
    assert client.post.call_args.kwargs["json"] == payload


@pytest.mark.parametrize("body", [None, {}, [], {"parameters": []}, {"parameters": {"retry_after": True}},
    {"parameters": {"retry_after": 1.5}}, {"parameters": {"retry_after": 0}}, {"parameters": {"retry_after": 61}}])
def test_invalid_delay_does_not_sleep_or_retry(monkeypatch, body):
    sleep = Mock()
    monkeypatch.setattr(replies.time, "sleep", sleep)
    response = httpx.Response(429, content=b"not json") if body is None else httpx.Response(429, json=body)
    client = Mock()
    client.post.return_value = response
    assert replies.send_command_reply(client, "https://example.test", {}) is response
    sleep.assert_not_called()
    client.post.assert_called_once()


def test_retries_are_bounded(monkeypatch):
    sleep = Mock()
    monkeypatch.setattr(replies.time, "sleep", sleep)
    response = httpx.Response(429, json={"parameters": {"retry_after": 30}})
    client = Mock()
    client.post.return_value = response
    assert replies.send_command_reply(client, "https://example.test", {}) is response
    assert client.post.call_count == 3
    assert sleep.call_count == 2


def test_ambiguous_network_failure_is_not_retried():
    client = Mock()
    client.post.side_effect = httpx.ReadTimeout("response lost")
    with pytest.raises(httpx.ReadTimeout):
        replies.send_command_reply(client, "https://example.test", {})
    client.post.assert_called_once()


def test_server_error_is_not_retried():
    client = Mock()
    response = httpx.Response(500)
    client.post.return_value = response
    assert replies.send_command_reply(client, "https://example.test", {}) is response
    client.post.assert_called_once()


def test_build_bot_menu_commands_payload_is_complete_and_valid():
    payload = build_bot_menu_commands_payload()
    names = [item["command"] for item in payload]
    assert len(names) == len(set(names))
    expected = {cmd.lstrip("/") for cmd in ZERO_TOKEN_COMMANDS} | {"ask", "desk", "trader", "help"}
    assert set(names) == expected
    for item in payload:
        assert re.fullmatch(r"[a-z0-9_]{1,32}", item["command"])
        assert 3 <= len(item["description"]) <= 256


def test_sync_bot_commands_posts_payload_and_returns_true():
    client = Mock()
    client.post.return_value = httpx.Response(200, json={"ok": True, "result": True})
    commands = [{"command": "market", "description": "Компас рынка"}]
    assert replies.sync_bot_commands(client, "TEST_TOKEN", commands) is True
    assert [(call.args[0], call.kwargs["json"]) for call in client.post.call_args_list] == [
        (
            "https://api.telegram.org/botTEST_TOKEN/deleteMyCommands",
            {"scope": {"type": "default"}, "language_code": "ru"},
        ),
        (
            "https://api.telegram.org/botTEST_TOKEN/deleteMyCommands",
            {"scope": {"type": "default"}, "language_code": "en"},
        ),
        (
            "https://api.telegram.org/botTEST_TOKEN/setMyCommands",
            {"commands": commands},
        ),
    ]


def test_sync_bot_commands_clears_chat_overrides_and_sets_chat_scope():
    client = Mock()
    client.post.return_value = httpx.Response(200, json={"ok": True, "result": True})
    commands = [{"command": "market", "description": "Компас рынка"}]
    assert replies.sync_bot_commands(client, "TEST_TOKEN", commands, chat_id="-1001234567890") is True
    assert [(call.args[0], call.kwargs["json"]) for call in client.post.call_args_list] == [
        (
            "https://api.telegram.org/botTEST_TOKEN/deleteMyCommands",
            {"scope": {"type": "default"}, "language_code": "ru"},
        ),
        (
            "https://api.telegram.org/botTEST_TOKEN/deleteMyCommands",
            {"scope": {"type": "default"}, "language_code": "en"},
        ),
        (
            "https://api.telegram.org/botTEST_TOKEN/deleteMyCommands",
            {"scope": {"type": "chat", "chat_id": -1001234567890}, "language_code": "ru"},
        ),
        (
            "https://api.telegram.org/botTEST_TOKEN/deleteMyCommands",
            {"scope": {"type": "chat", "chat_id": -1001234567890}, "language_code": "en"},
        ),
        (
            "https://api.telegram.org/botTEST_TOKEN/deleteMyCommands",
            {"scope": {"type": "chat_administrators", "chat_id": -1001234567890}},
        ),
        (
            "https://api.telegram.org/botTEST_TOKEN/deleteMyCommands",
            {"scope": {"type": "chat_administrators", "chat_id": -1001234567890}, "language_code": "ru"},
        ),
        (
            "https://api.telegram.org/botTEST_TOKEN/deleteMyCommands",
            {"scope": {"type": "chat_administrators", "chat_id": -1001234567890}, "language_code": "en"},
        ),
        (
            "https://api.telegram.org/botTEST_TOKEN/setMyCommands",
            {"commands": commands},
        ),
        (
            "https://api.telegram.org/botTEST_TOKEN/setMyCommands",
            {"commands": commands, "scope": {"type": "chat", "chat_id": -1001234567890}},
        ),
    ]


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(400, json={"ok": False, "description": "Bad Request"}),
        httpx.Response(500, text="error"),
        httpx.Response(200, json={"ok": False}),
        httpx.Response(200, content=b"not json"),
    ],
)
def test_sync_bot_commands_returns_false_on_api_errors(response):
    client = Mock()
    client.post.return_value = response
    assert replies.sync_bot_commands(client, "TEST_TOKEN", [{"command": "market", "description": "ok ok"}]) is False


def test_sync_bot_commands_swallows_network_exception():
    client = Mock()
    client.post.side_effect = httpx.ConnectTimeout("timeout")
    assert replies.sync_bot_commands(client, "TEST_TOKEN", [{"command": "market", "description": "ok ok"}]) is False


def test_format_help_command_html_is_practical_and_complete():
    text = format_help_command_html("ost_ap_bot")
    assert len(text) < 4096
    for cmd in ZERO_TOKEN_COMMANDS | {"/ask", "/desk", "/trader"}:
        assert cmd in text
    assert "@ost_ap_bot" in text
    assert "0 токенов" not in text
    assert "Быстрые команды" not in text
    assert "Трейдинг-деск" not in text
    assert "&lt;вопрос&gt;" in text
    escaped = format_help_command_html("bad<bot>&name")
    assert "bad&lt;bot&gt;&amp;name" in escaped
