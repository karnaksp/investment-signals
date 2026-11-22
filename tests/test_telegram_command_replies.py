from unittest.mock import Mock

import httpx
import pytest

from tinvest_signal_engine.adapters import telegram_command_replies as replies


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
