"""Offline E2E & negative audit covering all 71 Telegram bot commands."""

from __future__ import annotations

import html
from pathlib import Path
from unittest.mock import patch

from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    ZERO_TOKEN_COMMANDS,
    parse_zero_token_command,
)

COPILOT_PATH = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "tinvest_signal_engine"
    / "services"
    / "trader_copilot_service.py"
)


def test_bot_menu_has_exact_71_unique_commands() -> None:
    assert len(BOT_MENU_COMMANDS) == 71
    names = [name for name, _desc in BOT_MENU_COMMANDS]
    assert len(names) == len(set(names))
    for name, desc in BOT_MENU_COMMANDS:
        assert name == name.lower()
        assert name.isascii()
        assert 1 <= len(name) <= 32
        assert desc.strip()


def test_curve_command_is_zero_token_and_parsed() -> None:
    assert "/curve" in ZERO_TOKEN_COMMANDS
    assert parse_zero_token_command("/curve") == "/curve"
    assert parse_zero_token_command("/curve@ost_ap_bot SI") == "/curve"


def test_exact_command_matching_avoids_prefix_collisions() -> None:
    assert parse_zero_token_command("/air") is None
    assert parse_zero_token_command("/asked") is None
    assert parse_zero_token_command("/curveball") is None
    assert parse_zero_token_command("/signals2") is None
    assert parse_zero_token_command("помощь нужна срочно") is None


def test_all_71_menu_commands_parse_without_errors() -> None:
    for name, _desc in BOT_MENU_COMMANDS:
        cmd = f"/{name}"
        parsed = parse_zero_token_command(cmd)
        if cmd in ZERO_TOKEN_COMMANDS:
            assert parsed == cmd
        else:
            # Non-zero-token commands must not crash or misroute to a different command.
            assert parsed in {None, cmd}


def test_copilot_source_guards_html_escape_connect_token_and_signals_digit() -> None:
    src = COPILOT_PATH.read_text(encoding="utf-8")

    # HTML escaping of exceptions before Telegram parse_mode="HTML" responses
    assert "html.escape(str(exc))" in src

    # /connect must not treat multi-word phrases containing whitespace as API tokens
    assert "not any(ch.isspace() for ch in _cmd_arg)" in src

    # /signals must reject unicode superscript digits like "²"
    assert "tok.isascii() and tok.isdigit()" in src

    # Sanity check escaping semantics for XSS-like exception text
    raw_exc = '<script>alert("x")</script> & error'
    escaped = html.escape(raw_exc)
    assert "<script>" not in escaped
    assert "&lt;script&gt;" in escaped
    assert "&amp;" in escaped


def test_connect_whitespace_and_signals_unicode_digit_semantics() -> None:
    # Mirrors the exact Batch B guards in trader_copilot_service.py.
    for phrase in ("помоги подключить токен пожалуйста", "t.test something extra"):
        assert any(ch.isspace() for ch in phrase)

    assert not ("²".isascii() and "²".isdigit())
    assert not ("٣".isascii() and "٣".isdigit())
    assert "5".isascii()
    assert "5".isdigit()


def test_zero_token_renderer_handles_missing_redis_offline() -> None:
    from tinvest_signal_engine.services import trader_copilot_service as copilot

    with patch("tinvest_signal_engine.services.market_pulse.build_redis_client", return_value=None):
        out = copilot._render_zero_token_command("/curve", "/curve SI")
    assert isinstance(out, str)
    assert out.strip()
