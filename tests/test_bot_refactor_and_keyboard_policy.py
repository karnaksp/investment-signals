"""Tests for Phase 1 bot tool consolidation, game removal, and strict inline keyboard policy."""

from __future__ import annotations

from tinvest_signal_engine.domain.telegram_callbacks import (
    build_main_menu_keyboard,
    build_news_tickers_keyboard,
    build_secondary_menu_keyboard,
    build_signal_action_keyboard,
    parse_callback_data,
)
from tinvest_signal_engine.domain.telegram_commands import (
    _COMMAND_ALIASES,
    BOT_MENU_COMMANDS,
    ZERO_TOKEN_COMMANDS,
    format_help_command_html,
    parse_zero_token_command,
)
from tinvest_signal_engine.domain.telegram_keyboard_policy import (
    ZERO_BUTTON_COMMANDS,
    KeyboardCategory,
    excluded_ticker_actions_for_command,
    get_command_keyboard_category,
    should_attach_keyboard,
)

_GAME_TOKENS = {"paper", "bet", "predict", "quiz", "whatif", "rating"}


def test_bot_menu_commands_are_unique_and_game_free() -> None:
    names = [name for name, _ in BOT_MENU_COMMANDS]
    assert len(names) == len(set(names))
    assert len(names) == 62
    for g in _GAME_TOKENS:
        assert g not in names
        assert f"/{g}" not in ZERO_TOKEN_COMMANDS
        assert f"/{g}" not in _COMMAND_ALIASES


def test_legacy_duplicates_route_via_hidden_aliases() -> None:
    names = {name for name, _ in BOT_MENU_COMMANDS}
    expected = {
        "/mood": "/pulse",
        "/leaders": "/movers",
        "/breakouts": "/levels",
        "/parity": "/metals",
        "/fx": "/rub",
        "/events": "/calendar",
        "/types": "/stats",
        "/pairs": "/spread",
        "/topspreads": "/spread",
        "/patterns": "/catalog",
        "/guide": "/catalog",
        "/detectors": "/catalog",
        "/tinvest": "/connect",
        "/broker": "/connect",
    }
    for alias, target in expected.items():
        assert alias.lstrip("/") not in names
        assert parse_zero_token_command(alias) == target
    assert _COMMAND_ALIASES["/desk"] == "/ask"
    assert _COMMAND_ALIASES["/trader"] == "/ask"


def test_help_html_is_compact_updated_and_game_free() -> None:
    help_html = format_help_command_html("ost_ap_bot")
    assert len(help_html) < 4096
    assert "/connect" in help_html
    assert "/catalog" in help_html
    assert "/portfolio" in help_html
    assert "/pos long" not in help_html
    for g in _GAME_TOKENS:
        assert f"/{g}" not in help_html


def test_menu_keyboards_have_no_games_or_duplicates() -> None:
    p1 = build_main_menu_keyboard()
    p2 = build_secondary_menu_keyboard()
    cbs = [
        btn["callback_data"]
        for page in (p1, p2)
        for row in page["inline_keyboard"]  # type: ignore[index]
        for btn in row
    ]
    for bad in ("nav:paper", "quiz:new", "nav:rating", "nav:bet", "nav:whatif"):
        assert bad not in cbs
    assert "nav:connect" in cbs
    assert "nav:catalog" in cbs
    assert "nav:spread" in cbs


def test_game_callbacks_rejected_and_signal_keyboard_has_no_paper() -> None:
    assert parse_callback_data("sig:paper:long:SBER") is None
    assert parse_callback_data("quiz:new") is None
    assert parse_callback_data("quiz:ans:q1:0") is None
    assert parse_callback_data("bet:vote:r1:up") is None

    kb = build_signal_action_keyboard("SBER", "long")
    assert kb is not None
    flat_cb = [b["callback_data"] for row in kb["inline_keyboard"] for b in row]  # type: ignore[index]
    assert not any("paper" in cb for cb in flat_cb)
    assert "sig:pivot:SBER" in flat_cb
    assert "sig:atr:SBER" in flat_cb

    pv_kb = build_signal_action_keyboard("SBER", exclude_actions=excluded_ticker_actions_for_command("/pivot"))
    assert pv_kb is not None
    pv_cb = [b["callback_data"] for row in pv_kb["inline_keyboard"] for b in row]  # type: ignore[index]
    assert "sig:pivot:SBER" not in pv_cb
    assert "sig:atr:SBER" in pv_cb

    atr_kb = build_signal_action_keyboard("SBER", exclude_actions=excluded_ticker_actions_for_command("/atr"))
    assert atr_kb is not None
    atr_cb = [b["callback_data"] for row in atr_kb["inline_keyboard"] for b in row]  # type: ignore[index]
    assert "sig:atr:SBER" not in atr_cb
    assert "sig:pivot:SBER" in atr_cb


def test_keyboard_policy_matrix_and_empty_lists() -> None:
    for cmd in ZERO_BUTTON_COMMANDS:
        assert get_command_keyboard_category(cmd) == KeyboardCategory.NONE
        assert should_attach_keyboard(cmd) is False
    assert should_attach_keyboard("/pivot", is_alert_topic=True) is False
    assert get_command_keyboard_category("/stats") == KeyboardCategory.WINDOWED_STATS
    assert get_command_keyboard_category("/alert") == KeyboardCategory.ACTIONABLE_LIST
    assert get_command_keyboard_category("/menu") == KeyboardCategory.MENU
    assert build_news_tickers_keyboard([]) is None
