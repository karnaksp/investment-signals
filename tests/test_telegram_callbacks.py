"""Unit tests for Stage 2 Telegram inline keyboards, callback parsing, and reply helpers."""

from __future__ import annotations

from unittest.mock import Mock

import httpx

from tinvest_signal_engine.adapters import telegram_command_replies as replies
from tinvest_signal_engine.domain.telegram_callbacks import (
    build_chart_action_keyboard,
    build_compass_nav_keyboard,
    build_heatmap_sector_keyboard,
    build_main_menu_keyboard,
    build_news_tickers_keyboard,
    build_signal_action_keyboard,
    build_stats_window_keyboard,
    parse_callback_data,
)


def _iter_buttons(kb: dict[str, object]) -> list[dict[str, str]]:
    rows = kb["inline_keyboard"]
    return [btn for row in rows for btn in row]  # type: ignore[union-attr]


def test_all_keyboard_callbacks_fit_telegram_64_byte_limit_and_roundtrip() -> None:
    for kb in (
        build_main_menu_keyboard(),
        build_compass_nav_keyboard("market"),
        build_signal_action_keyboard("SBER", "bull_trap_short"),
        build_signal_action_keyboard("GDH7", "long"),
        build_chart_action_keyboard("MXH7", active_tf="1d"),
        build_heatmap_sector_keyboard(),
    ):
        assert kb is not None
        for btn in _iter_buttons(kb):
            cb = btn["callback_data"]
            assert len(cb.encode("utf-8")) <= 64
            parsed = parse_callback_data(cb)
            assert parsed is not None, f"Failed to parse callback_data={cb!r}"


def test_signal_action_keyboard_matches_direction() -> None:
    kb_short = build_signal_action_keyboard("BRZ6", "bull_trap_short")
    assert kb_short is not None
    cbs_short = [b["callback_data"] for b in _iter_buttons(kb_short)]
    assert "sig:paper:short:BRZ6" in cbs_short

    kb_long = build_signal_action_keyboard("SBER", "long")
    assert kb_long is not None
    cbs_long = [b["callback_data"] for b in _iter_buttons(kb_long)]
    assert "sig:paper:long:SBER" in cbs_long


def test_parse_callback_data_rejects_oversized_or_invalid() -> None:
    assert parse_callback_data("") is None
    assert parse_callback_data("x" * 65) is None
    assert parse_callback_data("unknown:123") is None
    assert parse_callback_data("sig:paper:sideways:SBER") is None


def test_answer_edit_and_send_photo_helpers() -> None:
    client = Mock()
    client.post.return_value = httpx.Response(200, json={"ok": True, "result": True})
    assert replies.answer_callback_query(client, "TOK", "cb1", text="Done") is True
    assert replies.edit_message_text(client, "TOK", chat_id=1, message_id=2, text="<b>Hi</b>") is True

    client.post.return_value = httpx.Response(400, json={"ok": False, "description": "Bad Request: message is not modified"})
    assert replies.edit_message_text(client, "TOK", chat_id=1, message_id=2, text="<b>Hi</b>") is True

    client.post.return_value = httpx.Response(200, json={"ok": True, "result": {"message_id": 99}})
    resp = replies.send_photo_bytes(
        client, "TOK", chat_id=1, png_bytes=b"\x89PNG\r\n\x1a\n", caption="Chart", message_thread_id=7
    )
    assert resp is not None
    assert resp.status_code == 200


def test_news_ticker_callbacks_and_keyboard() -> None:
    from types import SimpleNamespace

    assert parse_callback_data("news:all") is not None
    assert parse_callback_data("news:all").kind == "news"  # type: ignore[union-attr]
    assert parse_callback_data("news:all").action == "all"  # type: ignore[union-attr]
    parsed_t = parse_callback_data("news:t:RUAL")
    assert parsed_t is not None
    assert parsed_t.kind == "news"
    assert parsed_t.action == "ticker"
    assert parsed_t.arg1 == "RUAL"

    clusters = [
        SimpleNamespace(tickers=("CR", "RUAL")),
        SimpleNamespace(tickers=("RUAL", "BR", "OZON", "SBER")),
    ]
    kb = build_news_tickers_keyboard(clusters)
    assert kb is not None
    btns = _iter_buttons(kb)
    cbs = [b["callback_data"] for b in btns]
    assert cbs[:4] == ["news:t:CR", "news:t:RUAL", "news:t:BR", "news:t:OZON"]
    for cb in cbs:
        assert len(cb.encode("utf-8")) <= 64
        assert parse_callback_data(cb) is not None

    kb_active = build_news_tickers_keyboard(clusters, active_ticker="RUAL")
    assert kb_active is not None
    active_cbs = [b["callback_data"] for b in _iter_buttons(kb_active)]
    assert "news:all" in active_cbs
    assert any(b["text"] == "• RUAL" for b in _iter_buttons(kb_active))

    assert build_news_tickers_keyboard([]) is None


def test_top_tickers_window_switcher_callback() -> None:
    parsed = parse_callback_data("win:tt:30")
    assert parsed is not None
    assert parsed.kind == "win"
    assert parsed.action == "tt"
    assert parsed.arg1 == "30"
    kb = build_stats_window_keyboard("tt", active_days=30)
    assert kb is not None
    btns = _iter_buttons(kb)
    assert [b["callback_data"] for b in btns] == ["win:tt:7", "win:tt:14", "win:tt:30"]
    assert btns[2]["text"] == "• 30 дн."
    for b in btns:
        assert parse_callback_data(b["callback_data"]) is not None


def test_stats_window_switcher_callback() -> None:
    parsed = parse_callback_data("win:st:7")
    assert parsed is not None
    assert parsed.kind == "win"
    assert parsed.action == "st"
    assert parsed.arg1 == "7"
    kb = build_stats_window_keyboard("st", active_days=7)
    assert kb is not None
    btns = _iter_buttons(kb)
    assert [b["callback_data"] for b in btns] == ["win:st:7", "win:st:14", "win:st:30"]
    assert btns[0]["text"] == "• 7 дн."
    for b in btns:
        assert parse_callback_data(b["callback_data"]) is not None
