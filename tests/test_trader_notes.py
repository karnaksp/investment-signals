"""Unit tests for Stage 45 /note personal trader scratchpad and 1-tap delete buttons."""

from __future__ import annotations

from datetime import UTC, datetime

from tinvest_signal_engine.domain.telegram_callbacks import (
    build_notes_list_keyboard,
    parse_callback_data,
)
from tinvest_signal_engine.domain.trader_notes import (
    MAX_NOTES,
    apply_note_command,
    format_notes_list_html,
)


def test_apply_note_command_lifecycle() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
    notes, msg_empty = apply_note_command((), "", now=now)
    assert notes == ()
    assert "пока нет" in msg_empty

    notes, msg_add = apply_note_command(notes, "SBER <b>проверка</b>", now=now)
    assert len(notes) == 1
    assert "&lt;b&gt;" in msg_add
    nid = notes[0].note_id

    kb = build_notes_list_keyboard(notes)
    assert kb is not None
    btn = kb["inline_keyboard"][0][0]
    parsed = parse_callback_data(btn["callback_data"])
    assert parsed is not None
    assert parsed.kind == "note"
    assert parsed.action == "del"
    assert parsed.arg1 == nid

    list_html = format_notes_list_html(notes)
    assert nid in list_html
    assert "1/30" in list_html

    notes, msg_del = apply_note_command(notes, f"del {nid}", now=now)
    assert notes == ()
    assert "удалена" in msg_del

    notes, _ = apply_note_command(notes, "one", now=now)
    notes, msg_clr = apply_note_command(notes, "clear", now=now)
    assert notes == ()
    assert "очищены" in msg_clr


def test_notes_enrich_live_ticker_quote() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
    prices = {"SBER_TQBR": {"last": 270.3, "change_pct": 0.1}}
    notes, _ = apply_note_command((), "SBER тест 275", now=now)
    notes, _ = apply_note_command(notes, "Посмотреть отчёт в понедельник", now=now)
    out = format_notes_list_html(notes, moex_prices=prices)
    assert "[270.3, +0.10%]" in out
    assert out.count("[") == 1


def test_note_cap_limit() -> None:
    notes = ()
    for i in range(MAX_NOTES):
        notes, _ = apply_note_command(notes, f"note {i}")
    assert len(notes) == MAX_NOTES
    same, msg = apply_note_command(notes, "overflow")
    assert len(same) == MAX_NOTES
    assert "лимит" in msg
    assert build_notes_list_keyboard(()) is None
