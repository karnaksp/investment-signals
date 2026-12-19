"""Pure domain personal bounded trade-idea scratchpad (/note)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import html
from typing import Mapping
import uuid

MAX_NOTES = 30
MAX_NOTE_LEN = 220


@dataclass(frozen=True, slots=True)
class TraderNote:
    note_id: str
    text: str
    created_at_msk: str

    def to_dict(self) -> dict[str, str]:
        return {
            "note_id": self.note_id,
            "text": self.text,
            "created_at_msk": self.created_at_msk,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> TraderNote:
        return cls(
            note_id=str(data["note_id"]),
            text=str(data["text"]),
            created_at_msk=str(data.get("created_at_msk") or ""),
        )


def format_notes_list_html(notes: tuple[TraderNote, ...]) -> str:
    if not notes:
        return (
            "<b>📝 Заметок пока нет</b>\n"
            "• Добавить: <code>/note SBER тест уровня 275 перед отчётом</code>"
        )
    lines = [f"<b>📝 Заметки ({len(notes)}/{MAX_NOTES})</b>"]
    for n in notes:
        lines.append(
            f"• <code>{html.escape(n.note_id)}</code> ({html.escape(n.created_at_msk)}) — {html.escape(n.text)}"
        )
    lines.append("\nУдалить: <code>/note del ID</code> · Очистить: <code>/note clear</code>")
    return "\n".join(lines)


def apply_note_command(
    notes: tuple[TraderNote, ...],
    args: str,
    *,
    now: datetime | None = None,
) -> tuple[tuple[TraderNote, ...], str]:
    raw = (args or "").strip()
    if not raw:
        return notes, format_notes_list_html(notes)
    tokens = raw.split()
    head = tokens[0].lower()
    if head in {"clear", "очистить"}:
        return (), "Все заметки очищены."
    if head in {"del", "rm", "delete", "удалить"} and len(tokens) >= 2:
        nid = tokens[1].strip()
        rem = tuple(n for n in notes if n.note_id != nid)
        if len(rem) == len(notes):
            return notes, f"Заметка <code>{html.escape(nid)}</code> не найдена."
        return rem, f"Заметка <code>{html.escape(nid)}</code> удалена."
    if len(notes) >= MAX_NOTES:
        return notes, f"Достигнут лимит ({MAX_NOTES} заметок). Удалите старые через <code>/note del ID</code>."
    dt = now or datetime.now(tz=timezone.utc)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    ts_msk = (dt + timedelta(hours=3)).strftime("%d.%m %H:%M")
    nid = uuid.uuid4().hex[:5]
    note = TraderNote(note_id=nid, text=raw[:MAX_NOTE_LEN], created_at_msk=ts_msk)
    return notes + (note,), f"📝 Заметка <code>{nid}</code> сохранена: {html.escape(note.text)}"
