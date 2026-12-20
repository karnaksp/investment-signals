"""Pure domain personal bounded trade-idea scratchpad (/note)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, UTC
import html
import uuid

from tinvest_signal_engine.domain.futures_expiration import lookup_moex_record
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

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


def _lookup_note_quote(
    text: str,
    moex_prices: Mapping[str, Mapping[str, float]] | None,
) -> tuple[float, float] | None:
    if not moex_prices or not text:
        return None
    head = text.split(maxsplit=1)[0].lstrip("$#").upper().strip(".,:;!?()")
    if not head or len(head) > 12:
        return None
    hit = lookup_moex_record(head, moex_prices)
    if hit is None:
        return None
    _, rec = hit
    last = float(rec.get("last") or 0.0)
    if last <= 0:
        return None
    return last, float(rec.get("change_pct") or 0.0)


def _fmt_pct_2(val: float) -> str:
    """Format percentage with 2 decimals, avoiding signed negative zero."""
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def format_notes_list_html(
    notes: tuple[TraderNote, ...],
    *,
    moex_prices: Mapping[str, Mapping[str, float]] | None = None,
) -> str:
    if not notes:
        return (
            "<b>📝 Заметок пока нет</b>\n"
            "• Добавить: <code>/note SBER тест уровня 275 перед отчётом</code>"
        )
    lines = [f"<b>📝 Заметки ({len(notes)}/{MAX_NOTES})</b>"]
    for n in notes:
        q = _lookup_note_quote(n.text, moex_prices)
        q_badge = f" <i>[{q[0]:g}, {_fmt_pct_2(q[1])}]</i>" if q is not None else ""
        lines.append(
            f"• <code>{html.escape(n.note_id)}</code> ({html.escape(n.created_at_msk)}) — {html.escape(n.text)}{q_badge}"
        )
    lines.append("\nУдалить: <code>/note del ID</code> · Очистить: <code>/note clear</code>")
    return "\n".join(lines)


def apply_note_command(
    notes: tuple[TraderNote, ...],
    args: str,
    *,
    now: datetime | None = None,
    moex_prices: Mapping[str, Mapping[str, float]] | None = None,
) -> tuple[tuple[TraderNote, ...], str]:
    raw = (args or "").strip()
    if not raw:
        return notes, format_notes_list_html(notes, moex_prices=moex_prices)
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
    norm_new = raw[:MAX_NOTE_LEN].strip().lower()
    existing = next((n for n in notes if n.text.strip().lower() == norm_new), None)
    if existing is not None:
        return notes, f"Такая заметка уже есть: <code>{html.escape(existing.note_id)}</code>."
    if len(notes) >= MAX_NOTES:
        return notes, f"Достигнут лимит ({MAX_NOTES} заметок). Удалите старые через <code>/note del ID</code>."
    dt = now or datetime.now(tz=UTC)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    ts_msk = (dt + timedelta(hours=3)).strftime("%d.%m %H:%M")
    nid = uuid.uuid4().hex[:5]
    note = TraderNote(note_id=nid, text=raw[:MAX_NOTE_LEN], created_at_msk=ts_msk)
    return (*notes, note), f"📝 Заметка <code>{nid}</code> сохранена: {html.escape(note.text)}"
