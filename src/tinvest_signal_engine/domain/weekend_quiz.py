"""Pure domain Weekend 'Угадай импульс' Quiz engine with leaderboard & reveal formatting."""

from __future__ import annotations

import html
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.number_format import signed_float

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence


@dataclass(frozen=True, slots=True)
class WeekendQuizQuestion:
    quiz_id: str
    created_at: str
    resolve_at: str
    anonymized_prompt_html: str
    real_ticker: str
    signal_type: str
    entry_price: float
    ret_30m_pct: float
    correct_choice: str  # "long" | "short" | "skip"
    status: str = "OPEN"  # OPEN | RESOLVED
    chat_id: str = ""
    message_id: int | None = None
    message_thread_id: int | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "quiz_id": self.quiz_id,
            "created_at": self.created_at,
            "resolve_at": self.resolve_at,
            "anonymized_prompt_html": self.anonymized_prompt_html,
            "real_ticker": self.real_ticker,
            "signal_type": self.signal_type,
            "entry_price": self.entry_price,
            "ret_30m_pct": round(self.ret_30m_pct, 2),
            "correct_choice": self.correct_choice,
            "status": self.status,
            "chat_id": self.chat_id,
            "message_id": self.message_id,
            "message_thread_id": self.message_thread_id,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> WeekendQuizQuestion:
        mid = data.get("message_id")
        tid = data.get("message_thread_id")
        return cls(
            quiz_id=str(data["quiz_id"]),
            created_at=str(data.get("created_at") or datetime.now(tz=UTC).isoformat()),
            resolve_at=str(data.get("resolve_at") or datetime.now(tz=UTC).isoformat()),
            anonymized_prompt_html=str(data.get("anonymized_prompt_html") or ""),
            real_ticker=str(data.get("real_ticker") or ""),
            signal_type=str(data.get("signal_type") or ""),
            entry_price=float(data.get("entry_price") or 0.0),  # type: ignore[arg-type]
            ret_30m_pct=float(data.get("ret_30m_pct") or 0.0),  # type: ignore[arg-type]
            correct_choice=str(data.get("correct_choice") or "skip"),
            status=str(data.get("status") or "OPEN"),
            chat_id=str(data.get("chat_id") or ""),
            message_id=int(mid) if mid is not None else None,  # type: ignore[arg-type]
            message_thread_id=int(tid) if tid is not None else None,  # type: ignore[arg-type]
        )


def classify_quiz_outcome(ret_30m_pct: float) -> str:
    if ret_30m_pct >= 0.45:
        return "long"
    if ret_30m_pct <= -0.45:
        return "short"
    return "skip"


def score_quiz_votes(
    question: WeekendQuizQuestion,
    votes: Mapping[str, str],
    user_names: Mapping[str, str],
) -> dict[str, object]:
    counts = {"long": 0, "short": 0, "skip": 0}
    winners: list[tuple[str, str]] = []
    for uid, choice in votes.items():
        ch = (choice or "").lower()
        if ch in counts:
            counts[ch] += 1
        if ch == question.correct_choice:
            winners.append((uid, user_names.get(uid) or f"Игрок {uid[-4:]}"))
    return {
        "total_votes": len(votes),
        "counts": counts,
        "winners": winners,
    }


def format_quiz_question_html(question: WeekendQuizQuestion) -> str:
    return (
        "<b>🎲 Викторина выходного дня: «Угадай импульс»</b>\n"
        f"{question.anonymized_prompt_html}\n\n"
        "<i>Куда пошла цена за следующие 30 минут? Голосуйте кнопками ниже — развязка через 60 мин!</i>"
    )


def format_quiz_reveal_html(
    question: WeekendQuizQuestion,
    result: Mapping[str, object],
    leaderboard: Sequence[tuple[str, int]],
) -> str:
    ans_ru = {"long": "🟢 Лонг", "short": "🔴 Шорт", "skip": "⚪ Пропуск (боковик)"}.get(
        question.correct_choice, question.correct_choice
    )
    counts = result.get("counts") or {}
    winners = list(result.get("winners") or [])  # type: ignore[arg-type]
    lines = [
        "<b>🏁 Развязка викторины «Угадай импульс»</b>",
        f"• <b>Бумага:</b> <b>{html.escape(question.real_ticker)}</b> ({html.escape(question.signal_type)})",
        f"• <b>Цена входа:</b> <code>{question.entry_price:g}</code> → <b>+30 мин:</b> <b>{signed_float(question.ret_30m_pct, 2)}%</b>",
        f"• <b>Правильный ответ:</b> <b>{ans_ru}</b>",
        f"• <b>Голоса:</b> всего {result.get('total_votes', 0)} (🟢 {counts.get('long', 0)} · 🔴 {counts.get('short', 0)} · ⚪ {counts.get('skip', 0)})",  # type: ignore[union-attr]
    ]
    if winners:
        names = ", ".join(html.escape(w[1]) for w in winners[:8])
        lines.append(f"• <b>Угадали (+1 очко):</b> {names}")
    if leaderboard:
        lines.append("\n" + format_quiz_leaderboard_html(leaderboard))
    return "\n".join(lines)


def format_quiz_leaderboard_html(leaderboard: Sequence[tuple[str, int]]) -> str:
    if not leaderboard:
        return "<b>🏆 Рейтинг интуитов недели:</b> пока пусто — участвуйте в /quiz!"
    lines = ["<b>🏆 Топ интуитов недели:</b>"]
    for idx, (name, pts) in enumerate(leaderboard[:5], start=1):
        medal = "🥇" if idx == 1 else ("🥈" if idx == 2 else ("🥉" if idx == 3 else f"{idx}."))
        lines.append(f"{medal} {html.escape(name)} — <b>{pts}</b> очк.")
    return "\n".join(lines)
