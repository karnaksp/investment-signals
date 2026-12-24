"""Pure domain News Speed Leaderboard for comparing source latency across merged clusters."""

from __future__ import annotations

import html
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import datetime


@dataclass(frozen=True, slots=True)
class NewsSourceSpeedStat:
    """Aggregated speed stats for a single NewsHub source."""

    source: str
    wins: int
    losses: int
    solo_first: int
    avg_lag_sec: float
    win_rate_pct: float

    @property
    def duels(self) -> int:
        return self.wins + self.losses


def compute_merge_speed_delta(
    existing_sources: Sequence[str],
    existing_pub: datetime,
    incoming_source: str,
    incoming_pub: datetime,
) -> tuple[str, str, float] | None:
    """Return (winner_source, loser_source, lag_sec) when a new source reports the same story."""
    inc = (incoming_source or "").strip()
    if not inc or not existing_sources:
        return None
    existing_set = {(s or "").strip().lower() for s in existing_sources if (s or "").strip()}
    if inc.lower() in existing_set:
        return None
    first_existing = (existing_sources[0] or "").strip()
    if not first_existing:
        return None
    diff_sec = (incoming_pub - existing_pub).total_seconds()
    lag_sec = min(7200.0, max(0.0, abs(diff_sec)))
    if diff_sec < 0:
        return (inc, first_existing, lag_sec)
    return (first_existing, inc, lag_sec)


def rank_news_speed_stats(
    raw_stats: Mapping[str, Mapping[str, float]],
    *,
    limit: int = 20,
) -> tuple[NewsSourceSpeedStat, ...]:
    """Rank news sources by first-to-report win rate, duels, and solo scoops."""
    rows: list[NewsSourceSpeedStat] = []
    for src, rec in (raw_stats or {}).items():
        if not isinstance(rec, Mapping):
            continue
        wins = max(0, int(rec.get("wins") or 0))
        losses = max(0, int(rec.get("losses") or 0))
        solo = max(0, int(rec.get("solo_first") or 0))
        lag_sum = max(0.0, float(rec.get("lag_sum_sec") or 0.0))
        lag_cnt = max(0, int(rec.get("lag_count") or 0))
        duels = wins + losses
        if duels == 0 and solo == 0:
            continue
        avg_lag = (lag_sum / lag_cnt) if lag_cnt > 0 else 0.0
        win_rate = ((wins / duels) * 100.0) if duels > 0 else 0.0
        rows.append(
            NewsSourceSpeedStat(
                source=str(src),
                wins=wins,
                losses=losses,
                solo_first=solo,
                avg_lag_sec=round(avg_lag, 1),
                win_rate_pct=round(win_rate, 1),
            )
        )
    rows.sort(
        key=lambda r: (
            1 if r.duels > 0 else 0,
            r.win_rate_pct,
            r.wins,
            r.solo_first,
            -r.avg_lag_sec,
        ),
        reverse=True,
    )
    return tuple(rows[: max(1, limit)])


def format_news_speed_html(stats: Sequence[NewsSourceSpeedStat]) -> str:
    """Render concise Russian Telegram HTML leaderboard for /newsspeed."""
    if not stats:
        return (
            "<b>⚡ Рейтинг скорости 40 источников (/newsspeed)</b>\n"
            "• Статистика пока накапливается при склейке одинаковых новостей.\n"
            "• Загляните чуть позже — таблица обновляется автоматически."
        )
    shown = stats[:15]
    cap_note = f" (топ-{len(shown)} из {len(stats)})" if len(stats) > len(shown) else ""
    lines = [
        f"<b>⚡ Рейтинг скорости источников{cap_note} (/newsspeed)</b>",
        "<i>Кто приносит факт первым при совпадении новостей (подтверждённые дубли из 40 лент):</i>",
        "",
    ]
    for idx, row in enumerate(shown, start=1):
        medal = "🥇" if idx == 1 else ("🥈" if idx == 2 else ("🥉" if idx == 3 else f"{idx}."))
        if row.duels > 0:
            lag_txt = f" · ср. лаг {row.avg_lag_sec / 60.0:.1f} мин" if row.avg_lag_sec >= 60 else f" · ср. лаг {row.avg_lag_sec:.0f}с"
            lines.append(
                f"{medal} <b>{html.escape(row.source)}</b> — "
                f"<b>{row.win_rate_pct:.0f}%</b> ({row.wins}/{row.duels}), соло {row.solo_first}{lag_txt}"
            )
        else:
            lines.append(
                f"{medal} <b>{html.escape(row.source)}</b> — соло {row.solo_first} (дуэлей пока нет)"
            )
    return "\n".join(lines)
