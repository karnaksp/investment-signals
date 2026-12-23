"""Pure domain personal executive briefing (/digest) with nearest-alert proximity radar."""

from __future__ import annotations

import html
from dataclasses import dataclass
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.futures_expiration import lookup_moex_record
from tinvest_signal_engine.domain.text_utils import truncate_text_ellipsis

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence


@dataclass(frozen=True, slots=True)
class AlertDistanceItem:
    ticker: str
    condition_label: str
    current_price: float
    distance_pct: float
    triggered: bool = False


@dataclass(frozen=True, slots=True)
class PersonalDigestData:
    clock_str: str
    session_phase_ru: str
    next_event_line: str
    pulse_score: int | None
    pulse_mood: str
    positions_summary: tuple[str, ...] = ()
    watch_movers: tuple[str, ...] = ()
    nearest_alerts: tuple[AlertDistanceItem, ...] = ()
    top_news: tuple[tuple[str, str], ...] = ()
    anti_tilt_warning: str | None = None
    breadth_line: str = ""
    top_news_sources_html: tuple[str, ...] = ()


def _lookup_record(ticker: str, mapping: Mapping[str, Mapping[str, float]]) -> Mapping[str, float] | None:
    hit = lookup_moex_record(ticker, mapping)
    return hit[1] if hit else None


def compute_nearest_alerts(
    alerts: Sequence[object],
    moex_prices: Mapping[str, Mapping[str, float]],
    moex_levels: Mapping[str, Mapping[str, float]],
    *,
    limit: int = 3,
) -> tuple[AlertDistanceItem, ...]:
    items: list[AlertDistanceItem] = []
    for a in alerts:
        tkr = str(getattr(a, "ticker", "") or "").upper()
        cond = str(getattr(a, "condition", "") or "").lower()
        tp = getattr(a, "target_price", None)
        p_rec = _lookup_record(tkr, moex_prices)
        if not p_rec:
            continue
        last = float(p_rec.get("last") or 0.0)
        if last <= 0:
            continue
        ref: float | None = None
        lbl = ""
        if cond in {"gt", "lt"} and tp is not None and float(tp) > 0:
            ref = float(tp)
            lbl = f"{'≥' if cond == 'gt' else '≤'} {ref:g}"
        elif cond in {"pdh", "pdl"}:
            l_rec = _lookup_record(tkr, moex_levels)
            val = float(l_rec.get(cond) or 0.0) if l_rec else 0.0
            if val > 0:
                ref = val
                lbl = f"{cond.upper()} ({ref:g})"
        if ref is None or ref <= 0:
            continue
        is_triggered = (cond in {"gt", "pdh"} and last >= ref) or (cond in {"lt", "pdl"} and last <= ref)
        dist_pct = 0.0 if is_triggered else abs(ref - last) / last * 100.0
        items.append(
            AlertDistanceItem(
                ticker=tkr,
                condition_label=lbl,
                current_price=last,
                distance_pct=dist_pct,
                triggered=is_triggered,
            )
        )
    items.sort(key=lambda x: (0 if x.triggered else 1, x.distance_pct))
    return tuple(items[:limit])


def format_personal_digest_html(data: PersonalDigestData) -> str:
    lines = [
        "<b>📋 Личный брифинг (/digest)</b>",
        f"<code>{html.escape(data.clock_str)}</code> · {html.escape(data.session_phase_ru)}",
        f"• <b>Далее:</b> {html.escape(data.next_event_line)}",
    ]
    if data.pulse_score is not None:
        lines.append(f"• <b>Пульс MOEX:</b> <b>{data.pulse_score}/100</b> ({html.escape(data.pulse_mood)})")
    if data.breadth_line:
        lines.append(f"• <b>Ширина MOEX:</b> {html.escape(data.breadth_line)}")
    if data.anti_tilt_warning:
        lines.append(f"\n⚠️ <b>Анти-тильт:</b> {html.escape(data.anti_tilt_warning)}")

    if data.positions_summary:
        lines.append("\n<b>Открытые позиции:</b>")
        lines.extend(f"• {ps}" for ps in data.positions_summary[:4])

    if data.watch_movers:
        lines.append("\n<b>Избранное (топ движения):</b>")
        lines.extend(f"• {wm}" for wm in data.watch_movers[:4])

    if data.nearest_alerts:
        lines.append("\n<b>Ближайшие алерты:</b>")
        for al in data.nearest_alerts[:3]:
            status_part = "<b>СРАБОТАЛ</b>" if al.triggered else f"осталось <b>{al.distance_pct:.2f}%</b>"
            lines.append(
                f"• <b>{html.escape(al.ticker)}</b> {html.escape(al.condition_label)} "
                f"(сейчас <code>{al.current_price:g}</code>, {status_part})"
            )

    if data.top_news:
        lines.append("\n<b>Главные новости:</b>")
        for idx, (sent, title) in enumerate(data.top_news[:2]):
            s_up = (sent or "").upper()
            dot = "🟢" if s_up == "POSITIVE" else ("🔴" if s_up == "NEGATIVE" else "⚪")
            src_html = (
                data.top_news_sources_html[idx]
                if idx < len(data.top_news_sources_html)
                else ""
            )
            src_suffix = f" <i>({src_html})</i>" if src_html else ""
            lines.append(f"{dot} {html.escape(truncate_text_ellipsis(title, 105))}{src_suffix}")

    if not (data.positions_summary or data.watch_movers or data.nearest_alerts):
        lines.append("\n<i>Настройте /watch, /pos и /alert — они появятся прямо в этом брифинге.</i>")
    return "\n".join(lines)
