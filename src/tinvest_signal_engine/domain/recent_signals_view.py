"""Pure domain models and HTML formatter for recent delivered signals feed (/signals)."""

from __future__ import annotations

from dataclasses import dataclass
import html
from typing import Sequence

_SIGNAL_TYPE_RU: dict[str, str] = {
    "stop_sweep_above": "Снятие стопов сверху",
    "stop_sweep_below": "Снятие стопов снизу",
    "orderbook_imbalance_surge": "Дисбаланс стакана",
    "volume_spike": "Всплеск объёма",
    "breakout_with_volume": "Пробой на объёме",
    "liquidity_vacuum": "Вакуум ликвидности",
    "mean_reversion_stretch": "Перерастяжение к среднему",
    "opening_drive": "Утренний импульс",
    "momentum_burst": "Импульсный разгон",
    "absorption": "Поглощение объёма",
    "tape_aggression": "Агрессия в ленте",
    "spoofing_fade": "Ложная плотность",
}


def signal_type_label_ru(signal_type: str) -> str:
    raw = (signal_type or "").strip()
    if not raw:
        return "Сигнал"
    mapped = _SIGNAL_TYPE_RU.get(raw.lower())
    if mapped:
        return mapped
    return raw.replace("_", " ").capitalize()


@dataclass(frozen=True, slots=True)
class RecentDeliveredSignal:
    ticker: str
    signal_type: str
    direction: str  # "long" | "short" | ""
    delivered_at_msk: str
    best_return_pct: float | None = None
    summary: str = ""


def format_recent_signals_html(items: Sequence[RecentDeliveredSignal], *, limit: int = 5) -> str:
    cap = max(1, min(10, int(limit)))
    shown = list(items)[:cap]
    if not shown:
        return (
            "<b>📡 Последние доставленные сигналы</b>\n"
            "• В базе пока нет доставленных сигналов."
        )
    lines = [f"<b>📡 Последние сигналы ({len(shown)})</b>"]
    for item in shown:
        d = (item.direction or "").lower()
        dot = "🟢" if d in {"long", "up", "buy", "вверх"} else ("🔴" if d in {"short", "down", "sell", "вниз"} else "⚪")
        lbl = html.escape(signal_type_label_ru(item.signal_type))
        ts = html.escape(item.delivered_at_msk or "")
        if item.best_return_pct is None:
            ret_txt = "<i>в оценке</i>"
        elif item.best_return_pct >= 0:
            ret_txt = f"<b>{item.best_return_pct:+.2f}%</b>"
        else:
            ret_txt = f"{item.best_return_pct:+.2f}%"
        lines.append(f"{dot} <b>{html.escape(item.ticker)}</b> · {lbl}\n   <code>{ts}</code> · результат: {ret_txt}")
    return "\n".join(lines)
