"""Pure domain models and HTML formatter for recent delivered signals feed (/signals)."""

from __future__ import annotations

from dataclasses import dataclass
import html
from typing import Sequence

_SIGNAL_TYPE_RU: dict[str, str] = {
    "volume_spike": "Всплеск объёма",
    "price_jump": "Сильное движение цены",
    "spread_widening": "Расширение спреда",
    "trade_rate_spike": "Всплеск частоты сделок",
    "obi_dynamics": "Скачок дисбаланса стакана (OBI)",
    "aggressive_trade_burst": "Агрессивные сделки в ленте",
    "orderbook_imbalance": "Дисбаланс стакана",
    "orderbook_imbalance_surge": "Резкий дисбаланс стакана",
    "microstructure_combo": "Комбо-сигнал микроструктуры",
    "microstructure_combo_long": "Комбо микроструктуры (лонг)",
    "microstructure_combo_short": "Комбо микроструктуры (шорт)",
    "absorption_pinbar_short": "Пин-бар поглощения (шорт)",
    "absorption_pinbar_long": "Пин-бар поглощения (лонг)",
    "pdh_sweep_short": "Снятие максимума дня PDH (шорт)",
    "pdh_sweep_long": "Пробой максимума дня PDH (лонг)",
    "pdl_sweep_long": "Снятие минимума дня PDL (лонг)",
    "pdl_sweep_short": "Пробой минимума дня PDL (шорт)",
    "ib_sweep_short": "Снятие границы первого часа (шорт)",
    "ib_sweep_long": "Снятие границы первого часа (лонг)",
    "cross_metal_lead_lag_long": "Лаг металлов Global → MOEX (лонг)",
    "cross_metal_lead_lag_short": "Лаг металлов Global → MOEX (шорт)",
    "oi_squeeze_breakout_long": "Пробой со сжатием ОИ (лонг)",
    "oi_squeeze_breakout_short": "Пробой со сжатием ОИ (шорт)",
    "confirmed_impulse_long": "Подтверждённый импульс вверх",
    "confirmed_impulse_short": "Подтверждённый импульс вниз",
    "bear_trap_long": "Медвежья ловушка (лонг)",
    "bull_trap_short": "Бычья ловушка (шорт)",
    "trapped_aggressor_long": "Запертый продавец (лонг)",
    "trapped_aggressor_short": "Запертый покупатель (шорт)",
    "us_judas_long": "Ложный вынос на США (лонг)",
    "us_judas_short": "Ложный вынос на США (шорт)",
    "stop_sweep_above": "Снятие стопов сверху",
    "stop_sweep_below": "Снятие стопов снизу",
    "liquidity_vacuum": "Вакуум ликвидности",
    "mean_reversion_stretch": "Перерастяжение к среднему",
    "opening_drive": "Утренний импульс",
    "momentum_burst": "Импульсный разгон",
    "absorption": "Поглощение объёма",
    "tape_aggression": "Агрессия в ленте",
    "spoofing_fade": "Ложная плотность",
    "futures_positioning": "Позиционирование фьючерсов",
    "daily_futures_position_report": "Отчёт позиций FORTS",
    "market_session_open": "Открытие сессии",
    "market_session_close": "Закрытие сессии",
    "market_session_break_start": "Начало клиринга",
    "market_session_break_end": "Окончание клиринга",
}

INFORMATIONAL_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "market_session_open",
        "market_session_close",
        "market_session_break_start",
        "market_session_break_end",
        "daily_futures_position_report",
    }
)


def signal_type_label_ru(signal_type: str) -> str:
    raw = (signal_type or "").strip()
    if not raw:
        return "Сигнал"
    mapped = _SIGNAL_TYPE_RU.get(raw.lower())
    if mapped:
        return mapped
    if any("\u0400" <= ch <= "\u04ff" for ch in raw):
        return raw
    return raw.replace("_", " ").capitalize()


def infer_signal_direction(
    signal_type: str,
    *,
    explicit_direction: str = "",
    delta_obi: float | None = None,
    summary_ru: str = "",
) -> str:
    """Infer 'long', 'short', or '' from explicit direction, signal type, OBI delta, or summary."""
    exp = (explicit_direction or "").strip().lower()
    if exp in {"long", "up", "buy", "вверх", "покупка"}:
        return "long"
    if exp in {"short", "down", "sell", "вниз", "продажа"}:
        return "short"

    st = (signal_type or "").strip().lower()
    if st.endswith("_long") or "bear_trap" in st or "stop_sweep_below" in st:
        return "long"
    if st.endswith("_short") or "bull_trap" in st or "stop_sweep_above" in st:
        return "short"

    if delta_obi is not None:
        if delta_obi > 0.05:
            return "long"
        if delta_obi < -0.05:
            return "short"

    low = (summary_ru or "").lower()
    if any(cue in low for cue in ("выросла", "покупател", "вверх", "рост ", "лонги")):
        return "long"
    if any(cue in low for cue in ("снизилась", "упала", "продавц", "вниз", "шорты")):
        return "short"
    return ""


@dataclass(frozen=True, slots=True)
class RecentDeliveredSignal:
    ticker: str
    signal_type: str
    direction: str  # "long" | "short" | ""
    delivered_at_msk: str
    best_return_pct: float | None = None
    summary: str = ""


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def format_recent_signals_html(
    items: Sequence[RecentDeliveredSignal],
    *,
    limit: int = 5,
    ticker_filter: str = "",
) -> str:
    cap = max(1, min(10, int(limit)))
    shown = list(items)[:cap]
    tf = (ticker_filter or "").upper().strip()
    if not shown:
        if tf:
            return (
                f"<b>📡 Последние сигналы · {html.escape(tf)}</b>\n"
                f"• По тикеру <code>{html.escape(tf)}</code> доставленных сигналов пока нет."
            )
        return (
            "<b>📡 Последние доставленные сигналы</b>\n"
            "• В базе пока нет доставленных сигналов."
        )
    header = (
        f"<b>📡 Последние сигналы · {html.escape(tf)} ({len(shown)})</b>"
        if tf
        else f"<b>📡 Последние сигналы ({len(shown)})</b>"
    )
    lines = [header]
    for item in shown:
        d = (item.direction or "").lower()
        dot = "🟢" if d in {"long", "up", "buy", "вверх"} else ("🔴" if d in {"short", "down", "sell", "вниз"} else "⚪")
        lbl = html.escape(signal_type_label_ru(item.signal_type))
        ts = html.escape(item.delivered_at_msk or "")
        if item.best_return_pct is None:
            ret_txt = "<i>в оценке</i>"
        else:
            pct_s = _fmt_pct_2(item.best_return_pct)
            ret_txt = f"<b>{pct_s}</b>" if item.best_return_pct >= -0.005 else pct_s
        lines.append(f"{dot} <b>{html.escape(item.ticker)}</b> · {lbl}\n   <code>{ts}</code> · результат: {ret_txt}")
    return "\n".join(lines)
