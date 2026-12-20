"""Pure domain macro and corporate event guard for signal delivery and Copilot."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

    from tinvest_signal_engine.domain.market_regime import CalendarEvent


@dataclass(frozen=True, slots=True)
class CalendarGuardDecision:
    is_guarded: bool
    notional_multiplier: float
    warning_ru: str
    flags: tuple[str, ...] = ()


def evaluate_calendar_guard(
    *,
    ticker: str,
    now_utc: datetime | None = None,
    calendar_flags: Sequence[str] = (),
    events: Sequence[CalendarEvent] = (),
) -> CalendarGuardDecision:
    """Detect CBR/Rosstat high-volatility windows and ticker dividend/expiration days."""
    dt = now_utc or datetime.now(tz=UTC)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    msk = dt.astimezone(UTC) + timedelta(hours=3)
    hm = msk.hour * 60 + msk.minute
    today_iso = msk.strftime("%Y-%m-%d")
    t_norm = (ticker or "").upper().split("_", 1)[0].strip()

    matched_flags: list[str] = []
    warnings: list[str] = []
    mult = 1.0

    # CBR key-rate decision window: 13:15 - 13:45 MSK on CBR_RATE_DAY
    if "CBR_RATE_DAY" in calendar_flags and (13 * 60 + 15) <= hm <= (13 * 60 + 45):
        matched_flags.append("CBR_WINDOW")
        warnings.append("окно решения ЦБ (13:30 МСК) — риск резких выносов")
        mult = max(mult, 1.5)

    # Rosstat weekly inflation window: Wednesday 18:45 - 19:15 MSK
    if ("ROSSTAT_INFLATION_WED" in calendar_flags or msk.weekday() == 2) and (18 * 60 + 45) <= hm <= (19 * 60 + 15):
        matched_flags.append("ROSSTAT_WINDOW")
        warnings.append("окно данных Росстата (19:00 МСК) — повышенный фильтр")
        mult = max(mult, 1.5)

    # Ticker-specific dividend cutoff or futures expiration today
    for ev in events:
        if ev.event_date != today_iso:
            continue
        title_up = ev.title_ru.upper()
        if t_norm and t_norm in title_up:
            if ev.category == "DIVIDEND":
                matched_flags.append("DIVIDEND_CUTOFF")
                warnings.append(f"сегодня див-отсечка по {t_norm}")
            elif ev.category == "EXPIRATION":
                matched_flags.append("EXPIRATION_DAY")
                warnings.append(f"сегодня экспирация {t_norm}")

    if not matched_flags:
        return CalendarGuardDecision(is_guarded=False, notional_multiplier=1.0, warning_ru="", flags=())

    return CalendarGuardDecision(
        is_guarded=True,
        notional_multiplier=mult,
        warning_ru="⚠️ Календарь: " + " · ".join(dict.fromkeys(warnings)),
        flags=tuple(dict.fromkeys(matched_flags)),
    )
