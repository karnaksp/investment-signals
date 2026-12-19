"""Pure domain MOEX/FORTS trading schedule and clearing countdown clock (/session)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import html

from tinvest_signal_engine.domain.market_regime import MOEX_HOLIDAY_DATES

_WEEKDAYS_RU = ("Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс")


@dataclass(frozen=True, slots=True)
class MoexSessionClock:
    now_msk_str: str
    is_weekend: bool
    tqbr_status: str
    forts_status: str
    next_event_title: str
    countdown_str: str
    liquidity_tip: str
    is_holiday: bool = False


def _fmt_countdown(minutes: int) -> str:
    m = max(1, int(minutes))
    h, rem = divmod(m, 60)
    if h > 0 and rem > 0:
        return f"{h}ч {rem}м"
    if h > 0:
        return f"{h}ч"
    return f"{rem}м"


def _mins_to(cur_min: int, target_h: int, target_m: int, *, add_days: int = 0) -> int:
    return add_days * 1440 + (target_h * 60 + target_m) - cur_min


def _next_trading_open(cur_date: date, cur_min: int) -> tuple[str, str]:
    """Return (next_event_title, countdown_str) skipping consecutive MOEX holidays."""
    next_day = cur_date + timedelta(days=1)
    add_days = 1
    while next_day in MOEX_HOLIDAY_DATES and add_days < 14:
        next_day += timedelta(days=1)
        add_days += 1
    nwd = next_day.weekday()
    if nwd in {5, 6}:
        next_h, next_m = 9, 50
        if add_days == 1:
            next_title = f"Выходная сессия {_WEEKDAYS_RU[nwd]} (09:50 МСК)"
        else:
            next_title = f"Выходная сессия {_WEEKDAYS_RU[nwd]} ({next_day:%d.%m}, 09:50 МСК)"
    else:
        next_h, next_m = 6, 50
        if add_days == 1:
            next_title = "Утренняя сессия Пн (06:50 МСК)" if cur_date.weekday() == 6 else "Утренняя сессия (06:50 МСК)"
        else:
            next_title = f"Утренняя сессия {_WEEKDAYS_RU[nwd]} ({next_day:%d.%m}, 06:50 МСК)"
    return next_title, _fmt_countdown(_mins_to(cur_min, next_h, next_m, add_days=add_days))


def _next_forts_open_label(cur_date: date) -> str:
    """Return Russian FORTS reopening label on weekends, skipping Monday MOEX holidays."""
    next_day = cur_date + timedelta(days=1)
    for _ in range(14):
        if next_day.weekday() < 5 and next_day not in MOEX_HOLIDAY_DATES:
            break
        next_day += timedelta(days=1)
    if next_day.weekday() == 0 and (next_day - cur_date).days <= 2:
        return "Закрыта до понедельника"
    return f"Закрыта до {_WEEKDAYS_RU[next_day.weekday()]} ({next_day:%d.%m})"


def compute_moex_session_clock(now_utc: datetime) -> MoexSessionClock:
    """Compute live MOEX/FORTS session phase, next transition event, and countdown."""
    dt = now_utc if now_utc.tzinfo is not None else now_utc.replace(tzinfo=timezone.utc)
    msk = dt.astimezone(timezone(timedelta(hours=3)))
    wd = msk.weekday()
    cur_min = msk.hour * 60 + msk.minute
    now_str = f"{_WEEKDAYS_RU[wd]}, {msk:%d.%m} · {msk:%H:%M} МСК"

    # Official MOEX non-trading public holiday
    cur_date = msk.date()
    if cur_date in MOEX_HOLIDAY_DATES:
        holiday_title = MOEX_HOLIDAY_DATES[cur_date].split("—")[0].strip()
        next_title, countdown_str = _next_trading_open(cur_date, cur_min)
        return MoexSessionClock(
            now_msk_str=now_str,
            is_weekend=False,
            tqbr_status=f"Закрыта ({holiday_title})",
            forts_status=f"Закрыта ({holiday_title})",
            next_event_title=next_title,
            countdown_str=countdown_str,
            liquidity_tip="Праздничный день — MOEX закрыта. Разберите уровни PDH/PDL и настройте /alert.",
            is_holiday=True,
        )

    # Weekend: Saturday (5) / Sunday (6)
    if wd in {5, 6}:
        if cur_min < 9 * 60 + 50:
            return MoexSessionClock(
                now_msk_str=now_str,
                is_weekend=True,
                tqbr_status="Закрыта (до 09:50 МСК)",
                forts_status=_next_forts_open_label(cur_date),
                next_event_title="Выходная сессия TQBR (±3%)",
                countdown_str=_fmt_countdown(_mins_to(cur_min, 9, 50)),
                liquidity_tip="Рынок закрыт — удобное время проверить /week, /portfolio и настроить /alert.",
            )
        if cur_min < 19 * 60:
            return MoexSessionClock(
                now_msk_str=now_str,
                is_weekend=True,
                tqbr_status="Выходная сессия (±3%, тонкий стакан)",
                forts_status=_next_forts_open_label(cur_date),
                next_event_title="Закрытие выходной сессии (19:00 МСК)",
                countdown_str=_fmt_countdown(_mins_to(cur_min, 19, 0)),
                liquidity_tip="Узкий стакан и планки ±3%: только лимитные заявки и меньший лот.",
            )
        next_title, countdown_str = _next_trading_open(cur_date, cur_min)
        return MoexSessionClock(
            now_msk_str=now_str,
            is_weekend=True,
            tqbr_status="Закрыта",
            forts_status=_next_forts_open_label(cur_date),
            next_event_title=next_title,
            countdown_str=countdown_str,
            liquidity_tip="Торги завершены — изучите /corr и /vol перед новой сессией.",
        )

    # Weekdays (Mon-Fri)
    if cur_min < 6 * 60 + 50:
        return MoexSessionClock(
            now_msk_str=now_str,
            is_weekend=False,
            tqbr_status="Ночной перерыв",
            forts_status="Ночной перерыв",
            next_event_title="Утренняя сессия TQBR (06:50 МСК)",
            countdown_str=_fmt_countdown(_mins_to(cur_min, 6, 50)),
            liquidity_tip="Перед открытием проверьте глобальный фон в /metals и /market.",
        )
    if cur_min < 8 * 60 + 50:
        return MoexSessionClock(
            now_msk_str=now_str,
            is_weekend=False,
            tqbr_status="Утренняя сессия",
            forts_status="Закрыта (до 08:50 МСК)",
            next_event_title="Утренняя сессия FORTS (08:50 МСК)",
            countdown_str=_fmt_countdown(_mins_to(cur_min, 8, 50)),
            liquidity_tip="На утренних акциях спред шире среднего — не догоняйте первые свечи.",
        )
    if cur_min < 10 * 60:
        return MoexSessionClock(
            now_msk_str=now_str,
            is_weekend=False,
            tqbr_status="Утренняя сессия",
            forts_status="Утренняя сессия",
            next_event_title="Открытие основной сессии (10:00 МСК)",
            countdown_str=_fmt_countdown(_mins_to(cur_min, 10, 0)),
            liquidity_tip="Высокий риск ложного выноса в первые 5–10 минут после 10:00 МСК.",
        )
    if cur_min < 14 * 60:
        return MoexSessionClock(
            now_msk_str=now_str,
            is_weekend=False,
            tqbr_status="Основная сессия (высокая ликвидность)",
            forts_status="Основная сессия",
            next_event_title="Дневной клиринг FORTS (14:00 МСК)",
            countdown_str=_fmt_countdown(_mins_to(cur_min, 14, 0)),
            liquidity_tip="Оптимальная ликвидность дня — минимальные спреды и самые чистые сигналы.",
        )
    if cur_min < 14 * 60 + 5:
        return MoexSessionClock(
            now_msk_str=now_str,
            is_weekend=False,
            tqbr_status="Основная сессия",
            forts_status="Дневной клиринг (пауза 5 мин)",
            next_event_title="Возобновление FORTS (14:05 МСК)",
            countdown_str=_fmt_countdown(_mins_to(cur_min, 14, 5)),
            liquidity_tip="На FORTS пауза: после 14:05 возможен всплеск отложенных заявок.",
        )
    if cur_min < 18 * 60 + 40:
        return MoexSessionClock(
            now_msk_str=now_str,
            is_weekend=False,
            tqbr_status="Основная сессия (высокая ликвидность)",
            forts_status="Основная сессия",
            next_event_title="Аукцион закрытия TQBR (18:40 МСК)",
            countdown_str=_fmt_countdown(_mins_to(cur_min, 18, 40)),
            liquidity_tip="Вторая активная фаза дня (Европа/США) — следите за /vol и пробоями PDH/PDL.",
        )
    if cur_min < 18 * 60 + 50:
        return MoexSessionClock(
            now_msk_str=now_str,
            is_weekend=False,
            tqbr_status="Аукцион закрытия",
            forts_status="Основная сессия",
            next_event_title="Вечерний клиринг FORTS (18:50 МСК)",
            countdown_str=_fmt_countdown(_mins_to(cur_min, 18, 50)),
            liquidity_tip="Крупное ребалансирование на закрытии TQBR — не оставляйте короткие стопы вплотную.",
        )
    if cur_min < 19 * 60 + 5:
        return MoexSessionClock(
            now_msk_str=now_str,
            is_weekend=False,
            tqbr_status="Переход к вечерней сессии",
            forts_status="Вечерний клиринг (пауза 15 мин)",
            next_event_title="Открытие вечерней сессии (19:05 МСК)",
            countdown_str=_fmt_countdown(_mins_to(cur_min, 19, 5)),
            liquidity_tip="Итоги дня выходят в /recap (18:55 МСК); на открытии вечерки возможен гэп.",
        )
    if cur_min < 23 * 60 + 50:
        return MoexSessionClock(
            now_msk_str=now_str,
            is_weekend=False,
            tqbr_status="Вечерняя сессия (пониженная ликвидность)",
            forts_status="Вечерняя сессия",
            next_event_title="Закрытие вечерней сессии (23:50 МСК)",
            countdown_str=_fmt_countdown(_mins_to(cur_min, 23, 50)),
            liquidity_tip="Ликвидность ниже дневной: проверяйте спред и избегайте рыночных ордеров.",
        )

    next_title, countdown_str = _next_trading_open(cur_date, cur_min)
    return MoexSessionClock(
        now_msk_str=now_str,
        is_weekend=False,
        tqbr_status="Ночной перерыв",
        forts_status="Ночной перерыв",
        next_event_title=next_title,
        countdown_str=countdown_str,
        liquidity_tip="Сессия завершена — отличный момент разобрать журнал (/journal).",
    )


def format_moex_session_html(clock: MoexSessionClock) -> str:
    return (
        f"<b>🕒 Расписание MOEX / FORTS</b>\n"
        f"<code>{html.escape(clock.now_msk_str)}</code>\n\n"
        f"• <b>Акции (TQBR):</b> {html.escape(clock.tqbr_status)}\n"
        f"• <b>Фьючерсы (FORTS):</b> {html.escape(clock.forts_status)}\n"
        f"• <b>Далее:</b> {html.escape(clock.next_event_title)}\n"
        f"• <b>До события:</b> <code>{html.escape(clock.countdown_str)}</code>\n\n"
        f"<i>{html.escape(clock.liquidity_tip)}</i>"
    )
