"""Pure domain NYSE/NASDAQ trading calendar and US quote freshness guards."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

NY_TZ = ZoneInfo("America/New_York")

US_PREMARKET_OPEN_MINUTES_ET = 4 * 60
US_REGULAR_OPEN_MINUTES_ET = 9 * 60 + 30
US_REGULAR_CLOSE_MINUTES_ET = 16 * 60
US_EARLY_REGULAR_CLOSE_MINUTES_ET = 13 * 60
US_EXTENDED_CLOSE_MINUTES_ET = 20 * 60
US_EARLY_EXTENDED_CLOSE_MINUTES_ET = 17 * 60

DEFAULT_MAX_CAPTURE_AGE_SECONDS = 600.0
DEFAULT_MAX_PREMARKET_SESSION_AGE_SECONDS = 6 * 3600.0
_MAX_FUTURE_SKEW_SECONDS = 300.0


def _ensure_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def _to_ny(value: date | datetime) -> datetime | date:
    if isinstance(value, datetime):
        return _ensure_utc(value).astimezone(NY_TZ)
    return value


def _to_ny_date(value: date | datetime) -> date:
    converted = _to_ny(value)
    return converted.date() if isinstance(converted, datetime) else converted


def _nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    first = date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return date(year, month, 1 + offset + 7 * (n - 1))


def _last_weekday(year: int, month: int, weekday: int) -> date:
    next_month = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
    last_day = next_month - timedelta(days=1)
    offset = (last_day.weekday() - weekday) % 7
    return last_day - timedelta(days=offset)


def _observed_date(holiday: date, *, close_friday_if_saturday: bool = True) -> date | None:
    if holiday.weekday() == 5:
        return holiday - timedelta(days=1) if close_friday_if_saturday else None
    if holiday.weekday() == 6:
        return holiday + timedelta(days=1)
    return holiday


def _easter_sunday(year: int) -> date:
    """Gregorian Easter Sunday (Meeus/Jones/Butcher algorithm)."""
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    ell = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * ell) // 451
    month = (h + ell - 7 * m + 114) // 31
    day = ((h + ell - 7 * m + 114) % 31) + 1
    return date(year, month, day)


def us_market_holidays(year: int) -> frozenset[date]:
    """Return official NYSE/NASDAQ full-day holiday closures for ``year``."""
    holidays: set[date] = set()
    # NYSE Rule 7.2: Saturday New Year's Day is NOT observed on prior Friday Dec 31.
    nyd = _observed_date(date(year, 1, 1), close_friday_if_saturday=False)
    if nyd is not None:
        holidays.add(nyd)
    holidays.add(_nth_weekday(year, 1, 0, 3))  # Martin Luther King Jr. Day
    holidays.add(_nth_weekday(year, 2, 0, 3))  # Washington's Birthday
    holidays.add(_easter_sunday(year) - timedelta(days=2))  # Good Friday
    holidays.add(_last_weekday(year, 5, 0))  # Memorial Day
    if year >= 2022:
        juneteenth = _observed_date(date(year, 6, 19))
        if juneteenth is not None:
            holidays.add(juneteenth)
    indep = _observed_date(date(year, 7, 4))
    if indep is not None:
        holidays.add(indep)
    holidays.add(_nth_weekday(year, 9, 0, 1))  # Labor Day
    holidays.add(_nth_weekday(year, 11, 3, 4))  # Thanksgiving Day
    xmas = _observed_date(date(year, 12, 25))
    if xmas is not None:
        holidays.add(xmas)
    return frozenset(holidays)


def us_market_early_closes(year: int) -> frozenset[date]:
    """Return official NYSE/NASDAQ 13:00 ET early-close dates for ``year``."""
    holidays = us_market_holidays(year)
    early: set[date] = set()
    # Day after Thanksgiving (Black Friday)
    black_friday = _nth_weekday(year, 11, 3, 4) + timedelta(days=1)
    if black_friday.weekday() < 5 and black_friday not in holidays:
        early.add(black_friday)
    # Day before Independence Day (July 3 when Mon-Thu and not a full holiday)
    july_3 = date(year, 7, 3)
    if july_3.weekday() <= 3 and july_3 not in holidays:
        early.add(july_3)
    # Christmas Eve (Dec 24 when Mon-Thu and not Christmas observed)
    xmas_eve = date(year, 12, 24)
    if xmas_eve.weekday() <= 3 and xmas_eve not in holidays:
        early.add(xmas_eve)
    return frozenset(early)


def is_us_market_holiday(value: date | datetime) -> bool:
    """Return True if ``value`` (converted to ET when datetime) is a full NYSE/NASDAQ holiday."""
    day = _to_ny_date(value)
    return day in us_market_holidays(day.year)


def is_us_market_early_close(value: date | datetime) -> bool:
    """Return True if ``value`` (ET) is an official 13:00 ET early-close session."""
    day = _to_ny_date(value)
    return day in us_market_early_closes(day.year)


def is_us_market_trading_day(value: date | datetime) -> bool:
    """Return True if NYSE/NASDAQ is open on ``value`` (ET weekday and not a holiday)."""
    day = _to_ny_date(value)
    return day.weekday() < 5 and day not in us_market_holidays(day.year)


def us_regular_close_minutes_et(value: date | datetime) -> int | None:
    """Return regular session close in minutes since midnight ET, or None when closed."""
    day = _to_ny_date(value)
    if not is_us_market_trading_day(day):
        return None
    if day in us_market_early_closes(day.year):
        return US_EARLY_REGULAR_CLOSE_MINUTES_ET
    return US_REGULAR_CLOSE_MINUTES_ET


def us_extended_close_minutes_et(value: date | datetime) -> int | None:
    """Return post-market close in minutes since midnight ET, or None when closed."""
    day = _to_ny_date(value)
    if not is_us_market_trading_day(day):
        return None
    if day in us_market_early_closes(day.year):
        return US_EARLY_EXTENDED_CLOSE_MINUTES_ET
    return US_EXTENDED_CLOSE_MINUTES_ET


def is_us_premarket_session_open(now_utc: datetime) -> bool:
    """Return True during active NYSE/NASDAQ premarket (04:00–09:30 ET on a trading day)."""
    ny = _ensure_utc(now_utc).astimezone(NY_TZ)
    if not is_us_market_trading_day(ny.date()):
        return False
    hm = ny.hour * 60 + ny.minute
    return US_PREMARKET_OPEN_MINUTES_ET <= hm < US_REGULAR_OPEN_MINUTES_ET


def is_us_extended_session_open(now_utc: datetime) -> bool:
    """Return True while NYSE/NASDAQ pre, regular, or post-market session is open."""
    ny = _ensure_utc(now_utc).astimezone(NY_TZ)
    ext_close = us_extended_close_minutes_et(ny.date())
    if ext_close is None:
        return False
    hm = ny.hour * 60 + ny.minute
    return US_PREMARKET_OPEN_MINUTES_ET <= hm < ext_close


def parse_iso_utc(raw: str | None) -> datetime | None:
    """Parse an ISO-8601 timestamp string into a UTC-aware datetime, or None."""
    text = (raw or "").strip()
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return _ensure_utc(dt)


def is_premarket_older_than_regular(quote: Any) -> bool:
    """Return True when both timestamps exist and premarket_time <= regular_time."""
    pm_dt = parse_iso_utc(getattr(quote, "premarket_time", ""))
    reg_dt = parse_iso_utc(getattr(quote, "regular_time", ""))
    if pm_dt is None or reg_dt is None:
        return False
    return pm_dt <= reg_dt


def is_quote_captured_fresh(
    quote: Any,
    now_utc: datetime,
    *,
    max_capture_age_seconds: float = DEFAULT_MAX_CAPTURE_AGE_SECONDS,
) -> bool:
    """Check ``captured_at`` age when present (rejects stale cached quotes)."""
    cap_dt = parse_iso_utc(getattr(quote, "captured_at", ""))
    if cap_dt is None:
        return True
    age = (_ensure_utc(now_utc) - cap_dt).total_seconds()
    return -_MAX_FUTURE_SKEW_SECONDS <= age <= max_capture_age_seconds


def is_us_premarket_quote_fresh(
    quote: Any,
    now_utc: datetime,
    *,
    max_premarket_age_seconds: float = DEFAULT_MAX_PREMARKET_SESSION_AGE_SECONDS,
    max_capture_age_seconds: float = DEFAULT_MAX_CAPTURE_AGE_SECONDS,
) -> bool:
    """Verify a US equity quote has a live, same-day premarket timestamp and non-stale poll.

    TradingView's ``premarket_time`` marks the start of the active premarket session
    (04:00 ET) and lingers across weekends, holidays, and regular/post sessions until
    the next trading day's premarket opens. Requiring:
    1) ``now_utc`` is on a NYSE/NASDAQ trading day,
    2) ``premarket_time`` exists and falls on ``now_ny.date()`` within ``max_premarket_age_seconds``,
    3) ``premarket_time`` is strictly newer than ``regular_time`` and ``postmarket_time`` when present,
    4) ``premarket_volume > 0`` when present, and
    5) ``captured_at`` (when present) is within ``max_capture_age_seconds``
    prevents stale D-1 premarket prices from triggering signals.
    """
    ref_utc = _ensure_utc(now_utc)
    now_ny = ref_utc.astimezone(NY_TZ)
    if not is_us_market_trading_day(now_ny.date()):
        return False
    pm_px = getattr(quote, "premarket_price", None)
    off_close = getattr(quote, "official_close", None)
    if not pm_px or pm_px <= 0 or not off_close or off_close <= 0:
        return False
    pm_dt = parse_iso_utc(getattr(quote, "premarket_time", ""))
    if pm_dt is None:
        return False
    if pm_dt.astimezone(NY_TZ).date() != now_ny.date():
        return False
    age = (ref_utc - pm_dt).total_seconds()
    if age < -_MAX_FUTURE_SKEW_SECONDS or age > max_premarket_age_seconds:
        return False
    reg_dt = parse_iso_utc(getattr(quote, "regular_time", ""))
    if reg_dt is not None and pm_dt <= reg_dt:
        return False
    post_dt = parse_iso_utc(getattr(quote, "postmarket_time", ""))
    if post_dt is not None and pm_dt <= post_dt:
        return False
    pm_vol = getattr(quote, "premarket_volume", None)
    if pm_vol is not None and pm_vol <= 0:
        return False
    return is_quote_captured_fresh(quote, ref_utc, max_capture_age_seconds=max_capture_age_seconds)


def is_us_session_quote_fresh(
    quote: Any,
    now_utc: datetime,
    *,
    max_capture_age_seconds: float = DEFAULT_MAX_CAPTURE_AGE_SECONDS,
) -> bool:
    """Verify a US equity quote is from today's NY trading session and not stale-cached."""
    ref_utc = _ensure_utc(now_utc)
    now_ny = ref_utc.astimezone(NY_TZ)
    if not is_us_market_trading_day(now_ny.date()):
        return False
    if not is_quote_captured_fresh(quote, ref_utc, max_capture_age_seconds=max_capture_age_seconds):
        return False
    timestamps = [
        dt
        for dt in (
            parse_iso_utc(getattr(quote, "postmarket_time", "")),
            parse_iso_utc(getattr(quote, "regular_time", "")),
            parse_iso_utc(getattr(quote, "premarket_time", "")),
        )
        if dt is not None
    ]
    if not timestamps:
        return True
    newest = max(timestamps)
    return newest.astimezone(NY_TZ).date() == now_ny.date()
