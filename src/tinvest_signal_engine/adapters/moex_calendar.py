"""Russian market calendar adapter (deterministic CBR/Rosstat/tax + MOEX ISS)."""

from __future__ import annotations

import logging
import time
from datetime import date, datetime, timedelta
from typing import Sequence
from zoneinfo import ZoneInfo

import httpx

from tinvest_signal_engine.application.market_regime import MoexCalendarProviderPort
from tinvest_signal_engine.domain.market_regime import (
    CBR_KEY_RATE_DATES,
    MOEX_HOLIDAY_DATES,
    CalendarEvent,
)

logger = logging.getLogger(__name__)
_MSK = ZoneInfo("Europe/Moscow")


def _month_tax_peak_date(year: int, month: int) -> date:
    """Return Russian Tax Code Art. 6.1 monthly tax peak (28th, shifted past weekends/holidays)."""
    dt = date(year, month, 28)
    while dt.weekday() >= 5 or dt in MOEX_HOLIDAY_DATES:
        dt += timedelta(days=1)
    return dt


def _first_business_day(year: int, month: int) -> date:
    """Return the first non-weekend, non-holiday weekday of the given month."""
    dt = date(year, month, 1)
    while dt.weekday() >= 5 or dt in MOEX_HOLIDAY_DATES:
        dt += timedelta(days=1)
    return dt


def _quarterly_forts_expiration_date(year: int, month: int) -> date | None:
    """Return 3rd Thursday of Mar/Jun/Sep/Dec, shifted past weekends/MOEX holidays."""
    if month not in {3, 6, 9, 12}:
        return None
    for day in range(15, 22):
        dt = date(year, month, day)
        if dt.weekday() == 3:
            while dt.weekday() >= 5 or dt in MOEX_HOLIDAY_DATES:
                dt += timedelta(days=1)
            return dt
    return None


class MoexCalendarAdapter(MoexCalendarProviderPort):
    """Combines official Russian schedule rules with live MOEX ISS expirations/dividends."""

    def __init__(
        self,
        *,
        tracked_tickers: Sequence[str] = (),
        cache_ttl_seconds: float = 21_600.0,
        timeout_seconds: float = 2.0,
        client: httpx.Client | None = None,
    ) -> None:
        self._tickers = tuple(t.upper().strip() for t in tracked_tickers if t.strip())
        self._cache_ttl = cache_ttl_seconds
        self._client = client or httpx.Client(timeout=timeout_seconds, follow_redirects=True)
        self._cached_at: float = 0.0
        self._cached_day: date | None = None
        self._cached_events: tuple[CalendarEvent, ...] = ()

    def close(self) -> None:
        try:
            self._client.close()
        except Exception:
            pass

    def fetch_events(self, *, at: datetime) -> tuple[CalendarEvent, ...]:
        now_mono = time.monotonic()
        today = at.astimezone(_MSK).date()
        if (
            self._cached_events
            and self._cached_day == today
            and (now_mono - self._cached_at) < self._cache_ttl
        ):
            return self._cached_events

        horizon_end = today + timedelta(days=14)
        events: list[CalendarEvent] = []

        # 1. Deterministic CBR key rate meetings
        for d in sorted(CBR_KEY_RATE_DATES):
            if today <= d <= horizon_end:
                events.append(
                    CalendarEvent(
                        event_date=d.isoformat(),
                        time_msk="13:30",
                        category="CBR",
                        title_ru="Заседание ЦБ РФ по ключевой ставке",
                        importance="HIGH",
                    )
                )

        # 1b. Official MOEX public holidays
        for d, title_ru in sorted(MOEX_HOLIDAY_DATES.items()):
            if today <= d <= horizon_end:
                events.append(
                    CalendarEvent(
                        event_date=d.isoformat(),
                        time_msk="",
                        category="HOLIDAY",
                        title_ru=title_ru,
                        importance="HIGH",
                    )
                )

        # 2. Recurring 14-day Russian macro & FORTS schedule
        for offset in range(0, 15):
            d = today + timedelta(days=offset)
            if d.weekday() == 2 and d not in MOEX_HOLIDAY_DATES:
                events.append(
                    CalendarEvent(
                        event_date=d.isoformat(),
                        time_msk="12:00",
                        category="MACRO",
                        title_ru="Аукционы ОФЗ Минфина РФ",
                        importance="MEDIUM",
                    )
                )
                events.append(
                    CalendarEvent(
                        event_date=d.isoformat(),
                        time_msk="19:00",
                        category="ROSSTAT",
                        title_ru="Недельная инфляция (Росстат)",
                        importance="HIGH",
                    )
                )

        # Weekend-safe monthly tax peak, Brent & quarterly FORTS expirations for months in horizon
        seen_months: set[tuple[int, int]] = set()
        for offset in range(0, 15):
            d = today + timedelta(days=offset)
            ym = (d.year, d.month)
            if ym in seen_months:
                continue
            seen_months.add(ym)
            tax_day = _month_tax_peak_date(d.year, d.month)
            if today <= tax_day <= horizon_end:
                events.append(
                    CalendarEvent(
                        event_date=tax_day.isoformat(),
                        time_msk="",
                        category="TAX",
                        title_ru="Пик налогового периода (продажи валюты экспортёрами)",
                        importance="MEDIUM",
                    )
                )
            exp_brent = _first_business_day(d.year, d.month)
            if today <= exp_brent <= horizon_end:
                events.append(
                    CalendarEvent(
                        event_date=exp_brent.isoformat(),
                        time_msk="18:45",
                        category="EXPIRATION",
                        title_ru="Экспирация месячного фьючерса Brent (BR / BM)",
                        importance="MEDIUM",
                    )
                )
            exp_q = _quarterly_forts_expiration_date(d.year, d.month)
            if exp_q is not None and today <= exp_q <= horizon_end:
                events.append(
                    CalendarEvent(
                        event_date=exp_q.isoformat(),
                        time_msk="14:00",
                        category="EXPIRATION",
                        title_ru="Квартальная экспирация фьючерсов FORTS (Si, Eu, RI, MX, акции)",
                        importance="HIGH",
                    )
                )

        # 3. Live MOEX ISS dividends (best-effort, graceful fallback)
        events.extend(self._fetch_moex_dividends(today, horizon_end))

        # 4. Deduplicate & sort chronologically
        deduped: dict[tuple[str, str, str], CalendarEvent] = {}
        for ev in events:
            deduped[(ev.event_date, ev.time_msk, ev.title_ru)] = ev
        sorted_events = sorted(
            deduped.values(),
            key=lambda e: (e.event_date, e.time_msk or "99:99", e.title_ru),
        )
        self._cached_events = tuple(sorted_events)
        self._cached_day = today
        self._cached_at = now_mono
        return self._cached_events

    def _fetch_moex_dividends(
        self, today: date, horizon_end: date
    ) -> list[CalendarEvent]:
        if not self._tickers:
            return []
        found: list[CalendarEvent] = []
        for ticker in self._tickers[:12]:
            try:
                url = (
                    f"https://iss.moex.com/iss/securities/{ticker}/dividends.json"
                    "?iss.meta=off"
                )
                resp = self._client.get(url)
                if resp.status_code != 200:
                    continue
                block = (resp.json().get("dividends") or {})
                cols = block.get("columns") or []
                for row in block.get("data") or []:
                    rec = dict(zip(cols, row))
                    raw_close = rec.get("registryclosedate")
                    if not raw_close:
                        continue
                    try:
                        close_d = date.fromisoformat(str(raw_close)[:10])
                    except ValueError:
                        continue
                    if today <= close_d <= horizon_end:
                        val = rec.get("value")
                        cur = rec.get("currencyid") or "RUB"
                        amount = f" ({val} {cur})" if val is not None else ""
                        found.append(
                            CalendarEvent(
                                event_date=close_d.isoformat(),
                                time_msk="",
                                category="DIVIDEND",
                                title_ru=f"{ticker}: закрытие реестра под дивиденды{amount}",
                                ticker=ticker,
                                importance="HIGH",
                            )
                        )
            except (httpx.ConnectTimeout, httpx.ConnectError) as exc:
                logger.debug("MOEX ISS unreachable (%s); skipping remaining dividend lookups", type(exc).__name__)
                break
            except Exception as exc:
                logger.debug("MOEX dividend fetch skipped for %s: %s", ticker, exc)
                continue
        return found
