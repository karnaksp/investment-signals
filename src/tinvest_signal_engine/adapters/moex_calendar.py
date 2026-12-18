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
    CalendarEvent,
)

logger = logging.getLogger(__name__)
_MSK = ZoneInfo("Europe/Moscow")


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
        self._cached_events: tuple[CalendarEvent, ...] = ()

    def close(self) -> None:
        try:
            self._client.close()
        except Exception:
            pass

    def fetch_events(self, *, at: datetime) -> tuple[CalendarEvent, ...]:
        now_mono = time.monotonic()
        if self._cached_events and (now_mono - self._cached_at) < self._cache_ttl:
            return self._cached_events

        today = at.astimezone(_MSK).date()
        horizon_end = today + timedelta(days=7)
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

        # 2. Weekly Rosstat inflation (Wednesdays 19:00 MSK)
        for offset in range(0, 8):
            d = today + timedelta(days=offset)
            if d.weekday() == 2:
                events.append(
                    CalendarEvent(
                        event_date=d.isoformat(),
                        time_msk="19:00",
                        category="ROSSTAT",
                        title_ru="Недельная инфляция (Росстат)",
                        importance="HIGH",
                    )
                )
            if d.day == 28 and d.weekday() < 5:
                events.append(
                    CalendarEvent(
                        event_date=d.isoformat(),
                        time_msk="",
                        category="TAX",
                        title_ru="Пик налогового периода (продажи валюты экспортёрами)",
                        importance="MEDIUM",
                    )
                )
            if d.month in {3, 6, 9, 12} and d.weekday() == 3 and 15 <= d.day <= 21:
                events.append(
                    CalendarEvent(
                        event_date=d.isoformat(),
                        time_msk="14:00",
                        category="EXPIRATION",
                        title_ru="Квартальная экспирация фьючерсов FORTS (Si, Eu, RI, MX, акции)",
                        importance="HIGH",
                    )
                )

        # 3. Live MOEX ISS dividends (best-effort, graceful fallback)
        events.extend(self._fetch_moex_dividends(today, horizon_end))

        # 4. Sort chronologically
        events.sort(key=lambda e: (e.event_date, e.time_msk or "99:99", e.title_ru))
        self._cached_events = tuple(events)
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
            except Exception as exc:
                logger.debug("MOEX dividend fetch skipped for %s: %s", ticker, exc)
                break  # Avoid stalling on unreachable endpoint
        return found
