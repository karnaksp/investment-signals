"""Internet news search adapter implementing InternetNewsSearchPort."""

from __future__ import annotations

import contextlib
import logging
import re
import urllib.parse
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from tinvest_signal_engine.adapters.llm_http import create_llm_http_client
from tinvest_signal_engine.adapters.xml_safety import parse_safe_xml_root
from tinvest_signal_engine.application.trader_copilot import InternetNewsSearchPort
from tinvest_signal_engine.domain.trader_copilot import InternetNewsItem

if TYPE_CHECKING:
    import httpx

logger = logging.getLogger(__name__)
_MSK = ZoneInfo("Europe/Moscow")
DEFAULT_NEWS_MAX_AGE_HOURS = 72.0
_MAX_FUTURE_SKEW = timedelta(minutes=15)


def _parse_fresh_pub_date(
    pub_raw: str,
    *,
    now: datetime,
    max_age_hours: float,
) -> datetime | None:
    """Parse RFC-2822/ISO-8601 pubDate and return UTC datetime only if verified fresh."""
    raw = (pub_raw or "").strip()
    if not raw:
        return None
    parsed: datetime | None = None
    try:
        parsed = parsedate_to_datetime(raw)
    except (TypeError, ValueError):
        try:
            parsed = datetime.fromisoformat(raw)
        except ValueError:
            return None
    dt_utc = parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
    ref_utc = now.replace(tzinfo=UTC) if now.tzinfo is None else now.astimezone(UTC)
    if dt_utc > ref_utc + _MAX_FUTURE_SKEW:
        return None
    age_seconds = (ref_utc - dt_utc).total_seconds()
    if age_seconds > max_age_hours * 3600.0:
        return None
    return dt_utc


class GoogleNewsRssSearchAdapter(InternetNewsSearchPort):
    """Searches real-time internet financial news using Google News RSS and fallback feeds."""

    def __init__(
        self,
        *,
        timeout_seconds: float = 6.0,
        max_age_hours: float = DEFAULT_NEWS_MAX_AGE_HOURS,
        client: httpx.Client | None = None,
    ) -> None:
        self._timeout = timeout_seconds
        self._max_age_hours = float(max_age_hours)
        self._client = client or create_llm_http_client(
            timeout_seconds=timeout_seconds, follow_redirects=True,
        )

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._client.close()

    def search_news(
        self, query: str, *, limit: int = 6
    ) -> tuple[InternetNewsItem, ...]:
        clean_q = query.strip()
        if not clean_q:
            return ()

        effective_q = clean_q if "when:" in clean_q.lower() else f"{clean_q} when:3d"
        encoded_q = urllib.parse.quote_plus(effective_q)
        url = f"https://news.google.com/rss/search?q={encoded_q}&hl=ru&gl=RU&ceid=RU:ru"

        try:
            resp = self._client.get(url)
            if resp.status_code == 200:
                items = self._parse_rss_items(resp.content, limit=limit)
                if items:
                    return items
        except Exception as ex:
            logger.warning("Google News RSS search failed for query '%s': %s", clean_q, ex)

        # Fallback to general RBC RSS if query search failed or had no fresh hits
        return self._fetch_rbc_fallback(clean_q, limit=limit)

    def _parse_rss_items(
        self,
        content: bytes,
        *,
        limit: int = 6,
        now: datetime | None = None,
    ) -> tuple[InternetNewsItem, ...]:
        try:
            root = parse_safe_xml_root(content)
        except Exception:
            return ()

        ref_now = now or datetime.now(tz=UTC)
        results: list[tuple[datetime, InternetNewsItem]] = []
        for item in root.findall(".//item"):
            title = (item.findtext("title") or "").strip()
            link = (item.findtext("link") or "").strip()
            pub_date = (item.findtext("pubDate") or "").strip()
            desc = (item.findtext("description") or "").strip()

            if not title:
                continue

            pub_dt = _parse_fresh_pub_date(
                pub_date,
                now=ref_now,
                max_age_hours=self._max_age_hours,
            )
            if pub_dt is None:
                continue

            # Strip trailing source name from Google News title (e.g. "Заголовок - РБК")
            source = ""
            if " - " in title:
                parts = title.rsplit(" - ", 1)
                title = parts[0].strip()
                source = parts[1].strip()

            # Clean HTML tags from description if any
            clean_desc = re.sub(r"<[^>]+>", " ", desc).strip()
            clean_desc = " ".join(clean_desc.split())[:200]

            # Reject non-financial noise, cybercrime, and sensational spam
            combined_text = f"{title} {clean_desc}".lower()
            if any(
                spam_kw in combined_text
                for spam_kw in (
                    "мошенник",
                    "хакер",
                    "взлом",
                    "аферист",
                    "краж",
                    "криминал",
                    "убийств",
                    "порно",
                    "гороскоп",
                    "дтп",
                    "дипфейк",
                    "deepfake",
                )
            ):
                continue

            results.append(
                (
                    pub_dt,
                    InternetNewsItem(
                        title=title,
                        source=source,
                        summary=clean_desc,
                        url=link,
                        published_at=pub_dt.astimezone(_MSK).strftime("%d.%m.%Y %H:%M МСК"),
                    ),
                )
            )

        results.sort(key=lambda pair: pair[0], reverse=True)
        return tuple(item for _, item in results[:limit])

    def _fetch_rbc_fallback(
        self,
        query: str,
        *,
        limit: int = 6,
        now: datetime | None = None,
    ) -> tuple[InternetNewsItem, ...]:
        try:
            resp = self._client.get("https://rssexport.rbc.ru/rbcnews/news/30/full.rss")
            if resp.status_code != 200:
                return ()
            root = parse_safe_xml_root(resp.content)
            ref_now = now or datetime.now(tz=UTC)
            results: list[tuple[datetime, InternetNewsItem]] = []
            keywords = [w.lower() for w in query.split() if len(w) > 2]
            for item in root.findall(".//item"):
                title = (item.findtext("title") or "").strip()
                desc = (item.findtext("description") or "").strip()
                link = (item.findtext("link") or "").strip()
                pub_date = (item.findtext("pubDate") or "").strip()
                pub_dt = _parse_fresh_pub_date(
                    pub_date,
                    now=ref_now,
                    max_age_hours=self._max_age_hours,
                )
                if pub_dt is None:
                    continue
                text = f"{title} {desc}".lower()
                if any(kw in text for kw in keywords) or not keywords:
                    results.append(
                        (
                            pub_dt,
                            InternetNewsItem(
                                title=title,
                                source="РБК",
                                summary=desc[:200],
                                url=link,
                                published_at=pub_dt.astimezone(_MSK).strftime("%d.%m.%Y %H:%M МСК"),
                            ),
                        )
                    )
            results.sort(key=lambda pair: pair[0], reverse=True)
            return tuple(item for _, item in results[:limit])
        except Exception:
            return ()
