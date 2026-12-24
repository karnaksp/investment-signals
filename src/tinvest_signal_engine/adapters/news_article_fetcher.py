"""SSRF-safe allowlisted article lead fetcher for selected breaking-news alerts."""

from __future__ import annotations

import contextlib
import html
import logging
import os
import re
import ssl
from typing import TYPE_CHECKING
from urllib.parse import urlparse

import httpx

from tinvest_signal_engine.domain.news_intelligence import is_safe_http_url

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

_ALLOWED_DIRECT_DOMAINS: frozenset[str] = frozenset(
    {
        "tass.ru",
        "interfax.ru",
        "1prime.ru",
        "rbc.ru",
        "ria.ru",
        "kommersant.ru",
        "vedomosti.ru",
        "cbr.ru",
        "moex.com",
        "finam.ru",
        "smart-lab.ru",
        "frankmedia.ru",
        "tbank.ru",
    }
)
_ALLOWED_PROXY_DOMAINS: frozenset[str] = frozenset(
    {
        "federalreserve.gov",
        "cnbc.com",
        "oilprice.com",
        "naturalgasintel.com",
        "investing.com",
        "ru.investing.com",
        "forklog.com",
        "cointelegraph.com",
        "cryptoslate.com",
        "decrypt.co",
        "finance.yahoo.com",
        "goldseek.com",
        "silverseek.com",
    }
)
_ALL_ALLOWED_DOMAINS: frozenset[str] = _ALLOWED_DIRECT_DOMAINS | _ALLOWED_PROXY_DOMAINS

_STRIP_BLOCKS_RE = re.compile(
    r"<(script|style|noscript|svg|header|footer|nav|aside)\b[^>]*>.*?</\1>",
    flags=re.IGNORECASE | re.DOTALL,
)
_ARTICLE_RE = re.compile(r"<article\b[^>]*>(.*?)</article>", flags=re.IGNORECASE | re.DOTALL)
_PARAGRAPH_RE = re.compile(r"<p\b[^>]*>(.*?)</p>", flags=re.IGNORECASE | re.DOTALL)
_TAG_RE = re.compile(r"<[^>]+>")
_META_DESC_RE = re.compile(
    r'<meta\b[^>]+(?:property=["\']og:description["\']|name=["\']description["\'])[^>]+content=["\']([^"\']+)["\']',
    flags=re.IGNORECASE,
)
_META_DESC_REV_RE = re.compile(
    r'<meta\b[^>]+content=["\']([^"\']+)["\'][^>]+(?:property=["\']og:description["\']|name=["\']description["\'])',
    flags=re.IGNORECASE,
)


def _normalize_allowed_host(url: str) -> str | None:
    """Return normalized allowlisted hostname, or None if URL/host is not permitted."""
    if not is_safe_http_url(url):
        return None
    try:
        parsed = urlparse(url.strip())
    except ValueError:
        return None
    host = (parsed.hostname or "").lower().strip(".").removeprefix("www.")
    if not host or host not in _ALL_ALLOWED_DOMAINS:
        return None
    return host


def extract_article_lead_text(raw_html: str, *, max_chars: int = 1200) -> str:
    """Extract clean Russian/English lead paragraphs from an HTML news page."""
    if not raw_html:
        return ""
    cleaned = _STRIP_BLOCKS_RE.sub(" ", raw_html)
    article_match = _ARTICLE_RE.search(cleaned)
    scope = article_match.group(1) if article_match else cleaned

    paragraphs: list[str] = []
    total_len = 0
    for match in _PARAGRAPH_RE.finditer(scope):
        text = html.unescape(_TAG_RE.sub(" ", match.group(1)))
        norm = " ".join(text.split()).strip()
        if len(norm) < 40:
            continue
        paragraphs.append(norm)
        total_len += len(norm)
        if total_len >= max_chars or len(paragraphs) >= 6:
            break

    if paragraphs:
        return " ".join(paragraphs)[:max_chars].strip()

    meta_m = _META_DESC_RE.search(raw_html) or _META_DESC_REV_RE.search(raw_html)
    if meta_m:
        return " ".join(html.unescape(meta_m.group(1)).split()).strip()[:max_chars]
    return ""


def fetch_breaking_news_article_texts(
    source_urls: Sequence[tuple[str, str]],
    *,
    timeout_seconds: float = 3.5,
    max_sources: int = 2,
    max_chars: int = 1200,
    client: httpx.Client | None = None,
) -> dict[str, str]:
    """Safely fetch short article leads for allowlisted breaking-news URLs (fail-open)."""
    if not source_urls or max_sources <= 0:
        return {}

    headers = {"User-Agent": "Mozilla/5.0"}
    timeout = httpx.Timeout(timeout_seconds, connect=min(timeout_seconds, 2.5))
    direct_client: httpx.Client | None = None
    proxy_client: httpx.Client | None = None
    results: dict[str, str] = {}

    try:
        for raw_src, raw_url in source_urls:
            if len(results) >= max_sources:
                break
            src = str(raw_src or "").strip()
            url = str(raw_url or "").strip()
            host = _normalize_allowed_host(url)
            if not src or not host:
                continue

            if client is not None:
                active_client = client
            elif host in _ALLOWED_PROXY_DOMAINS:
                if proxy_client is None:
                    resolved_proxy = (
                        os.getenv("HTTPS_PROXY") or os.getenv("GEMINI_HTTPS_PROXY") or ""
                    ).strip()
                    if resolved_proxy:
                        proxy_client = httpx.Client(
                            timeout=timeout,
                            headers=headers,
                            follow_redirects=False,
                            proxy=resolved_proxy,
                        )
                    else:
                        if direct_client is None:
                            direct_client = httpx.Client(
                                timeout=timeout,
                                headers=headers,
                                follow_redirects=False,
                                trust_env=False,
                                verify=ssl.create_default_context(),
                            )
                        proxy_client = direct_client
                active_client = proxy_client
            else:
                if direct_client is None:
                    direct_client = httpx.Client(
                        timeout=timeout,
                        headers=headers,
                        follow_redirects=False,
                        trust_env=False,
                        verify=ssl.create_default_context(),
                    )
                active_client = direct_client

            try:
                resp = active_client.get(url)
                if resp.status_code != 200:
                    continue
                content_type = str(resp.headers.get("content-type") or "").lower()
                if content_type and "html" not in content_type and "text" not in content_type:
                    continue
                lead = extract_article_lead_text(resp.text, max_chars=max_chars)
                if lead:
                    results[src] = lead
            except Exception as exc:
                logger.debug("Article lead fetch skipped for %s (%s): %s", src, host, type(exc).__name__)
    finally:
        if client is None:
            if direct_client is not None:
                with contextlib.suppress(Exception):
                    direct_client.close()
            if proxy_client is not None and proxy_client is not direct_client:
                with contextlib.suppress(Exception):
                    proxy_client.close()

    return results
