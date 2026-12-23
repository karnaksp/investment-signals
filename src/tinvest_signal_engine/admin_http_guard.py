"""Ограничение частоты и allowlist IP для путей ``/admin/api/*``."""

from __future__ import annotations

import ipaddress
import os
import time
from collections import defaultdict, deque

_MAX_RATE_LIMIT_KEYS = 4096


def _is_trusted_proxy_ip(ip_str: str) -> bool:
    if not ip_str:
        return False
    raw_env = (os.getenv("ADMIN_API_TRUSTED_PROXIES") or "").strip()
    if raw_env:
        allowed = {part.strip() for part in raw_env.split(",") if part.strip()}
        return ip_str in allowed
    try:
        parsed = ipaddress.ip_address(ip_str)
    except ValueError:
        return False
    return parsed.is_loopback or parsed.is_private


def admin_client_ip(request) -> str:
    direct_ip = (request.client.host or "").strip() if request.client else ""
    forwarded = (request.headers.get("x-forwarded-for") or "").strip()
    if forwarded and _is_trusted_proxy_ip(direct_ip):
        hops = [h.strip() for h in forwarded.split(",") if h.strip()]
        if hops:
            # Return the rightmost hop that is not itself a trusted proxy.
            for hop in reversed(hops):
                if not _is_trusted_proxy_ip(hop):
                    return hop
            return hops[0]
    return direct_ip


class AdminApiRateLimiter:
    """Скользящее окно ~60 с: не более ``max_per_minute`` запросов на ключ."""

    def __init__(self, max_per_minute: int) -> None:
        self._max = max(0, max_per_minute)
        self._hits: dict[str, deque[float]] = defaultdict(deque)

    def _evict_stale(self, now: float) -> None:
        stale_keys = [
            k for k, dq in self._hits.items() if not dq or now - dq[-1] > 60.0
        ]
        for k in stale_keys:
            self._hits.pop(k, None)
        while len(self._hits) >= _MAX_RATE_LIMIT_KEYS:
            oldest_key = next(iter(self._hits))
            self._hits.pop(oldest_key, None)

    def allow(self, key: str) -> bool:
        if self._max <= 0:
            return True
        now = time.monotonic()
        if key not in self._hits and len(self._hits) >= _MAX_RATE_LIMIT_KEYS:
            self._evict_stale(now)
        dq = self._hits[key]
        while dq and now - dq[0] > 60.0:
            dq.popleft()
        if len(dq) >= self._max:
            return False
        dq.append(now)
        return True
