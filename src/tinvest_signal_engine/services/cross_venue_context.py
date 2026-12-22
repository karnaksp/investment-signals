"""Shared cross-venue context helpers for shadow evaluator and detector-1."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)


def collect_active_tier1_news_tickers(
    rc: Any,
    tickers: Sequence[str],
    *,
    max_age_hours: int = 12,
) -> frozenset[str]:
    """Return uppercase tickers with recent Tier-1 / HIGH / CRITICAL news in RedisNewsHubStore."""
    if rc is None or not tickers:
        return frozenset()
    active: set[str] = set()
    try:
        hub = RedisNewsHubStore(rc)
        for tk in tickers:
            arts = hub.get_recent_news(tk, max_age_hours=max_age_hours, limit=2)
            if any(
                getattr(a, "importance", "") in {"HIGH", "CRITICAL"}
                or getattr(a, "tier", 9) == 1
                for a in arts
            ):
                active.add(tk.upper())
    except Exception as exc:
        logger.debug("Tier-1 news ticker lookup skipped: %s", exc)
    return frozenset(active)
