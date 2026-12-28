"""Pure domain models for daily LLM token budget enforcement and response caching."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from datetime import datetime


DEFAULT_DAILY_TOKEN_BUDGET = 150_000


def resolve_daily_token_budget(
    raw: str | int | None,
    *,
    default: int = DEFAULT_DAILY_TOKEN_BUDGET,
) -> int:
    """Parse LLM_DAILY_TOKEN_BUDGET safely without failing on blank or invalid values."""
    if raw is None:
        return default
    if isinstance(raw, bool):
        return default
    try:
        parsed = int(str(raw).strip())
    except (TypeError, ValueError):
        return default
    return parsed if parsed >= 0 else default


def parse_lightweight_signal_types(raw: str | None) -> frozenset[str]:
    """Parse comma-separated signal types routed to the lightweight LLM tier."""
    if not raw:
        return frozenset()
    return frozenset(item.strip().lower() for item in str(raw).split(",") if item.strip())


@dataclass(frozen=True, slots=True)
class LlmBudgetPolicy:
    """Hard daily token budget split across product categories."""

    daily_total_tokens: int = DEFAULT_DAILY_TOKEN_BUDGET
    quotas_pct: dict[str, int] | None = None
    cache_ttl_seconds: int = 1800

    def __post_init__(self) -> None:
        if self.daily_total_tokens < 0:
            raise ValueError("daily_total_tokens must be non-negative")
        if self.cache_ttl_seconds < 0:
            raise ValueError("cache_ttl_seconds must be non-negative")

    def feature_limit(self, feature: str) -> int:
        default_quotas = {
            "signal_enrichment": 50,
            "briefings": 15,
            "breaking_news": 15,
            "copilot": 20,
        }
        quotas = self.quotas_pct if self.quotas_pct is not None else default_quotas
        pct = quotas.get(feature, 10)
        return max(0, (self.daily_total_tokens * pct) // 100)


@dataclass(frozen=True, slots=True)
class LlmBudgetSnapshot:
    """Current daily token spend snapshot for Telegram /health and Cockpit."""

    day_utc: str
    daily_limit: int
    total_used: int
    by_feature: dict[str, int]

    @property
    def remaining(self) -> int:
        return max(0, self.daily_limit - self.total_used)

    @property
    def utilization_pct(self) -> float:
        if self.daily_limit <= 0:
            return 100.0
        return round(min(100.0, (self.total_used / self.daily_limit) * 100.0), 1)

    def to_dict(self) -> dict[str, object]:
        return {
            "day_utc": self.day_utc,
            "daily_limit": self.daily_limit,
            "total_used": self.total_used,
            "remaining": self.remaining,
            "utilization_pct": self.utilization_pct,
            "by_feature": dict(self.by_feature),
        }


def build_llm_cache_key(
    *,
    ticker: str,
    signal_type: str,
    direction: str,
    regime: str,
    news_titles: tuple[str, ...],
) -> str:
    payload = {
        "ticker": ticker.upper().strip(),
        "signal_type": signal_type.lower().strip(),
        "direction": direction.lower().strip(),
        "regime": regime.strip()[:80],
        "news": sorted(t.strip()[:80] for t in news_titles[:3]),
    }
    digest = hashlib.sha256(
        json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    ).hexdigest()[:24]
    return f"llm:cache:{digest}"


def budget_day_key(at: datetime) -> str:
    return at.strftime("%Y-%m-%d")
