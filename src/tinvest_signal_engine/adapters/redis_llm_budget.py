"""Redis-backed daily LLM token budget governor and 30-min response cache."""

from __future__ import annotations

import contextlib
import json
import logging
import os
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol

from tinvest_signal_engine.domain.llm_budget import (
    LlmBudgetPolicy,
    LlmBudgetSnapshot,
    budget_day_key,
    resolve_daily_token_budget,
)

if TYPE_CHECKING:
    from collections.abc import Callable

logger = logging.getLogger(__name__)


class LlmBudgetStorePort(Protocol):
    def allow(self, *, feature: str, estimated_tokens: int = 1200) -> bool: ...

    def record_usage(self, *, feature: str, tokens_used: int) -> None: ...

    def snapshot(self) -> LlmBudgetSnapshot: ...

    def get_cached(self, key: str) -> dict[str, Any] | None: ...

    def set_cached(self, key: str, value: dict[str, Any]) -> None: ...


class RedisLlmBudgetStore(LlmBudgetStorePort):
    """Hard daily token counter with TTL=48h and bounded 30-min response cache."""

    def __init__(
        self,
        client: Any,
        *,
        policy: LlmBudgetPolicy | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._client = client
        self._policy = (
            LlmBudgetPolicy(
                daily_total_tokens=resolve_daily_token_budget(
                    os.getenv("LLM_DAILY_TOKEN_BUDGET")
                )
            )
            if policy is None
            else policy
        )
        self._clock = clock or (lambda: datetime.now(tz=UTC))

    def _hash_key(self) -> str:
        return f"llm:budget:{budget_day_key(self._clock())}"

    def allow(self, *, feature: str, estimated_tokens: int = 1200) -> bool:
        try:
            snap = self.snapshot()
            if snap.total_used + estimated_tokens > self._policy.daily_total_tokens:
                return False
            feature_used = snap.by_feature.get(feature, 0)
            return feature_used + estimated_tokens <= self._policy.feature_limit(feature)
        except Exception as exc:
            logger.debug("LLM budget read failed; denying fail-safe: %s", exc)
            return False

    def record_usage(self, *, feature: str, tokens_used: int) -> None:
        tokens = max(0, int(tokens_used))
        if tokens == 0:
            return
        try:
            key = self._hash_key()
            pipe = self._client.pipeline()
            pipe.hincrby(key, "__total__", tokens)
            pipe.hincrby(key, feature, tokens)
            pipe.expire(key, 172_800)  # 48h TTL
            pipe.execute()
        except Exception as exc:
            logger.debug("LLM budget record failed: %s", exc)

    def snapshot(self) -> LlmBudgetSnapshot:
        now = self._clock()
        day = budget_day_key(now)
        key = f"llm:budget:{day}"
        raw = self._client.hgetall(key) or {}
        decoded: dict[str, int] = {}
        for k, v in raw.items():
            ks = k.decode("utf-8") if isinstance(k, (bytes, bytearray)) else str(k)
            vs = v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else str(v)
            try:
                decoded[ks] = int(vs)
            except ValueError:
                continue
        total = decoded.pop("__total__", sum(decoded.values()))
        return LlmBudgetSnapshot(
            day_utc=day,
            daily_limit=self._policy.daily_total_tokens,
            total_used=total,
            by_feature=decoded,
        )

    def get_cached(self, key: str) -> dict[str, Any] | None:
        try:
            raw = self._client.get(key)
            if not raw:
                return None
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            data = json.loads(text)
            return data if isinstance(data, dict) else None
        except Exception:
            return None

    def set_cached(self, key: str, value: dict[str, Any]) -> None:
        if self._policy.cache_ttl_seconds <= 0:
            return
        with contextlib.suppress(Exception):
            self._client.set(
                key,
                json.dumps(value, ensure_ascii=False),
                ex=self._policy.cache_ttl_seconds,
            )


class InMemoryLlmBudgetStore(LlmBudgetStorePort):
    """In-memory implementation for unit tests and local CLI."""

    def __init__(
        self,
        *,
        policy: LlmBudgetPolicy | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._policy = (
            LlmBudgetPolicy(
                daily_total_tokens=resolve_daily_token_budget(
                    os.getenv("LLM_DAILY_TOKEN_BUDGET")
                )
            )
            if policy is None
            else policy
        )
        self._clock = clock or (lambda: datetime.now(tz=UTC))
        self._usage: dict[str, dict[str, int]] = {}
        self._cache: dict[str, dict[str, Any]] = {}

    def allow(self, *, feature: str, estimated_tokens: int = 1200) -> bool:
        snap = self.snapshot()
        if snap.total_used + estimated_tokens > self._policy.daily_total_tokens:
            return False
        return snap.by_feature.get(feature, 0) + estimated_tokens <= self._policy.feature_limit(feature)

    def record_usage(self, *, feature: str, tokens_used: int) -> None:
        day = budget_day_key(self._clock())
        bucket = self._usage.setdefault(day, {})
        bucket[feature] = bucket.get(feature, 0) + max(0, int(tokens_used))

    def snapshot(self) -> LlmBudgetSnapshot:
        day = budget_day_key(self._clock())
        bucket = dict(self._usage.get(day, {}))
        return LlmBudgetSnapshot(
            day_utc=day,
            daily_limit=self._policy.daily_total_tokens,
            total_used=sum(bucket.values()),
            by_feature=bucket,
        )

    def get_cached(self, key: str) -> dict[str, Any] | None:
        return self._cache.get(key)

    def set_cached(self, key: str, value: dict[str, Any]) -> None:
        self._cache[key] = dict(value)
