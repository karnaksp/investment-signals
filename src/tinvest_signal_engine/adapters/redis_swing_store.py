"""Bounded Redis store for active SWING states, shadow events, cooldowns, and 1D bar cache."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.domain.signal_horizon import (
    ActiveSwingState,
    canonical_swing_root,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

logger = logging.getLogger(__name__)

KEY_SWING_ACTIVE = "swing:active:v1"
KEY_SWING_SENT = "swing:sent:v1"
KEY_SWING_DAILY_PREFIX = "swing:daily:"
KEY_SWING_SHADOW_EVENTS = "swing:shadow:events:v1"
KEY_SWING_CANDLES_CACHE = "swing:candles1d:cache:v1"

SWING_ACTIVE_TTL_SECONDS = 10 * 86_400  # 10d safety net so 7d EXPIRED reply/outcome always emits first
SWING_COOLDOWN_SECONDS = 48 * 3600
SWING_CANDLES_TTL_SECONDS = 3300  # 55m
SWING_MAX_SHADOW_EVENTS = 3000


class RedisSwingStore:
    """Bounded Redis persistence for the SWING horizon layer."""

    def __init__(self, client: Any) -> None:
        self._client = client

    def save_active_swing(self, state: ActiveSwingState) -> None:
        try:
            root = state.root or canonical_swing_root(state.ticker)
            if not root:
                return
            self._client.hset(
                KEY_SWING_ACTIVE,
                root,
                json.dumps(state.to_dict(), ensure_ascii=False),
            )
            self._client.expire(KEY_SWING_ACTIVE, SWING_ACTIVE_TTL_SECONDS)
        except Exception as exc:
            logger.debug("Failed saving active swing: %s", exc)

    def delete_active_swing(self, ticker: str) -> None:
        try:
            root = canonical_swing_root(ticker)
            if not root:
                return
            self._client.hdel(KEY_SWING_ACTIVE, root)
        except Exception as exc:
            logger.debug("Failed deleting active swing: %s", exc)

    def get_active_swing(self, ticker: str) -> ActiveSwingState | None:
        root = canonical_swing_root(ticker)
        if not root:
            return None
        try:
            raw = self._client.hget(KEY_SWING_ACTIVE, root)
            if not raw:
                return None
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            state = ActiveSwingState.from_dict(json.loads(text))
            age_sec = (datetime.now(tz=UTC) - state.opened_at).total_seconds()
            if age_sec > SWING_ACTIVE_TTL_SECONDS:
                self._client.hdel(KEY_SWING_ACTIVE, root)
                return None
        except Exception:
            return None
        else:
            return state

    def list_active_swings(self) -> tuple[ActiveSwingState, ...]:
        try:
            raw_map = self._client.hgetall(KEY_SWING_ACTIVE) or {}
        except Exception:
            return ()
        now = datetime.now(tz=UTC)
        out: list[ActiveSwingState] = []
        for k, v in raw_map.items():
            try:
                text = v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else str(v)
                state = ActiveSwingState.from_dict(json.loads(text))
                if (now - state.opened_at).total_seconds() > SWING_ACTIVE_TTL_SECONDS:
                    key_s = k.decode("utf-8") if isinstance(k, (bytes, bytearray)) else str(k)
                    self._client.hdel(KEY_SWING_ACTIVE, key_s)
                    continue
                out.append(state)
            except Exception as exc:
                logger.debug("Skipping malformed active swing: %s", type(exc).__name__)
                continue
        out.sort(key=lambda s: s.opened_at, reverse=True)
        return tuple(out)

    def is_on_cooldown(self, ticker: str, signal_type: str, *, now: datetime | None = None) -> bool:
        root = canonical_swing_root(ticker)
        field = f"{root}:{signal_type}"
        ref_ts = (now or datetime.now(tz=UTC)).timestamp()
        try:
            raw = self._client.hget(KEY_SWING_SENT, field)
            if not raw:
                return False
            sent_ts = float(raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw))
            return (ref_ts - sent_ts) < SWING_COOLDOWN_SECONDS
        except Exception:
            return False

    def mark_sent(self, ticker: str, signal_type: str, *, now: datetime | None = None) -> None:
        ref = now or datetime.now(tz=UTC)
        root = canonical_swing_root(ticker)
        field = f"{root}:{signal_type}"
        day_key = f"{KEY_SWING_DAILY_PREFIX}{ref.strftime('%Y-%m-%d')}"
        try:
            pipe = self._client.pipeline()
            pipe.hset(KEY_SWING_SENT, field, str(ref.timestamp()))
            pipe.expire(KEY_SWING_SENT, 7 * 86_400)
            pipe.incr(day_key)
            pipe.expire(day_key, 2 * 86_400)
            pipe.execute()
        except Exception as exc:
            logger.debug("Failed marking swing sent: %s", exc)

    def daily_sent_count(self, *, now: datetime | None = None) -> int:
        ref = now or datetime.now(tz=UTC)
        day_key = f"{KEY_SWING_DAILY_PREFIX}{ref.strftime('%Y-%m-%d')}"
        try:
            raw = self._client.get(day_key)
            return int(raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else raw) if raw else 0
        except Exception:
            return 0

    def record_shadow_event(self, payload: dict[str, object]) -> None:
        try:
            encoded = json.dumps(payload, ensure_ascii=False)
            pipe = self._client.pipeline()
            pipe.lpush(KEY_SWING_SHADOW_EVENTS, encoded)
            pipe.ltrim(KEY_SWING_SHADOW_EVENTS, 0, SWING_MAX_SHADOW_EVENTS - 1)
            pipe.expire(KEY_SWING_SHADOW_EVENTS, 14 * 86_400)
            pipe.execute()
        except Exception as exc:
            logger.debug("Failed recording swing shadow event: %s", exc)

    def list_shadow_events(self, *, limit: int = 30) -> tuple[dict[str, object], ...]:
        try:
            raw_list = self._client.lrange(KEY_SWING_SHADOW_EVENTS, 0, max(0, limit - 1)) or []
        except Exception:
            return ()
        out: list[dict[str, object]] = []
        for item in raw_list:
            try:
                text = item.decode("utf-8") if isinstance(item, (bytes, bytearray)) else str(item)
                obj = json.loads(text)
                if isinstance(obj, dict):
                    out.append(obj)
            except Exception as exc:
                logger.debug("Skipping malformed swing shadow event: %s", type(exc).__name__)
                continue
        return tuple(out)

    def load_cached_bars(self, instrument_id: str) -> tuple[DailyBar, ...] | None:
        from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

        try:
            raw = self._client.hget(KEY_SWING_CANDLES_CACHE, instrument_id)
            if not raw:
                return None
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            rows = json.loads(text)
            if not isinstance(rows, list) or not rows:
                return None
            bars = [
                DailyBar(
                    ts=datetime.fromisoformat(str(r[0])),
                    open=float(r[1]),
                    high=float(r[2]),
                    low=float(r[3]),
                    close=float(r[4]),
                    volume=float(r[5]),
                )
                for r in rows
                if isinstance(r, list) and len(r) == 6
            ]
            return tuple(bars) if bars else None
        except Exception:
            return None

    def save_cached_bars(self, instrument_id: str, bars: Sequence[DailyBar]) -> None:
        if not bars:
            return
        try:
            encoded = json.dumps(
                [
                    [b.ts.isoformat(), b.open, b.high, b.low, b.close, b.volume]
                    for b in bars[-90:]
                ]
            )
            self._client.hset(KEY_SWING_CANDLES_CACHE, instrument_id, encoded)
            self._client.expire(KEY_SWING_CANDLES_CACHE, SWING_CANDLES_TTL_SECONDS)
        except Exception as exc:
            logger.debug("Failed caching swing bars for %s: %s", instrument_id, exc)
