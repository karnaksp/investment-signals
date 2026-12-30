"""Redis cache store for multi-venue global quotes and cross-venue snapshots."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.domain.global_venues import (
    BasisHistoryStats,
    CrossVenueComparison,
    CrossVenueSnapshot,
    ExternalVenueQuote,
    compute_basis_history_stats,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

KEY_GLOBAL_VENUES = "market:global:venues:v1"
KEY_GLOBAL_VENUE_SNAPSHOT = "market:global:venues:snapshot:v1"
KEY_GLOBAL_BASIS_STATS = "market:global:basis_stats:v1"
KEY_GLOBAL_BASIS_RING_PREFIX = "market:global:basis_ring:"
KEY_GLOBAL_OI_BASELINE = "market:global:venues:oi_baseline:v1"
DEFAULT_GLOBAL_VENUES_TTL_SECONDS = 900
DEFAULT_BASIS_STATS_TTL_SECONDS = 360
DEFAULT_OI_BASELINE_TTL_SECONDS = 129_600  # 36h
DEFAULT_BASIS_RING_MAX_SAMPLES = 240
DEFAULT_BASIS_RING_TTL_SECONDS = 259_200


class RedisGlobalVenueStore:
    def __init__(self, client: Any, *, ttl_seconds: int = DEFAULT_GLOBAL_VENUES_TTL_SECONDS) -> None:
        self._client = client
        self._ttl = ttl_seconds

    def save_quotes(self, quotes: Sequence[ExternalVenueQuote]) -> None:
        if self._client is None:
            return
        try:
            payload = json.dumps([q.to_dict() for q in quotes], ensure_ascii=False)
            self._client.set(KEY_GLOBAL_VENUES, payload, ex=self._ttl)
        except Exception as exc:
            logger.debug("Failed saving global venue quotes: %s", exc)

    def load_quotes(self) -> tuple[ExternalVenueQuote, ...]:
        if self._client is None:
            return ()
        try:
            raw = self._client.get(KEY_GLOBAL_VENUES)
            if not raw:
                return ()
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            parsed = json.loads(text)
            if not isinstance(parsed, list):
                return ()
            return tuple(ExternalVenueQuote.from_dict(item) for item in parsed if isinstance(item, dict))
        except Exception as exc:
            logger.debug("Failed loading global venue quotes: %s", exc)
            return ()

    def save_snapshot(self, snapshot: CrossVenueSnapshot) -> None:
        if self._client is None:
            return
        try:
            payload = json.dumps(snapshot.to_dict(), ensure_ascii=False)
            self._client.set(KEY_GLOBAL_VENUE_SNAPSHOT, payload, ex=self._ttl)
        except Exception as exc:
            logger.debug("Failed saving global venue snapshot: %s", exc)

    def load_snapshot(self) -> CrossVenueSnapshot | None:
        if self._client is None:
            return None
        try:
            raw = self._client.get(KEY_GLOBAL_VENUE_SNAPSHOT)
            if not raw:
                return None
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            parsed = json.loads(text)
            if not isinstance(parsed, dict):
                return None
            return CrossVenueSnapshot.from_dict(parsed)
        except Exception as exc:
            logger.debug("Failed loading global venue snapshot: %s", exc)
            return None

    def append_basis_samples(self, comparisons: Sequence[CrossVenueComparison]) -> None:
        if self._client is None or not comparisons:
            return
        seen: set[str] = set()
        try:
            pipe = self._client.pipeline()
            for comp in comparisons:
                ticker = comp.local_ticker.strip().upper()
                if not ticker or comp.basis_bps is None or ticker in seen:
                    continue
                seen.add(ticker)
                key = f"{KEY_GLOBAL_BASIS_RING_PREFIX}{ticker}"
                pipe.lpush(key, str(round(float(comp.basis_bps), 2)))
                pipe.ltrim(key, 0, DEFAULT_BASIS_RING_MAX_SAMPLES - 1)
                pipe.expire(key, DEFAULT_BASIS_RING_TTL_SECONDS)
            if seen:
                pipe.execute()
        except Exception as exc:
            logger.debug("Failed appending basis ring samples: %s", exc)

    def load_ring_basis_stats(self, tickers: Sequence[str]) -> dict[str, BasisHistoryStats]:
        if self._client is None or not tickers:
            return {}
        out: dict[str, BasisHistoryStats] = {}
        for raw_t in tickers:
            ticker = raw_t.strip().upper()
            if not ticker:
                continue
            try:
                raw_vals = self._client.lrange(
                    f"{KEY_GLOBAL_BASIS_RING_PREFIX}{ticker}",
                    0,
                    DEFAULT_BASIS_RING_MAX_SAMPLES - 1,
                )
                if not raw_vals:
                    continue
                samples: list[float] = []
                for item in raw_vals:
                    text = item.decode("utf-8") if isinstance(item, (bytes, bytearray)) else str(item)
                    samples.append(float(text))
                st = compute_basis_history_stats(ticker, samples)
                if st is not None:
                    out[ticker] = st
            except Exception as exc:
                logger.debug("Failed loading basis ring for %s: %s", ticker, exc)
        return out

    def save_basis_stats(
        self,
        stats: Mapping[str, BasisHistoryStats],
        *,
        ttl_seconds: int = DEFAULT_BASIS_STATS_TTL_SECONDS,
    ) -> None:
        if self._client is None:
            return
        try:
            payload = json.dumps(
                {k.upper(): v.to_dict() for k, v in stats.items()},
                ensure_ascii=False,
            )
            self._client.set(KEY_GLOBAL_BASIS_STATS, payload, ex=ttl_seconds)
        except Exception as exc:
            logger.debug("Failed saving global basis stats: %s", exc)

    def load_basis_stats(self) -> dict[str, BasisHistoryStats]:
        if self._client is None:
            return {}
        try:
            raw = self._client.get(KEY_GLOBAL_BASIS_STATS)
            if not raw:
                return {}
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            parsed = json.loads(text)
            if not isinstance(parsed, Mapping):
                return {}
            return {
                str(k).upper(): BasisHistoryStats.from_dict(v)
                for k, v in parsed.items()
                if isinstance(v, Mapping)
            }
        except Exception as exc:
            logger.debug("Failed loading global basis stats: %s", exc)
            return {}

    def load_oi_baselines(self) -> dict[str, tuple[str, float]]:
        if self._client is None:
            return {}
        try:
            raw = self._client.get(KEY_GLOBAL_OI_BASELINE)
            if not raw:
                return {}
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            parsed = json.loads(text)
            if not isinstance(parsed, Mapping):
                return {}
            out: dict[str, tuple[str, float]] = {}
            for k, v in parsed.items():
                if not isinstance(v, Mapping):
                    continue
                day_msk = str(v.get("day_msk") or "").strip()
                try:
                    oi = float(v.get("oi") or 0.0)
                except (TypeError, ValueError):
                    continue
                if day_msk and oi > 0:
                    out[str(k)] = (day_msk, oi)
            return out
        except Exception as exc:
            logger.debug("Failed loading global OI baselines: %s", exc)
            return {}

    def save_oi_baselines(
        self,
        baselines: Mapping[str, tuple[str, float]],
        *,
        ttl_seconds: int = DEFAULT_OI_BASELINE_TTL_SECONDS,
    ) -> None:
        if self._client is None:
            return
        try:
            payload = {
                str(k): {"day_msk": str(day_msk), "oi": round(float(oi), 2)}
                for k, (day_msk, oi) in baselines.items()
                if day_msk and oi > 0
            }
            self._client.set(
                KEY_GLOBAL_OI_BASELINE,
                json.dumps(payload, ensure_ascii=False),
                ex=ttl_seconds,
            )
        except Exception as exc:
            logger.debug("Failed saving global OI baselines: %s", exc)
