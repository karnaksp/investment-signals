"""Redis-backed 60-second correlated signal cluster store for message consolidation."""

from __future__ import annotations

import json
import logging
import time
from typing import Any

from tinvest_signal_engine.domain.signal_clustering import (
    ClusterFollower,
    ClusterState,
    normalize_cluster_direction,
    resolve_correlation_group,
)

logger = logging.getLogger(__name__)

CLUSTER_WINDOW_SECONDS = 60
CLUSTER_TTL_SECONDS = 65


class RedisSignalClusterStore:
    """Persists active 60s leader signal messages per (correlation_group, direction)."""

    def __init__(self, redis_client: Any, *, ttl_seconds: int = CLUSTER_TTL_SECONDS) -> None:
        self._rc = redis_client
        self._ttl = max(10, int(ttl_seconds))

    @staticmethod
    def _key(group_name: str, direction: str) -> str:
        return f"signal:cluster:{group_name}:{direction}"

    def find_active_leader(
        self,
        *,
        ticker: str,
        direction: str,
        chat_id: str,
        message_thread_id: int | None,
        now_ts: float | None = None,
    ) -> ClusterState | None:
        group = resolve_correlation_group(ticker)
        if group is None:
            return None
        dir_key = normalize_cluster_direction(direction)
        if dir_key not in {"long", "short"}:
            return None
        try:
            raw = self._rc.get(self._key(group, dir_key))
            if not raw:
                return None
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            state = ClusterState.from_dict(json.loads(text))
        except Exception as exc:
            logger.debug("Cluster load failed: %s", exc)
            return None
        ts = time.time() if now_ts is None else now_ts
        if ts - state.created_at_ts > CLUSTER_WINDOW_SECONDS:
            return None
        if state.chat_id != str(chat_id) or state.message_thread_id != message_thread_id:
            return None
        t_norm = (ticker or "").upper().strip().split("_", 1)[0]
        if t_norm == state.leader_ticker:
            return None
        return state

    def register_leader(
        self,
        *,
        ticker: str,
        direction: str,
        chat_id: str,
        message_id: int,
        message_thread_id: int | None,
        base_html: str,
        now_ts: float | None = None,
    ) -> ClusterState | None:
        group = resolve_correlation_group(ticker)
        if group is None or not message_id:
            return None
        dir_key = normalize_cluster_direction(direction)
        if dir_key not in {"long", "short"}:
            return None
        t_norm = (ticker or "").upper().strip().split("_", 1)[0]
        state = ClusterState(
            group_name=group,
            direction=dir_key,
            leader_ticker=t_norm,
            chat_id=str(chat_id),
            message_id=int(message_id),
            message_thread_id=message_thread_id,
            base_html=base_html,
            created_at_ts=time.time() if now_ts is None else now_ts,
            followers=(),
        )
        try:
            self._rc.set(
                self._key(group, dir_key),
                json.dumps(state.to_dict(), ensure_ascii=False),
                ex=self._ttl,
            )
        except Exception as exc:
            logger.debug("Cluster leader save failed: %s", exc)
            return None
        return state

    def append_follower(
        self,
        state: ClusterState,
        *,
        ticker: str,
        move_pct: float | None = None,
        signal_type: str = "",
    ) -> ClusterState:
        t_norm = (ticker or "").upper().strip().split("_", 1)[0]
        existing_tickers = {f.ticker for f in state.followers}
        if t_norm in existing_tickers or t_norm == state.leader_ticker:
            return state
        updated = ClusterState(
            group_name=state.group_name,
            direction=state.direction,
            leader_ticker=state.leader_ticker,
            chat_id=state.chat_id,
            message_id=state.message_id,
            message_thread_id=state.message_thread_id,
            base_html=state.base_html,
            created_at_ts=state.created_at_ts,
            followers=(
                *state.followers,
                ClusterFollower(ticker=t_norm, move_pct=move_pct, signal_type=signal_type),
            ),
        )
        try:
            rem_ttl = max(5, int(self._ttl - max(0.0, time.time() - state.created_at_ts)))
            self._rc.set(
                self._key(state.group_name, state.direction),
                json.dumps(updated.to_dict(), ensure_ascii=False),
                ex=rem_ttl,
            )
        except Exception as exc:
            logger.debug("Cluster follower save failed: %s", exc)
        return updated
