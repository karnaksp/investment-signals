"""Dynamic live signal catalog adapter reading YAML config, notional policy, Redis, and Postgres."""

from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path
from typing import Any

from tinvest_signal_engine.adapters.redis_copilot_memory import connect_copilot_redis
from tinvest_signal_engine.application.trader_copilot import SignalCatalogProviderPort
from tinvest_signal_engine.domain.signal_catalog import (
    SignalCatalogEntry,
    build_active_signal_catalog,
    format_signal_catalog_for_copilot,
)

logger = logging.getLogger(__name__)

DEFAULT_DETECTORS_CONFIG = "/etc/investment-signals-pro/detectors.yaml"
DEFAULT_NOTIONAL_POLICY = "/etc/investment-signals-pro/delivery-notional-policy.json"


class LiveSignalCatalogProvider(SignalCatalogProviderPort):
    """Loads currently active, disabled, and Shadow Lab signal detectors dynamically."""

    def __init__(
        self,
        *,
        detectors_config_path: str | None = None,
        notional_policy_path: str | None = None,
        redis_client: Any = None,
        postgres_host: str | None = None,
        postgres_port: int = 5432,
        postgres_db: str | None = None,
        postgres_user: str | None = None,
        postgres_password: str | None = None,
        cache_ttl_seconds: float = 60.0,
    ) -> None:
        self._detectors_path = Path(
            detectors_config_path
            or os.getenv("DETECTORS_CONFIG")
            or DEFAULT_DETECTORS_CONFIG
        )
        self._policy_path = Path(
            notional_policy_path
            or os.getenv("SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE")
            or DEFAULT_NOTIONAL_POLICY
        )
        self._redis_client = redis_client
        self._redis_init_attempted = redis_client is not None
        self._pg_host = postgres_host or os.getenv("POSTGRES_HOST") or "postgres"
        self._pg_port = int(postgres_port or os.getenv("POSTGRES_PORT") or 5432)
        self._pg_db = postgres_db or os.getenv("POSTGRES_DB") or "investment_signals"
        self._pg_user = postgres_user or os.getenv("POSTGRES_USER") or "investment_signals"
        self._pg_pass = postgres_password or os.getenv("POSTGRES_PASSWORD") or ""
        if not self._pg_pass:
            pw_file = (os.getenv("POSTGRES_PASSWORD_FILE") or "").strip()
            if pw_file and Path(pw_file).is_file():
                try:
                    self._pg_pass = Path(pw_file).read_text(encoding="utf-8").strip()
                except OSError as exc:
                    logger.debug("Skipping unreadable Postgres password file: %s", type(exc).__name__)
        self._cache_ttl = float(cache_ttl_seconds)
        self._det_mtime: float = -1.0
        self._det_cfg_cache: dict[str, Any] = {}
        self._pol_mtime: float = -1.0
        self._pol_cfg_cache: dict[str, Any] = {}
        self._pg_cache_ts: float = 0.0
        self._obs_30d_cache: dict[str, int] = {}
        self._deliv_30d_cache: dict[str, int] = {}

    def _get_redis(self) -> Any:
        if self._redis_client is not None:
            return self._redis_client
        if self._redis_init_attempted:
            return None
        self._redis_init_attempted = True
        self._redis_client = connect_copilot_redis(timeout_seconds=0.5)
        return self._redis_client

    def _load_detectors_cfg(self) -> dict[str, Any]:
        if not self._detectors_path.is_file():
            return {}
        try:
            mtime = self._detectors_path.stat().st_mtime
            if mtime == self._det_mtime and self._det_cfg_cache:
                return self._det_cfg_cache
            raw_text = self._detectors_path.read_text(encoding="utf-8")
            import yaml

            parsed = yaml.safe_load(raw_text)
            if isinstance(parsed, dict):
                det = parsed.get("detector")
                self._det_cfg_cache = det if isinstance(det, dict) else parsed
                self._det_mtime = mtime
        except Exception as exc:
            logger.debug("Failed loading detectors YAML %s: %s", self._detectors_path, type(exc).__name__)
        return self._det_cfg_cache

    def _load_notional_policy(self) -> dict[str, Any]:
        if not self._policy_path.is_file():
            return {}
        try:
            mtime = self._policy_path.stat().st_mtime
            if mtime == self._pol_mtime and self._pol_cfg_cache:
                return self._pol_cfg_cache
            parsed = json.loads(self._policy_path.read_text(encoding="utf-8"))
            if isinstance(parsed, dict):
                self._pol_cfg_cache = parsed
                self._pol_mtime = mtime
        except Exception as exc:
            logger.debug("Failed loading notional policy %s: %s", self._policy_path, type(exc).__name__)
        return self._pol_cfg_cache

    def _load_pg_30d_counts(self) -> tuple[dict[str, int], dict[str, int]]:
        now = time.monotonic()
        if self._pg_cache_ts > 0 and (now - self._pg_cache_ts) < self._cache_ttl:
            return self._obs_30d_cache, self._deliv_30d_cache
        obs: dict[str, int] = {}
        deliv: dict[str, int] = {}
        try:
            import psycopg

            with psycopg.connect(
                host=self._pg_host,
                port=self._pg_port,
                dbname=self._pg_db,
                user=self._pg_user,
                password=self._pg_pass,
                connect_timeout=2,
            ) as conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT signal_type, COUNT(*) FROM market_signals "
                    "WHERE detected_at >= now() - INTERVAL '30 days' "
                    "GROUP BY signal_type"
                )
                for sig_type, cnt in cur.fetchall():
                    if sig_type:
                        obs[str(sig_type)] = int(cnt or 0)
                cur.execute(
                    "SELECT ms.signal_type, COUNT(*) "
                    "FROM delivery_outbox do2 "
                    "JOIN market_signals ms ON ms.signal_id = do2.signal_id "
                    "WHERE do2.status = 'delivered' "
                    "  AND ms.detected_at >= now() - INTERVAL '30 days' "
                    "GROUP BY ms.signal_type"
                )
                for sig_type, cnt in cur.fetchall():
                    if sig_type:
                        deliv[str(sig_type)] = int(cnt or 0)
            self._obs_30d_cache = obs
            self._deliv_30d_cache = deliv
            self._pg_cache_ts = now
        except Exception as exc:
            logger.debug("Postgres 30d signal catalog query failed: %s", type(exc).__name__)
            self._pg_cache_ts = now
        return self._obs_30d_cache, self._deliv_30d_cache

    def _load_redis_json(self, key: str) -> dict[str, Any]:
        rc = self._get_redis()
        if rc is None:
            return {}
        try:
            raw = rc.get(key)
            if not raw:
                return {}
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            parsed = json.loads(text)
            return parsed if isinstance(parsed, dict) else {}
        except Exception as exc:
            logger.debug("Redis catalog read failed for %s: %s", key, type(exc).__name__)
            return {}

    def get_active_catalog(self) -> tuple[SignalCatalogEntry, ...]:
        """Build the current live catalog of tracked, disabled, and Shadow Lab signals."""
        det_cfg = self._load_detectors_cfg()
        pol_cfg = self._load_notional_policy()
        obs_30d, deliv_30d = self._load_pg_30d_counts()
        stats_14d = self._load_redis_json("patterns:stats:14d")
        shadow_payload = self._load_redis_json("shadow:audit:latest")
        shadow_detectors = (
            shadow_payload.get("detectors")
            if isinstance(shadow_payload.get("detectors"), list)
            else ()
        )
        return build_active_signal_catalog(
            detector_cfg=det_cfg,
            notional_policy=pol_cfg,
            observed_30d=obs_30d,
            delivered_30d=deliv_30d,
            pattern_stats_14d=stats_14d,
            shadow_detectors=shadow_detectors,
        )

    def get_copilot_signal_context(self, query_text: str = "") -> str | None:
        """Return compact dynamic signal catalog & playbooks for Trade Desk Copilot."""
        entries = self.get_active_catalog()
        if not entries:
            return None
        return format_signal_catalog_for_copilot(entries, query_text=query_text) or None
