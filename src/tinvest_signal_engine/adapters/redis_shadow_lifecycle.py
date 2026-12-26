"""Redis & ClickHouse persistence for autonomous Shadow Lab ↔ LIVE rotation and recalibrations."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import httpx

from tinvest_signal_engine.adapters.clickhouse_global_venues import (
    clickhouse_http_config,
    format_ch_datetime,
)
from tinvest_signal_engine.domain.shadow_autonomous_lifecycle import (
    DetectorRecalibrationRecord,
    ShadowLifecycleTransition,
)

logger = logging.getLogger(__name__)

KEY_SHADOW_RECALIBRATIONS = "shadow:recalibrations:v1"
KEY_SHADOW_TRANSITIONS_LOG = "shadow:transitions:log:v1"
KEY_SHADOW_EFFECTIVE_SNAPSHOT = "shadow:effective:snapshot:v1"

_MAX_TRANSITIONS = 100
_TRANSITIONS_TTL_SECONDS = 90 * 86_400
_EFFECTIVE_TTL_SECONDS = 30 * 86_400
_RUNTIME_HEALTH_DIR = Path("/var/lib/investment-signals-pro/runtime-health")
_CH_TABLE = "shadow_lifecycle_transitions"
_ENSURED_DBS: set[str] = set()


class RedisShadowLifecycleStore:
    """Bounded Redis state store for recalibration watermarks, rotation history, and manual demotions."""

    def __init__(self, rc: Any) -> None:
        self._rc = rc

    def load_recalibrations(self) -> dict[str, DetectorRecalibrationRecord]:
        if self._rc is None:
            return {}
        out: dict[str, DetectorRecalibrationRecord] = {}
        try:
            raw_map = self._rc.hgetall(KEY_SHADOW_RECALIBRATIONS) or {}
            for k, v in raw_map.items():
                key_s = k.decode("utf-8") if isinstance(k, (bytes, bytearray)) else str(k)
                val_s = v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else str(v)
                obj = json.loads(val_s)
                if isinstance(obj, dict):
                    rec = DetectorRecalibrationRecord.from_dict(obj)
                    out[rec.signal_type or key_s] = rec
        except Exception as exc:
            logger.debug("Failed loading shadow recalibrations: %s", type(exc).__name__)
        return out

    def record_recalibration(self, record: DetectorRecalibrationRecord) -> None:
        if self._rc is None or not record.signal_type:
            return
        try:
            self._rc.hset(
                KEY_SHADOW_RECALIBRATIONS,
                record.signal_type,
                json.dumps(record.to_dict(), ensure_ascii=False),
            )
            self._rc.expire(KEY_SHADOW_RECALIBRATIONS, 365 * 86_400)
        except Exception as exc:
            logger.debug("Failed recording shadow recalibration for %s: %s", record.signal_type, exc)

    def load_prev_effective_modes(self) -> dict[str, str]:
        if self._rc is None:
            return {}
        try:
            raw = self._rc.get(KEY_SHADOW_EFFECTIVE_SNAPSHOT)
            if not raw:
                return {}
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            obj = json.loads(text)
            if isinstance(obj, dict):
                return {str(k): str(v).upper() for k, v in obj.items() if str(k).strip()}
        except Exception as exc:
            logger.debug("Failed loading prev effective modes: %s", type(exc).__name__)
        return {}

    def save_effective_modes(self, modes: Mapping[str, str]) -> None:
        if self._rc is None:
            return
        try:
            self._rc.set(
                KEY_SHADOW_EFFECTIVE_SNAPSHOT,
                json.dumps(dict(sorted(modes.items())), ensure_ascii=False),
                ex=_EFFECTIVE_TTL_SECONDS,
            )
        except Exception as exc:
            logger.debug("Failed saving effective modes snapshot: %s", exc)

    def append_transitions(self, transitions: Sequence[ShadowLifecycleTransition]) -> None:
        if self._rc is None or not transitions:
            return
        try:
            pipe = self._rc.pipeline()
            for t in transitions:
                pipe.lpush(KEY_SHADOW_TRANSITIONS_LOG, json.dumps(t.to_dict(), ensure_ascii=False))
            pipe.ltrim(KEY_SHADOW_TRANSITIONS_LOG, 0, _MAX_TRANSITIONS - 1)
            pipe.expire(KEY_SHADOW_TRANSITIONS_LOG, _TRANSITIONS_TTL_SECONDS)
            pipe.execute()
        except Exception as exc:
            logger.debug("Failed appending shadow transitions: %s", exc)

    def list_recent_transitions(self, *, limit: int = 15) -> tuple[ShadowLifecycleTransition, ...]:
        if self._rc is None:
            return ()
        try:
            raw_list = self._rc.lrange(KEY_SHADOW_TRANSITIONS_LOG, 0, max(0, limit - 1)) or []
        except Exception:
            return ()
        out: list[ShadowLifecycleTransition] = []
        for item in raw_list:
            try:
                text = item.decode("utf-8") if isinstance(item, (bytes, bytearray)) else str(item)
                obj = json.loads(text)
                if isinstance(obj, dict):
                    out.append(ShadowLifecycleTransition.from_dict(obj))
            except Exception:
                continue
        return tuple(out)

    def demote_manual_live_override(
        self,
        signal_type: str,
        *,
        runtime_health_dir: Path | None = None,
    ) -> bool:
        """Clear manual LIVE override across Redis (hash or string) and runtime-health JSON files."""
        changed = False
        ov_dir = runtime_health_dir or _RUNTIME_HEALTH_DIR
        for redis_key, filename in (
            ("shadow:manual:overrides", "shadow-manual-overrides.json"),
            ("detector:manual:overrides", "detector-manual-overrides.json"),
        ):
            if self._rc is not None:
                try:
                    ktype_raw = self._rc.type(redis_key)
                    ktype = (
                        ktype_raw.decode("utf-8")
                        if isinstance(ktype_raw, (bytes, bytearray))
                        else str(ktype_raw)
                    )
                    if ktype == "hash":
                        raw_v = self._rc.hget(redis_key, signal_type)
                        val_s = (
                            raw_v.decode("utf-8").strip().upper()
                            if isinstance(raw_v, (bytes, bytearray))
                            else str(raw_v or "").strip().upper()
                        )
                        if val_s == "LIVE":
                            self._rc.hdel(redis_key, signal_type)
                            changed = True
                    elif ktype == "string":
                        raw_j = self._rc.get(redis_key)
                        if raw_j:
                            txt = raw_j.decode("utf-8") if isinstance(raw_j, (bytes, bytearray)) else str(raw_j)
                            obj = json.loads(txt)
                            if isinstance(obj, dict) and str(obj.get(signal_type) or "").upper() == "LIVE":
                                obj.pop(signal_type, None)
                                self._rc.set(redis_key, json.dumps(obj, ensure_ascii=False))
                                changed = True
                except Exception as exc:
                    logger.warning("Failed demoting manual LIVE in Redis %s for %s: %s", redis_key, signal_type, exc)
            ov_file = ov_dir / filename
            try:
                if ov_file.is_file():
                    data = json.loads(ov_file.read_text(encoding="utf-8"))
                    if isinstance(data, dict) and str(data.get(signal_type) or "").upper() == "LIVE":
                        data.pop(signal_type, None)
                        tmp = ov_file.with_suffix(".tmp")
                        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
                        tmp.replace(ov_file)
                        changed = True
            except Exception as exc:
                logger.debug("Could not update %s for %s: %s", ov_file, signal_type, exc)
        return changed


class ClickHouseShadowLifecycleStore:
    """Durable ClickHouse audit log of Shadow Lab ↔ LIVE transitions."""

    def __init__(self, *, timeout_seconds: float = 10.0, post_fn: Any = None) -> None:
        self._timeout = timeout_seconds
        self._post_fn = post_fn

    def _post(
        self,
        content: bytes,
        *,
        ch_url: str,
        ch_db: str,
        ch_user: str,
        ch_pass: str,
    ) -> httpx.Response:
        params = {"database": ch_db}
        if self._post_fn is not None:
            return self._post_fn(
                ch_url.rstrip("/"),
                params=params,
                content=content,
                auth=(ch_user, ch_pass),
                timeout=self._timeout,
                trust_env=False,
            )
        return httpx.post(
            ch_url.rstrip("/"),
            params=params,
            content=content,
            auth=(ch_user, ch_pass),
            timeout=self._timeout,
            trust_env=False,
        )

    def ensure_table(self, *, force: bool = False) -> bool:
        try:
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            cache_key = f"{ch_url}|{ch_db}"
            if not force and cache_key in _ENSURED_DBS:
                return True
            ddl = (
                f"CREATE TABLE IF NOT EXISTS {ch_db}.{_CH_TABLE} ("
                "at DateTime64(3, 'UTC'),"
                "signal_type LowCardinality(String),"
                "previous_mode LowCardinality(String),"
                "new_mode LowCardinality(String),"
                "action LowCardinality(String),"
                "trigger_source LowCardinality(String),"
                "reason_ru String,"
                "n UInt32,"
                "win_rate_pct Nullable(Float64),"
                "net_avg_bps Nullable(Float64)"
                ") ENGINE = MergeTree() "
                "PARTITION BY toYYYYMM(at) "
                "ORDER BY (at, signal_type) "
                "TTL toDateTime(at) + INTERVAL 365 DAY"
            )
            resp = self._post(ddl.encode("utf-8"), ch_url=ch_url, ch_db=ch_db, ch_user=ch_user, ch_pass=ch_pass)
            resp.raise_for_status()
            _ENSURED_DBS.add(cache_key)
        except Exception as exc:
            logger.warning("ClickHouse shadow lifecycle ensure_table failed: %s", exc)
            return False
        else:
            return True

    def insert_transitions(self, transitions: Sequence[ShadowLifecycleTransition]) -> int:
        if not transitions:
            return 0
        try:
            if not self.ensure_table():
                return 0
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            rows = [
                {
                    "at": format_ch_datetime(t.at_iso),
                    "signal_type": t.signal_type,
                    "previous_mode": t.previous_mode,
                    "new_mode": t.new_mode,
                    "action": t.action,
                    "trigger_source": t.trigger_source,
                    "reason_ru": t.reason_ru,
                    "n": max(0, int(t.n)),
                    "win_rate_pct": t.win_rate_pct,
                    "net_avg_bps": t.net_avg_bps,
                }
                for t in transitions
            ]
            body = (
                f"INSERT INTO {ch_db}.{_CH_TABLE} FORMAT JSONEachRow\n"
                + "\n".join(json.dumps(r, ensure_ascii=False) for r in rows)
                + "\n"
            )
            resp = self._post(body.encode("utf-8"), ch_url=ch_url, ch_db=ch_db, ch_user=ch_user, ch_pass=ch_pass)
            resp.raise_for_status()
        except Exception as exc:
            logger.warning("ClickHouse shadow lifecycle insert_transitions failed: %s", exc)
            return 0
        else:
            return len(rows)
