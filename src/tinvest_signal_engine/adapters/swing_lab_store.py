"""Redis & ClickHouse persistence for Swing Pattern Lab shadow audit, overrides, and lifecycle."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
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
from tinvest_signal_engine.domain.swing_shadow_lab import (
    SwingShadowObservation,
)

logger = logging.getLogger(__name__)

KEY_SWING_LAB_AUDIT = "swing:lab:audit:latest"
KEY_SWING_LAB_POLICY = "swing:lab:policy:state"
KEY_SWING_LAB_EFFECTIVE = "swing:lab:effective:v1"
KEY_SWING_LAB_OVERRIDES = "swing:lab:manual:overrides"
KEY_SWING_LAB_RECALIBRATIONS = "swing:lab:recalibrations:v1"
KEY_SWING_LAB_TRANSITIONS = "swing:lab:transitions:log:v1"
KEY_SWING_LAB_FORWARD_SEEN = "swing:lab:forward:seen:v1"

_EFFECTIVE_TTL_SECONDS = 30 * 86_400
_TRANSITIONS_TTL_SECONDS = 90 * 86_400
_FORWARD_SEEN_TTL_SECONDS = 365 * 86_400
_MAX_TRANSITIONS = 100

_CH_OBS_TABLE = "swing_shadow_observations"
_CH_TR_TABLE = "swing_lab_transitions"
_ENSURED_DBS: set[str] = set()


def _decode(val: Any) -> str:
    return val.decode("utf-8") if isinstance(val, (bytes, bytearray)) else str(val)


class RedisSwingLabStore:
    """Bounded Redis state store for Swing Pattern Lab."""

    def __init__(self, rc: Any) -> None:
        self._rc = rc

    def save_audit(self, payload: Mapping[str, object]) -> None:
        if self._rc is None:
            return
        try:
            self._rc.set(KEY_SWING_LAB_AUDIT, json.dumps(dict(payload), ensure_ascii=False))
        except Exception as exc:
            logger.debug("Failed saving swing lab audit: %s", exc)

    def load_audit(self) -> dict[str, Any]:
        if self._rc is None:
            return {}
        try:
            raw = self._rc.get(KEY_SWING_LAB_AUDIT)
            if not raw:
                return {}
            obj = json.loads(_decode(raw))
            return obj if isinstance(obj, dict) else {}
        except Exception:
            return {}

    def save_policy(self, policy: Mapping[str, object]) -> None:
        if self._rc is None:
            return
        try:
            self._rc.set(KEY_SWING_LAB_POLICY, json.dumps(dict(policy), ensure_ascii=False))
        except Exception as exc:
            logger.debug("Failed saving swing lab policy: %s", exc)

    def load_policy(self) -> dict[str, Any]:
        if self._rc is None:
            return {}
        try:
            raw = self._rc.get(KEY_SWING_LAB_POLICY)
            if not raw:
                return {}
            obj = json.loads(_decode(raw))
            return obj if isinstance(obj, dict) else {}
        except Exception:
            return {}

    def save_effective_modes(self, modes: Mapping[str, str]) -> None:
        if self._rc is None:
            return
        try:
            self._rc.set(
                KEY_SWING_LAB_EFFECTIVE,
                json.dumps(dict(sorted(modes.items())), ensure_ascii=False),
                ex=_EFFECTIVE_TTL_SECONDS,
            )
        except Exception as exc:
            logger.debug("Failed saving swing lab effective modes: %s", exc)

    def load_effective_modes(self) -> dict[str, str] | None:
        """Return effective mode map or None if key does not exist yet (pre-bootstrap)."""
        if self._rc is None:
            return None
        try:
            raw = self._rc.get(KEY_SWING_LAB_EFFECTIVE)
            if not raw:
                return None
            obj = json.loads(_decode(raw))
            if not isinstance(obj, dict):
                return None
            return {str(k): str(v).upper() for k, v in obj.items() if str(k).strip()}
        except Exception:
            return None

    def load_manual_overrides(self) -> dict[str, str]:
        if self._rc is None:
            return {}
        try:
            raw_map = self._rc.hgetall(KEY_SWING_LAB_OVERRIDES) or {}
            out: dict[str, str] = {}
            for k, v in raw_map.items():
                mode = _decode(v).strip().upper()
                if mode in {"LIVE", "SHADOW", "OFF"}:
                    out[_decode(k).strip()] = mode
            return out
        except Exception:
            return {}

    def set_manual_override(self, key: str, mode: str) -> None:
        if self._rc is None:
            return
        norm = (mode or "").strip().upper()
        if norm == "AUTO":
            self._rc.hdel(KEY_SWING_LAB_OVERRIDES, key)
        elif norm in {"LIVE", "SHADOW", "OFF"}:
            self._rc.hset(KEY_SWING_LAB_OVERRIDES, key, norm)

    def delete_manual_override(self, key: str) -> None:
        if self._rc is None:
            return
        try:
            self._rc.hdel(KEY_SWING_LAB_OVERRIDES, key)
        except Exception as exc:
            logger.debug("Failed deleting swing override %s: %s", key, exc)

    def load_recalibrations(self) -> dict[str, DetectorRecalibrationRecord]:
        if self._rc is None:
            return {}
        out: dict[str, DetectorRecalibrationRecord] = {}
        try:
            raw_map = self._rc.hgetall(KEY_SWING_LAB_RECALIBRATIONS) or {}
            for k, v in raw_map.items():
                obj = json.loads(_decode(v))
                if isinstance(obj, dict):
                    rec = DetectorRecalibrationRecord.from_dict(obj)
                    out[rec.signal_type or _decode(k)] = rec
        except Exception:
            return {}
        return out

    def record_recalibration(self, record: DetectorRecalibrationRecord) -> None:
        if self._rc is None or not record.signal_type:
            return
        try:
            self._rc.hset(
                KEY_SWING_LAB_RECALIBRATIONS,
                record.signal_type,
                json.dumps(record.to_dict(), ensure_ascii=False),
            )
            self._rc.expire(KEY_SWING_LAB_RECALIBRATIONS, 365 * 86_400)
        except Exception as exc:
            logger.debug("Failed recording swing recalibration: %s", exc)

    def append_transitions(self, transitions: Sequence[ShadowLifecycleTransition]) -> None:
        if self._rc is None or not transitions:
            return
        try:
            pipe = self._rc.pipeline()
            for tr in transitions:
                pipe.lpush(KEY_SWING_LAB_TRANSITIONS, json.dumps(tr.to_dict(), ensure_ascii=False))
            pipe.ltrim(KEY_SWING_LAB_TRANSITIONS, 0, _MAX_TRANSITIONS - 1)
            pipe.expire(KEY_SWING_LAB_TRANSITIONS, _TRANSITIONS_TTL_SECONDS)
            pipe.execute()
        except Exception as exc:
            logger.debug("Failed appending swing transitions: %s", exc)

    def list_recent_transitions(self, *, limit: int = 25) -> tuple[ShadowLifecycleTransition, ...]:
        if self._rc is None:
            return ()
        try:
            items = self._rc.lrange(KEY_SWING_LAB_TRANSITIONS, 0, max(0, limit - 1)) or []
        except Exception:
            return ()
        out: list[ShadowLifecycleTransition] = []
        for raw in items:
            try:
                obj = json.loads(_decode(raw))
                if isinstance(obj, dict):
                    out.append(ShadowLifecycleTransition.from_dict(obj))
            except Exception:
                continue
        return tuple(out)

    def is_forward_seen(self, dedupe_key: str) -> bool:
        if self._rc is None:
            return False
        try:
            return bool(self._rc.sismember(KEY_SWING_LAB_FORWARD_SEEN, dedupe_key))
        except Exception:
            return False

    def mark_forward_seen(self, dedupe_keys: Sequence[str]) -> None:
        if self._rc is None or not dedupe_keys:
            return
        try:
            pipe = self._rc.pipeline()
            pipe.sadd(KEY_SWING_LAB_FORWARD_SEEN, *dedupe_keys)
            pipe.expire(KEY_SWING_LAB_FORWARD_SEEN, _FORWARD_SEEN_TTL_SECONDS)
            pipe.execute()
        except Exception as exc:
            logger.debug("Failed marking forward seen keys: %s", exc)


class ClickHouseSwingLabStore:
    """HTTP ClickHouse store for ``swing_shadow_observations`` and ``swing_lab_transitions``."""

    def __init__(self, *, timeout_seconds: float = 15.0, post_fn: Any = None) -> None:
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

    def ensure_tables(self, *, force: bool = False) -> bool:
        try:
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            cache_key = f"{ch_url}|{ch_db}|swing_lab"
            if not force and cache_key in _ENSURED_DBS:
                return True
            ddl_obs = (
                f"CREATE TABLE IF NOT EXISTS {ch_db}.{_CH_OBS_TABLE} ("
                "signal_type LowCardinality(String),"
                "class_code LowCardinality(String),"
                "ticker LowCardinality(String),"
                "entry_date Date,"
                "net_pct Float64,"
                "win UInt8,"
                "tp1_hit UInt8,"
                "source LowCardinality(String),"
                "inserted_at DateTime64(3, 'UTC')"
                ") ENGINE = ReplacingMergeTree(inserted_at) "
                "ORDER BY (signal_type, class_code, ticker, entry_date, source)"
            )
            ddl_tr = (
                f"CREATE TABLE IF NOT EXISTS {ch_db}.{_CH_TR_TABLE} ("
                "signal_type LowCardinality(String),"
                "previous_mode LowCardinality(String),"
                "new_mode LowCardinality(String),"
                "action LowCardinality(String),"
                "trigger_source LowCardinality(String),"
                "reason_ru String,"
                "n UInt32,"
                "win_rate_pct Float64,"
                "net_avg_bps Float64,"
                "at_dt DateTime64(3, 'UTC')"
                ") ENGINE = MergeTree() "
                "ORDER BY (at_dt, signal_type)"
            )
            for ddl in (ddl_obs, ddl_tr):
                resp = self._post(
                    ddl.encode("utf-8"),
                    ch_url=ch_url,
                    ch_db=ch_db,
                    ch_user=ch_user,
                    ch_pass=ch_pass,
                )
                resp.raise_for_status()
            _ENSURED_DBS.add(cache_key)
        except Exception as exc:
            logger.warning("ClickHouse swing_lab ensure_tables failed: %s", exc)
            return False
        else:
            return True

    def insert_observations(
        self,
        observations: Sequence[SwingShadowObservation],
        *,
        batch_size: int = 500,
    ) -> int:
        if not observations:
            return 0
        try:
            if not self.ensure_tables():
                return 0
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            now_s = format_ch_datetime(datetime.now(tz=UTC))
            inserted = 0
            for start in range(0, len(observations), batch_size):
                chunk = observations[start : start + batch_size]
                lines = [
                    json.dumps(
                        {
                            "signal_type": obs.signal_type,
                            "class_code": obs.class_code.upper(),
                            "ticker": obs.ticker.upper(),
                            "entry_date": obs.entry_date[:10],
                            "net_pct": float(obs.net_pct),
                            "win": 1 if obs.win else 0,
                            "tp1_hit": 1 if obs.tp1_hit else 0,
                            "source": obs.source,
                            "inserted_at": now_s,
                        },
                        ensure_ascii=False,
                    )
                    for obs in chunk
                ]
                payload = (
                    f"INSERT INTO {ch_db}.{_CH_OBS_TABLE} FORMAT JSONEachRow\n"
                    + "\n".join(lines)
                    + "\n"
                )
                resp = self._post(
                    payload.encode("utf-8"),
                    ch_url=ch_url,
                    ch_db=ch_db,
                    ch_user=ch_user,
                    ch_pass=ch_pass,
                )
                resp.raise_for_status()
                inserted += len(chunk)
        except Exception as exc:
            logger.warning("ClickHouse swing_lab insert_observations failed: %s", exc)
            return 0
        else:
            return inserted

    def load_observations(self, *, days: int = 730) -> tuple[SwingShadowObservation, ...]:
        win_days = max(1, min(3650, int(days)))
        try:
            if not self.ensure_tables():
                return ()
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            query = (
                "SELECT signal_type, class_code, ticker, toString(entry_date) AS entry_date_str, "
                "net_pct, win, tp1_hit, source "
                f"FROM {ch_db}.{_CH_OBS_TABLE} FINAL "
                f"WHERE entry_date >= today() - INTERVAL {win_days} DAY "
                "ORDER BY entry_date ASC, ticker ASC "
                "FORMAT JSONEachRow"
            )
            resp = self._post(
                query.encode("utf-8"),
                ch_url=ch_url,
                ch_db=ch_db,
                ch_user=ch_user,
                ch_pass=ch_pass,
            )
            resp.raise_for_status()
            out: list[SwingShadowObservation] = []
            for line in resp.text.splitlines():
                text = line.strip()
                if not text:
                    continue
                obj = json.loads(text)
                out.append(
                    SwingShadowObservation(
                        signal_type=str(obj.get("signal_type") or ""),
                        class_code=str(obj.get("class_code") or "").upper(),
                        ticker=str(obj.get("ticker") or "").upper(),
                        entry_date=str(obj.get("entry_date_str") or obj.get("entry_date") or "")[:10],
                        net_pct=float(obj.get("net_pct") or 0.0),
                        win=bool(int(obj.get("win") or 0)),
                        tp1_hit=bool(int(obj.get("tp1_hit") or 0)),
                        source=str(obj.get("source") or "swing_baseline_backtest"),
                    )
                )
            return tuple(out)
        except Exception as exc:
            logger.warning("ClickHouse swing_lab load_observations failed: %s", exc)
            return ()

    def insert_transitions(self, transitions: Sequence[ShadowLifecycleTransition]) -> int:
        if not transitions:
            return 0
        try:
            if not self.ensure_tables():
                return 0
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            lines = []
            for tr in transitions:
                try:
                    dt = datetime.fromisoformat(str(tr.at_iso).replace("Z", "+00:00"))
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=UTC)
                except ValueError:
                    dt = datetime.now(tz=UTC)
                lines.append(
                    json.dumps(
                        {
                            "signal_type": tr.signal_type,
                            "previous_mode": tr.previous_mode,
                            "new_mode": tr.new_mode,
                            "action": tr.action,
                            "trigger_source": tr.trigger_source,
                            "reason_ru": tr.reason_ru,
                            "n": max(0, int(tr.n)),
                            "win_rate_pct": float(tr.win_rate_pct),
                            "net_avg_bps": float(tr.net_avg_bps),
                            "at_dt": format_ch_datetime(dt),
                        },
                        ensure_ascii=False,
                    )
                )
            payload = (
                f"INSERT INTO {ch_db}.{_CH_TR_TABLE} FORMAT JSONEachRow\n"
                + "\n".join(lines)
                + "\n"
            )
            resp = self._post(
                payload.encode("utf-8"),
                ch_url=ch_url,
                ch_db=ch_db,
                ch_user=ch_user,
                ch_pass=ch_pass,
            )
            resp.raise_for_status()
            return len(transitions)
        except Exception as exc:
            logger.warning("ClickHouse swing_lab insert_transitions failed: %s", exc)
            return 0
