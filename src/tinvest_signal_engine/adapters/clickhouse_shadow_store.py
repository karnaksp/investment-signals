"""ClickHouse persistence for shadow live events and historical backtest observations."""

from __future__ import annotations

import json
import logging
import re
from typing import TYPE_CHECKING, Any

import httpx

from tinvest_signal_engine.adapters.clickhouse_global_venues import (
    clickhouse_http_config,
    format_ch_datetime,
)

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping, Sequence

logger = logging.getLogger(__name__)

_EVENTS_TABLE = "shadow_live_events"
_OBS_TABLE = "shadow_observations"
_SAFE_TOKEN_RE = re.compile(r"[^A-Za-z0-9_]")
_ENSURED_DBS: set[str] = set()


def _sanitize_ident_list(values: Collection[str]) -> list[str]:
    cleaned = [_SAFE_TOKEN_RE.sub("", str(v or "")) for v in values]
    return [c for c in cleaned if c]


class ClickHouseShadowStore:
    """HTTP ClickHouse store for ``shadow_live_events`` and ``shadow_observations``."""

    def __init__(
        self,
        *,
        timeout_seconds: float = 15.0,
        post_fn: Any = None,
    ) -> None:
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
        extra_params: dict[str, str] | None = None,
    ) -> httpx.Response:
        params: dict[str, str] = {"database": ch_db}
        if extra_params:
            params.update(extra_params)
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
            cache_key = f"{ch_url}|{ch_db}"
            if not force and cache_key in _ENSURED_DBS:
                return True
            ddl_events = (
                f"CREATE TABLE IF NOT EXISTS {ch_db}.{_EVENTS_TABLE} ("
                "at DateTime64(3, 'UTC'),"
                "signal_type LowCardinality(String),"
                "ticker LowCardinality(String),"
                "entry_price Float64,"
                "detail String,"
                "effective_mode LowCardinality(String)"
                ") ENGINE = MergeTree() "
                "PARTITION BY toYYYYMM(at) "
                "ORDER BY (signal_type, ticker, at) "
                "TTL toDateTime(at) + INTERVAL 180 DAY"
            )
            ddl_obs = (
                f"CREATE TABLE IF NOT EXISTS {ch_db}.{_OBS_TABLE} ("
                "observed_at DateTime64(3, 'UTC'),"
                "signal_type LowCardinality(String),"
                "ticker LowCardinality(String),"
                "horizon_minutes UInt16,"
                "gross_return_bps Float64,"
                "cost_bps Float64,"
                "regime LowCardinality(String),"
                "source LowCardinality(String),"
                "run_id String"
                ") ENGINE = MergeTree() "
                "PARTITION BY toYYYYMM(observed_at) "
                "ORDER BY (signal_type, observed_at) "
                "TTL toDateTime(observed_at) + INTERVAL 120 DAY"
            )
            for ddl in (ddl_events, ddl_obs):
                resp = self._post(ddl.encode("utf-8"), ch_url=ch_url, ch_db=ch_db, ch_user=ch_user, ch_pass=ch_pass)
                resp.raise_for_status()
            _ENSURED_DBS.add(cache_key)
        except Exception as exc:
            logger.warning("ClickHouse shadow ensure_tables failed: %s", exc)
            return False
        else:
            return True

    def insert_live_events(self, events: Sequence[Mapping[str, object]]) -> int:
        if not events:
            return 0
        try:
            if not self.ensure_tables():
                return 0
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            rows = [
                {
                    "at": format_ch_datetime(str(ev.get("at") or "")),
                    "signal_type": str(ev.get("signal_type") or ""),
                    "ticker": str(ev.get("ticker") or ""),
                    "entry_price": float(ev.get("entry_price") or 0.0),  # type: ignore[arg-type]
                    "detail": str(ev.get("detail") or ""),
                    "effective_mode": str(ev.get("effective_mode") or "SHADOW"),
                }
                for ev in events
            ]
            header = f"INSERT INTO {ch_db}.{_EVENTS_TABLE} FORMAT JSONEachRow\n"
            body = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n"
            resp = self._post(
                (header + body).encode("utf-8"),
                ch_url=ch_url,
                ch_db=ch_db,
                ch_user=ch_user,
                ch_pass=ch_pass,
            )
            resp.raise_for_status()
        except Exception as exc:
            logger.warning("ClickHouse insert_live_events failed: %s", exc)
            return 0
        else:
            return len(rows)

    def load_live_events(
        self,
        *,
        days: int,
        signal_types: Collection[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Load recent shadow live events; raises on HTTP/parse error so callers can distinguish failure from empty."""
        safe_days = max(1, min(int(days), 365))
        ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
        if not self.ensure_tables():
            raise RuntimeError("ClickHouse shadow tables unavailable")
        where_parts = [f"at >= now() - INTERVAL {safe_days} DAY"]
        if signal_types is not None:
            safe_types = _sanitize_ident_list(signal_types)
            if not safe_types:
                return []
            in_list = ", ".join(f"'{st}'" for st in safe_types)
            where_parts.append(f"signal_type IN ({in_list})")
        sql = (
            f"SELECT at, signal_type, ticker, entry_price, detail, effective_mode "
            f"FROM {ch_db}.{_EVENTS_TABLE} "
            f"WHERE {' AND '.join(where_parts)} "
            f"ORDER BY at DESC FORMAT JSONEachRow"
        )
        resp = self._post(sql.encode("utf-8"), ch_url=ch_url, ch_db=ch_db, ch_user=ch_user, ch_pass=ch_pass)
        resp.raise_for_status()
        return [json.loads(line) for line in resp.text.splitlines() if line.strip()]

    def replace_backtest_observations(
        self,
        rows: Sequence[Mapping[str, object]],
        *,
        source: str = "backtest",
    ) -> int:
        import uuid

        safe_source = _SAFE_TOKEN_RE.sub("", source) or "backtest"
        if not self.ensure_tables():
            raise RuntimeError("ClickHouse shadow tables unavailable")
        ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
        if not rows:
            del_sql = f"ALTER TABLE {ch_db}.{_OBS_TABLE} DELETE WHERE source = '{safe_source}'"
            del_resp = self._post(
                del_sql.encode("utf-8"),
                ch_url=ch_url,
                ch_db=ch_db,
                ch_user=ch_user,
                ch_pass=ch_pass,
                extra_params={"mutations_sync": "1"},
            )
            del_resp.raise_for_status()
            return 0
        # Atomic swap: insert new batch under a fresh run_id BEFORE deleting old rows.
        batch_run_id = _SAFE_TOKEN_RE.sub("", f"rep_{uuid.uuid4().hex[:12]}")
        payload_rows = [
            {
                "observed_at": format_ch_datetime(str(r.get("observed_at") or "")),
                "signal_type": str(r.get("signal_type") or ""),
                "ticker": str(r.get("ticker") or ""),
                "horizon_minutes": int(r.get("horizon_minutes") or 30),  # type: ignore[call-overload]
                "gross_return_bps": float(r.get("gross_return_bps") or 0.0),  # type: ignore[arg-type]
                "cost_bps": float(r.get("cost_bps") or 0.0),  # type: ignore[arg-type]
                "regime": str(r.get("regime") or "RANGE"),
                "source": safe_source,
                "run_id": batch_run_id,
            }
            for r in rows
        ]
        chunk_size = 5000
        inserted = 0
        header = f"INSERT INTO {ch_db}.{_OBS_TABLE} FORMAT JSONEachRow\n"
        for idx in range(0, len(payload_rows), chunk_size):
            chunk = payload_rows[idx : idx + chunk_size]
            body = "\n".join(json.dumps(r, ensure_ascii=False) for r in chunk) + "\n"
            resp = self._post(
                (header + body).encode("utf-8"),
                ch_url=ch_url,
                ch_db=ch_db,
                ch_user=ch_user,
                ch_pass=ch_pass,
            )
            resp.raise_for_status()
            inserted += len(chunk)
        del_sql = (
            f"ALTER TABLE {ch_db}.{_OBS_TABLE} "
            f"DELETE WHERE source = '{safe_source}' AND run_id != '{batch_run_id}'"
        )
        del_resp = self._post(
            del_sql.encode("utf-8"),
            ch_url=ch_url,
            ch_db=ch_db,
            ch_user=ch_user,
            ch_pass=ch_pass,
            extra_params={"mutations_sync": "1"},
        )
        del_resp.raise_for_status()
        return inserted

    def load_observations(
        self,
        *,
        days: int,
        signal_types: Collection[str],
    ) -> list[dict[str, Any]]:
        safe_days = max(1, min(int(days), 365))
        safe_types = _sanitize_ident_list(signal_types)
        if not safe_types:
            return []
        try:
            if not self.ensure_tables():
                return []
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            in_list = ", ".join(f"'{st}'" for st in safe_types)
            sql = (
                f"SELECT observed_at, signal_type, ticker, horizon_minutes, "
                f"gross_return_bps, cost_bps, regime, source, run_id "
                f"FROM {ch_db}.{_OBS_TABLE} "
                f"WHERE observed_at >= now() - INTERVAL {safe_days} DAY "
                f"AND signal_type IN ({in_list}) "
                f"FORMAT JSONEachRow"
            )
            resp = self._post(sql.encode("utf-8"), ch_url=ch_url, ch_db=ch_db, ch_user=ch_user, ch_pass=ch_pass)
            resp.raise_for_status()
            rows = [json.loads(line) for line in resp.text.splitlines() if line.strip()]
        except Exception as exc:
            logger.warning("ClickHouse load_observations failed: %s", exc)
            return []
        else:
            return rows
