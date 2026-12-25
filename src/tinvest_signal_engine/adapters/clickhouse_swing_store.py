"""Durable ClickHouse store for SWING signal lifecycles and performance statistics."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import Any

import httpx

from tinvest_signal_engine.adapters.clickhouse_global_venues import (
    clickhouse_http_config,
    format_ch_datetime,
)
from tinvest_signal_engine.domain.swing_lifecycle import (
    SwingOutcomeRecord,
    SwingStatsSummary,
    aggregate_swing_stats,
)

logger = logging.getLogger(__name__)

_TABLE_NAME = "swing_signal_outcomes"
_ENSURED_DBS: set[str] = set()


def _parse_ch_dt(raw: object) -> datetime | None:
    if raw is None or raw == "":
        return None
    text = str(raw).strip()
    if not text:
        return None
    normalized = text.replace(" ", "T")
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


class ClickHouseSwingStore:
    """HTTP ClickHouse store for ``swing_signal_outcomes`` (ReplacingMergeTree)."""

    def __init__(
        self,
        *,
        timeout_seconds: float = 10.0,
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
                f"CREATE TABLE IF NOT EXISTS {ch_db}.{_TABLE_NAME} ("
                "signal_id String,"
                "ticker LowCardinality(String),"
                "instrument_id LowCardinality(String),"
                "signal_type LowCardinality(String),"
                "direction LowCardinality(String),"
                "entry_price Float64,"
                "stop_price Float64,"
                "tp1_price Float64,"
                "tp2_price Float64,"
                "potential_pct Float64,"
                "confluence_score UInt8,"
                "opened_at DateTime64(3, 'UTC'),"
                "status LowCardinality(String),"
                "tp1_hit UInt8,"
                "exit_price Float64,"
                "realized_return_pct Float64,"
                "mfe_pct Float64,"
                "mae_pct Float64,"
                "holding_hours Float64,"
                "closed_at Nullable(DateTime64(3, 'UTC')),"
                "updated_at DateTime64(3, 'UTC'),"
                "message_id Nullable(Int64)"
                ") ENGINE = ReplacingMergeTree(updated_at) "
                "PARTITION BY toYYYYMM(opened_at) "
                "ORDER BY (signal_id) "
                "TTL toDateTime(opened_at) + INTERVAL 365 DAY"
            )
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
            logger.warning("ClickHouse swing ensure_table failed: %s", exc)
            return False
        else:
            return True

    def upsert_outcome(self, record: SwingOutcomeRecord) -> bool:
        try:
            if not self.ensure_table():
                return False
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            row = {
                "signal_id": record.signal_id,
                "ticker": record.ticker,
                "instrument_id": record.instrument_id,
                "signal_type": record.signal_type,
                "direction": record.direction,
                "entry_price": float(record.entry_price),
                "stop_price": float(record.stop_price),
                "tp1_price": float(record.tp1_price),
                "tp2_price": float(record.tp2_price),
                "potential_pct": float(record.potential_pct),
                "confluence_score": max(0, min(255, int(record.confluence_score))),
                "opened_at": format_ch_datetime(record.opened_at),
                "status": record.status,
                "tp1_hit": 1 if record.tp1_hit else 0,
                "exit_price": float(record.exit_price),
                "realized_return_pct": float(record.realized_return_pct),
                "mfe_pct": float(record.mfe_pct),
                "mae_pct": float(record.mae_pct),
                "holding_hours": float(record.holding_hours),
                "closed_at": format_ch_datetime(record.closed_at) if record.closed_at is not None else None,
                "updated_at": format_ch_datetime(record.updated_at),
                "message_id": int(record.message_id) if record.message_id is not None else None,
            }
            payload = (
                f"INSERT INTO {ch_db}.{_TABLE_NAME} FORMAT JSONEachRow\n"
                + json.dumps(row, ensure_ascii=False)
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
        except Exception as exc:
            logger.warning("ClickHouse swing upsert_outcome failed for %s: %s", record.signal_id, exc)
            return False
        else:
            return True

    def load_recent_outcomes(
        self,
        *,
        days: int = 30,
        limit: int = 500,
    ) -> tuple[SwingOutcomeRecord, ...]:
        win_days = max(1, min(365, int(days)))
        safe_limit = max(1, min(2000, int(limit)))
        try:
            if not self.ensure_table():
                return ()
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            query = (
                "SELECT signal_id, ticker, instrument_id, signal_type, direction, "
                "entry_price, stop_price, tp1_price, tp2_price, potential_pct, "
                "confluence_score, opened_at, status, tp1_hit, exit_price, "
                "realized_return_pct, mfe_pct, mae_pct, holding_hours, closed_at, "
                "updated_at, message_id "
                f"FROM {ch_db}.{_TABLE_NAME} FINAL "
                f"WHERE opened_at >= now() - INTERVAL {win_days} DAY "
                f"ORDER BY opened_at DESC LIMIT {safe_limit} "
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
            out: list[SwingOutcomeRecord] = []
            for line in resp.text.splitlines():
                text = line.strip()
                if not text:
                    continue
                obj = json.loads(text)
                opened_dt = _parse_ch_dt(obj.get("opened_at")) or datetime.now(tz=UTC)
                updated_dt = _parse_ch_dt(obj.get("updated_at")) or opened_dt
                closed_dt = _parse_ch_dt(obj.get("closed_at"))
                raw_mid = obj.get("message_id")
                out.append(
                    SwingOutcomeRecord(
                        signal_id=str(obj.get("signal_id") or ""),
                        ticker=str(obj.get("ticker") or ""),
                        instrument_id=str(obj.get("instrument_id") or ""),
                        signal_type=str(obj.get("signal_type") or ""),
                        direction=str(obj.get("direction") or "long"),
                        entry_price=float(obj.get("entry_price") or 0.0),
                        stop_price=float(obj.get("stop_price") or 0.0),
                        tp1_price=float(obj.get("tp1_price") or 0.0),
                        tp2_price=float(obj.get("tp2_price") or 0.0),
                        potential_pct=float(obj.get("potential_pct") or 0.0),
                        confluence_score=int(obj.get("confluence_score") or 0),
                        opened_at=opened_dt,
                        status=str(obj.get("status") or "OPEN"),
                        tp1_hit=bool(int(obj.get("tp1_hit") or 0)),
                        exit_price=float(obj.get("exit_price") or 0.0),
                        realized_return_pct=float(obj.get("realized_return_pct") or 0.0),
                        mfe_pct=float(obj.get("mfe_pct") or 0.0),
                        mae_pct=float(obj.get("mae_pct") or 0.0),
                        holding_hours=float(obj.get("holding_hours") or 0.0),
                        closed_at=closed_dt,
                        updated_at=updated_dt,
                        message_id=int(raw_mid) if raw_mid is not None else None,
                    )
                )
            return tuple(out)
        except Exception as exc:
            logger.warning("ClickHouse swing load_recent_outcomes failed: %s", exc)
            return ()

    def fetch_summary(self, *, days: int = 30) -> SwingStatsSummary:
        records = self.load_recent_outcomes(days=days)
        return aggregate_swing_stats(records, days=days)
