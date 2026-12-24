"""ClickHouse adapter for 1-minute global venue snapshots and rolling basis history."""

from __future__ import annotations

import json
import logging
import os
import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import httpx

from tinvest_signal_engine.config import load_secret
from tinvest_signal_engine.domain.global_venues import (
    BasisHistoryStats,
    CrossVenueSnapshot,
    ExternalVenueQuote,
    compute_basis_history_stats,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

_SAFE_DB_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SAFE_SYMBOL_RE = re.compile(r"^[A-Za-z0-9:._!-]{1,40}$")
_TABLE_NAME = "global_venue_snapshots_1m"
_ENSURED_DBS: set[str] = set()


def clickhouse_http_config() -> tuple[str, str, str, str]:
    """Return ``(url, database, username, password)`` for HTTP ClickHouse calls."""
    ch_url = (os.getenv("CLICKHOUSE_HTTP_URL") or "http://clickhouse:8123").strip()
    ch_db = (os.getenv("CLICKHOUSE_DATABASE") or os.getenv("CLICKHOUSE_DB") or "signal_engine").strip()
    if not _SAFE_DB_RE.fullmatch(ch_db):
        raise ValueError(f"Unsafe ClickHouse database identifier: {ch_db!r}")
    ch_user = (os.getenv("CLICKHOUSE_USERNAME") or os.getenv("CLICKHOUSE_USER") or "investment_signals").strip()
    ch_pass = (
        os.getenv("CLICKHOUSE_PASSWORD")
        or load_secret("CLICKHOUSE_PASSWORD", service_name="delivery_worker")
        or ""
    ).strip()
    return ch_url, ch_db, ch_user, ch_pass


_ch_config = clickhouse_http_config


def format_ch_datetime(value: str | datetime) -> str:
    """Format ISO timestamp string or datetime as UTC ClickHouse DateTime64(3) literal."""
    dt: datetime | None = None
    if isinstance(value, datetime):
        dt = value
    elif value:
        try:
            dt = datetime.fromisoformat(value)
        except ValueError:
            dt = None
    if dt is None:
        dt = datetime.now(tz=UTC)
    elif dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    else:
        dt = dt.astimezone(UTC)
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


_format_ch_dt = format_ch_datetime


def build_snapshot_rows(
    quotes: Sequence[ExternalVenueQuote],
    snapshot: CrossVenueSnapshot,
) -> list[dict[str, object]]:
    """Build JSONEachRow payloads for comparisons plus unmatched external venue quotes."""
    captured_at = _format_ch_dt(snapshot.updated_at)
    quote_by_key = {(q.venue, q.symbol): q for q in quotes}
    matched_keys: set[tuple[str, str]] = set()
    rows: list[dict[str, object]] = []

    for comp in snapshot.comparisons:
        key = (comp.venue, comp.external_symbol)
        matched_keys.add(key)
        q = quote_by_key.get(key)
        rows.append(
            {
                "captured_at": captured_at,
                "venue": comp.venue,
                "symbol": comp.external_symbol,
                "asset_group": comp.asset_group,
                "local_ticker": comp.local_ticker,
                "external_price": comp.external_price,
                "local_price": comp.local_price,
                "basis_bps": comp.basis_bps,
                "anchor_price": comp.anchor_price,
                "anchor_label": comp.anchor_label,
                "change_pct": q.change_pct if q is not None else None,
                "change_1m_pct": q.change_1m_pct if q is not None else None,
                "change_5m_pct": q.change_5m_pct if q is not None else None,
                "obi_top5": comp.obi_top5,
                "tape_buy_ratio_pct": comp.tape_buy_ratio_pct,
                "funding_rate_bps": comp.funding_rate_bps,
                "open_interest_usd": q.open_interest_usd if q is not None else None,
                "vwap": comp.vwap,
            }
        )

    rows.extend(
        {
            "captured_at": _format_ch_dt(q.captured_at or snapshot.updated_at),
            "venue": q.venue,
            "symbol": q.symbol,
            "asset_group": q.asset_group,
            "local_ticker": "",
            "external_price": q.price,
            "local_price": 0.0,
            "basis_bps": None,
            "anchor_price": q.official_close or q.price,
            "anchor_label": q.venue,
            "change_pct": q.change_pct,
            "change_1m_pct": q.change_1m_pct,
            "change_5m_pct": q.change_5m_pct,
            "obi_top5": q.orderbook.obi_top5 if q.orderbook is not None else None,
            "tape_buy_ratio_pct": q.tape.buy_ratio_pct if q.tape is not None else None,
            "funding_rate_bps": q.funding_rate_bps,
            "open_interest_usd": q.open_interest_usd,
            "vwap": q.vwap,
        }
        for q in quotes
        if (q.venue, q.symbol) not in matched_keys and q.price > 0
    )
    return rows


class ClickHouseGlobalVenueStore:
    """Fail-open HTTP ClickHouse store for ``global_venue_snapshots_1m``."""

    def __init__(
        self,
        *,
        timeout_seconds: float = 10.0,
        post_fn: Any = None,
    ) -> None:
        self._timeout = timeout_seconds
        self._post_fn = post_fn

    def _post(self, content: bytes, *, ch_url: str, ch_db: str, ch_user: str, ch_pass: str) -> httpx.Response:
        if self._post_fn is not None:
            return self._post_fn(
                ch_url.rstrip("/"),
                params={"database": ch_db},
                content=content,
                auth=(ch_user, ch_pass),
                timeout=self._timeout,
                trust_env=False,
            )
        return httpx.post(
            ch_url.rstrip("/"),
            params={"database": ch_db},
            content=content,
            auth=(ch_user, ch_pass),
            timeout=self._timeout,
            trust_env=False,
        )

    def ensure_table(self, *, force: bool = False) -> bool:
        try:
            ch_url, ch_db, ch_user, ch_pass = _ch_config()
            cache_key = f"{ch_url}|{ch_db}"
            if not force and cache_key in _ENSURED_DBS:
                return True
            ddl = (
                f"CREATE TABLE IF NOT EXISTS {ch_db}.{_TABLE_NAME} ("
                "captured_at DateTime64(3, 'UTC'),"
                "venue LowCardinality(String),"
                "symbol LowCardinality(String),"
                "asset_group LowCardinality(String),"
                "local_ticker LowCardinality(String),"
                "external_price Float64,"
                "local_price Float64,"
                "basis_bps Nullable(Float64),"
                "anchor_price Nullable(Float64),"
                "anchor_label LowCardinality(String),"
                "change_pct Nullable(Float64),"
                "change_1m_pct Nullable(Float64),"
                "change_5m_pct Nullable(Float64),"
                "obi_top5 Nullable(Float64),"
                "tape_buy_ratio_pct Nullable(Float64),"
                "funding_rate_bps Nullable(Float64),"
                "open_interest_usd Nullable(Float64),"
                "vwap Nullable(Float64)"
                ") ENGINE = MergeTree() "
                "PARTITION BY toYYYYMM(captured_at) "
                "ORDER BY (venue, symbol, local_ticker, captured_at) "
                "TTL toDateTime(captured_at) + INTERVAL 90 DAY "
                "SETTINGS index_granularity = 8192"
            )
            resp = self._post(ddl.encode("utf-8"), ch_url=ch_url, ch_db=ch_db, ch_user=ch_user, ch_pass=ch_pass)
            resp.raise_for_status()
            _ENSURED_DBS.add(cache_key)
        except Exception as exc:
            logger.debug("ClickHouse ensure_table(%s) failed: %s", _TABLE_NAME, exc)
            return False
        else:
            return True

    def insert_snapshot(
        self,
        quotes: Sequence[ExternalVenueQuote],
        snapshot: CrossVenueSnapshot,
    ) -> int:
        rows = build_snapshot_rows(quotes, snapshot)
        if not rows:
            return 0
        try:
            if not self.ensure_table():
                return 0
            ch_url, ch_db, ch_user, ch_pass = _ch_config()
            header = f"INSERT INTO {ch_db}.{_TABLE_NAME} FORMAT JSONEachRow\n"
            body = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n"
            resp = self._post(
                (header + body).encode("utf-8"),
                ch_url=ch_url,
                ch_db=ch_db,
                ch_user=ch_user,
                ch_pass=ch_pass,
            )
            resp.raise_for_status()
            return len(rows)
        except Exception as exc:
            logger.debug("ClickHouse insert_snapshot(%s) failed: %s", _TABLE_NAME, exc)
            return 0

    def query_rolling_basis_stats(self, *, lookback_hours: int = 72) -> dict[str, BasisHistoryStats]:
        safe_hours = max(1, min(int(lookback_hours), 720))
        try:
            if not self.ensure_table():
                return {}
            ch_url, ch_db, ch_user, ch_pass = _ch_config()
            sql = (
                f"SELECT local_ticker, groupArray(basis_bps) AS vals "
                f"FROM {ch_db}.{_TABLE_NAME} "
                f"WHERE captured_at >= now() - INTERVAL {safe_hours} HOUR "
                f"AND local_ticker != '' AND basis_bps IS NOT NULL "
                f"GROUP BY local_ticker FORMAT JSONEachRow"
            )
            resp = self._post(sql.encode("utf-8"), ch_url=ch_url, ch_db=ch_db, ch_user=ch_user, ch_pass=ch_pass)
            resp.raise_for_status()
            stats: dict[str, BasisHistoryStats] = {}
            for line in resp.text.splitlines():
                if not line.strip():
                    continue
                rec = json.loads(line)
                ticker = str(rec.get("local_ticker") or "").upper()
                vals = rec.get("vals")
                if not ticker or not isinstance(vals, list):
                    continue
                parsed = compute_basis_history_stats(
                    ticker,
                    [float(v) for v in vals if v is not None],
                )
                if parsed is not None:
                    stats[ticker] = parsed
        except Exception as exc:
            logger.debug("ClickHouse query_rolling_basis_stats failed: %s", exc)
            return {}
        else:
            return stats

    def query_symbol_ohlc_bars(
        self,
        venue: str,
        symbol: str,
        *,
        hours: int = 24,
        bucket_minutes: int = 5,
    ) -> list[tuple[int, float, float, float, float, float]]:
        """Query OHLC bars for one ``(venue, symbol)`` using the primary-key prefix."""
        clean_venue = (venue or "").strip()
        clean_symbol = (symbol or "").strip()
        if not _SAFE_SYMBOL_RE.fullmatch(clean_venue) or not _SAFE_SYMBOL_RE.fullmatch(clean_symbol):
            return []
        safe_hours = max(1, min(int(hours), 240))
        safe_bm = max(1, min(int(bucket_minutes), 120))
        try:
            if not self.ensure_table():
                return []
            ch_url, ch_db, ch_user, ch_pass = _ch_config()
            sql = (
                "SELECT "
                f"toUnixTimestamp(toStartOfInterval(captured_at, INTERVAL {safe_bm} MINUTE)) AS ts_sec, "
                "argMin(external_price, captured_at) AS open_px, "
                "max(external_price) AS high_px, "
                "min(external_price) AS low_px, "
                "argMax(external_price, captured_at) AS close_px "
                f"FROM {ch_db}.{_TABLE_NAME} "
                f"WHERE venue = '{clean_venue}' AND symbol = '{clean_symbol}' "
                f"AND captured_at >= now() - INTERVAL {safe_hours} HOUR "
                "AND external_price > 0 "
                "GROUP BY ts_sec "
                "ORDER BY ts_sec ASC "
                "FORMAT JSONEachRow"
            )
            resp = self._post(sql.encode("utf-8"), ch_url=ch_url, ch_db=ch_db, ch_user=ch_user, ch_pass=ch_pass)
            resp.raise_for_status()
            bars: list[tuple[int, float, float, float, float, float]] = []
            for line in resp.text.splitlines():
                if not line.strip():
                    continue
                rec = json.loads(line)
                ts_sec = int(rec.get("ts_sec") or 0)
                o = float(rec.get("open_px") or 0.0)
                h = float(rec.get("high_px") or 0.0)
                lo = float(rec.get("low_px") or 0.0)
                c = float(rec.get("close_px") or 0.0)
                if ts_sec > 0 and c > 0:
                    bars.append((ts_sec, o if o > 0 else c, h if h > 0 else c, lo if lo > 0 else c, c, 0.0))
        except Exception as exc:
            logger.debug("ClickHouse query_symbol_ohlc_bars(%s, %s) failed: %s", clean_venue, clean_symbol, exc)
            return []
        else:
            return bars
