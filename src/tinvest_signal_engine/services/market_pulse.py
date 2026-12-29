"""Lightweight ClickHouse-backed MOEX intraday stats adapter and Market Pulse refresher."""

from __future__ import annotations

import contextlib
import logging
import math
import os
import re
import threading
from datetime import UTC, date, datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

import httpx

from tinvest_signal_engine.adapters.global_quotes import YahooGlobalQuotesAdapter
from tinvest_signal_engine.adapters.moex_calendar import MoexCalendarAdapter
from tinvest_signal_engine.adapters.redis_global_venues import RedisGlobalVenueStore
from tinvest_signal_engine.adapters.redis_market_regime import (
    InMemoryMarketRegimeStore,
    RedisMarketRegimeStore,
)
from tinvest_signal_engine.application.market_regime import (
    GlobalQuoteProviderPort,
    MarketRegimeStorePort,
    MarketRegimeUseCase,
    MoexIntradayStatsPort,
)
from tinvest_signal_engine.domain.futures_expiration import (
    is_expired_quarterly_forts_contract,
)
from tinvest_signal_engine.domain.market_regime import (
    GlobalQuote,
    MarketRegimeSnapshot,
    apply_commodity_spot_overlay,
    is_moex_holiday,
)
from tinvest_signal_engine.domain.moex_analytics_views import (
    _resolve_expiry_sort_key,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)


def _last_moex_trading_day(day: date) -> date:
    """Walk back from ``day`` to the most recent non-weekend, non-holiday MOEX day."""
    cur = day
    for _ in range(14):
        if cur.weekday() < 5 and not is_moex_holiday(cur):
            return cur
        cur -= timedelta(days=1)
    return cur


def _intraday_ticker_variants(clean: str) -> tuple[str, ...]:
    """Return index-safe ticker variants including mixed-case Si/Eu and perpA contracts."""
    out: list[str] = [clean]
    if len(clean) >= 2 and clean[:2] in ("SI", "EU"):
        mixed = f"{clean[0]}{clean[1].lower()}{clean[2:]}"
        if mixed not in out:
            out.append(mixed)
    if len(clean) > 5 and clean.endswith("PERPA"):
        perpa = f"{clean[:-5]}perpA"
        if perpa not in out:
            out.append(perpa)
    return tuple(out)


def _pick_front_future_change(
    changes: dict[str, float],
    prefixes: tuple[str, ...],
    *,
    ref_day: date,
) -> float | None:
    """Pick chronological active front-month SPBFUT % change, skipping expired quarterlies."""
    candidates: list[tuple[tuple[int, int], str, float]] = []
    for key, pct in changes.items():
        ku = key.upper()
        if not ku.endswith("_SPBFUT"):
            continue
        sym = ku.split("_", 1)[0]
        if not sym.startswith(prefixes):
            continue
        if is_expired_quarterly_forts_contract(ku, today=ref_day):
            continue
        sort_key = _resolve_expiry_sort_key(sym, ref_day=ref_day) or (9999, 99)
        candidates.append((sort_key, ku, pct))
    if not candidates:
        return None
    candidates.sort(key=lambda item: (item[0], item[1]))
    return candidates[0][2]


_SAFE_CH_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class ClickHouseMoexStatsAdapter(MoexIntradayStatsPort):
    """Computes IMOEX, FX, breadth, and average spread directly from ClickHouse."""

    def __init__(
        self,
        *,
        base_url: str,
        database: str = "signal_engine",
        username: str = "investment_signals",
        password: str = "",
        timeout_seconds: float = 15.0,
    ) -> None:
        if not _SAFE_CH_IDENT_RE.fullmatch(database):
            raise ValueError(f"Invalid ClickHouse database identifier: {database!r}")
        self._base_url = base_url.rstrip("/")
        self._database = database
        self._username = username
        self._password = password
        self._timeout_seconds = float(timeout_seconds)
        self._client = httpx.Client(timeout=self._timeout_seconds, trust_env=False)

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._client.close()

    def _query_json(self, sql: str, *, timeout_seconds: float | None = None) -> list[dict[str, Any]]:
        eff_timeout = float(timeout_seconds if timeout_seconds is not None else self._timeout_seconds)
        resp = self._client.post(
            self._base_url,
            params={
                "database": self._database,
                "cancel_http_readonly_queries_on_client_close": "1",
                "max_execution_time": str(max(1, math.ceil(eff_timeout))),
            },
            content=f"{sql} FORMAT JSONEachRow".encode(),
            auth=(self._username, self._password),
            timeout=eff_timeout,
        )
        if resp.status_code != 200:
            return []
        import json

        rows: list[dict[str, Any]] = []
        for raw_line in resp.text.splitlines():
            line = raw_line.strip()
            if line:
                rows.append(json.loads(line))
        return rows

    def fetch_stats(self, *, at: datetime) -> dict[str, float | None]:
        if at.tzinfo is None:
            at = at.replace(tzinfo=UTC)
        msk_tz = timezone(timedelta(hours=3))
        msk_now = at.astimezone(msk_tz)
        target_day = _last_moex_trading_day(msk_now.date())

        def _query_day(day_obj) -> list[dict[str, Any]]:
            day_str = day_obj.strftime("%Y-%m-%d")
            day_start_utc = (datetime(day_obj.year, day_obj.month, day_obj.day, tzinfo=msk_tz) - timedelta(hours=1)).astimezone(UTC)
            since = day_start_utc.strftime("%Y-%m-%d %H:%M:%S")
            since_date = day_start_utc.strftime("%Y-%m-%d")
            sql = f"""
            SELECT
                instrument_id,
                argMin(px, event_at) AS first_mid,
                argMax(px, event_at) AS last_mid,
                avg(spread_bps) AS avg_spread
            FROM (
                SELECT
                    instrument_id,
                    event_at,
                    if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
                       (toFloat64(bid_price) + toFloat64(ask_price)) / 2.0,
                       if(last_price > 0, toFloat64(last_price), toFloat64(trade_price))) AS px,
                    if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
                       ((toFloat64(ask_price) - toFloat64(bid_price)) / ((toFloat64(bid_price) + toFloat64(ask_price)) / 2.0)) * 10000.0,
                       NULL) AS spread_bps
                FROM {self._database}.market_reference_ticks
                WHERE toDate(event_at) >= toDate('{since_date}')
                  AND event_at >= toDateTime('{since}')
                  AND toDate(event_at, 'Europe/Moscow') = toDate('{day_str}')
            )
            WHERE px > 0
            GROUP BY instrument_id
            HAVING first_mid > 0 AND last_mid > 0
            """
            return self._query_json(sql)

        try:
            rows = _query_day(target_day)
            if not rows:
                prev_day = _last_moex_trading_day(target_day - timedelta(days=1))
                if prev_day != target_day:
                    rows = _query_day(prev_day)
        except Exception as exc:
            logger.debug("ClickHouse MOEX stats unavailable: %s", exc)
            return {}
        if not rows:
            return {}

        changes: dict[str, float] = {}
        equity_changes: list[float] = []
        spreads: list[float] = []
        for row in rows:
            inst = str(row.get("instrument_id") or "").upper()
            first = float(row.get("first_mid") or 0.0)
            last = float(row.get("last_mid") or 0.0)
            if first <= 0 or last <= 0:
                continue
            pct = ((last - first) / first) * 100.0
            changes[inst] = pct
            if inst.endswith("_TQBR"):
                equity_changes.append(pct)
                sp = row.get("avg_spread")
                if sp is not None and float(sp) > 0:
                    spreads.append(float(sp))

        imoex_pct = _pick_front_future_change(changes, ("MX", "MM"), ref_day=target_day)
        if imoex_pct is None and equity_changes:
            imoex_pct = sum(equity_changes) / len(equity_changes)

        rub_pct = None
        for prefix in ("SI", "CR"):
            rub_pct = _pick_front_future_change(changes, (prefix,), ref_day=target_day)
            if rub_pct is not None:
                break

        breadth = (
            sum(1 for c in equity_changes if c > 0) / len(equity_changes)
            if equity_changes
            else None
        )
        avg_spread = (sum(spreads) / len(spreads)) if spreads else None
        return {
            "imoex_change_pct": imoex_pct,
            "rub_change_pct": rub_pct,
            "breadth_advancing_ratio": breadth,
            "avg_spread_bps": avg_spread,
        }

    def fetch_latest_prices(
        self,
        *,
        at: datetime | None = None,
        lookback_hours: int = 144,
        min_instruments: int = 60,
    ) -> dict[str, dict[str, float]]:
        now = at or datetime.now(tz=UTC)
        if now.tzinfo is None:
            now = now.replace(tzinfo=UTC)
        msk_tz = timezone(timedelta(hours=3))
        msk_now = now.astimezone(msk_tz)
        day_str = msk_now.strftime("%Y-%m-%d")
        day_start_utc = (
            datetime(msk_now.year, msk_now.month, msk_now.day, tzinfo=msk_tz)
            - timedelta(hours=1)
        ).astimezone(UTC)
        since_day = day_start_utc.strftime("%Y-%m-%d %H:%M:%S")
        since_5m = (now - timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S")
        since_30m = (now - timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:%S")
        since_60m = (now - timedelta(minutes=60)).strftime("%Y-%m-%d %H:%M:%S")

        def _parse_rows(rows: list[dict[str, Any]], target: dict[str, dict[str, float]], *, overwrite: bool) -> None:
            for row in rows:
                inst = str(row.get("instrument_id") or "").upper()
                if not inst or (not overwrite and inst in target):
                    continue
                last_px = float(row.get("last_px") or 0.0)
                first_px = float(row.get("first_px") or 0.0)
                px_5m = float(row.get("px_5m_ago") or 0.0)
                if last_px <= 0:
                    continue
                chg_24h = ((last_px - first_px) / first_px) * 100.0 if first_px > 0 else 0.0
                chg_5m = ((last_px - px_5m) / px_5m) * 100.0 if px_5m > 0 else 0.0
                entry: dict[str, float] = {
                    "last": round(last_px, 6),
                    "change_pct": round(chg_24h, 3),
                    "change_5m_pct": round(chg_5m, 3),
                }
                for key in ("px_30m_ago", "px_60m_ago", "ticks_5m", "ticks_60m", "spread_bps", "main_vwap", "morning_hi", "morning_lo", "orb_hi", "orb_lo", "orb_ticks"):
                    raw_val = row.get(key)
                    if raw_val is None:
                        continue
                    try:
                        val = float(raw_val)
                    except (TypeError, ValueError):
                        continue
                    if val >= 0:
                        if key in {"morning_lo", "orb_lo"} and val > 1e17:
                            continue
                        if key in {"px_30m_ago", "px_60m_ago", "main_vwap", "morning_hi", "morning_lo", "orb_hi", "orb_lo"} and val <= 0:
                            continue
                        if key == "orb_ticks":
                            entry["orb_avg_ticks_5m"] = round(val / 6.0, 2)
                        else:
                            entry[key] = round(val, 6) if key != "spread_bps" else round(val, 2)
                target[inst] = entry

        def _build_sql(where_clause: str) -> str:
            return f"""
            SELECT
                instrument_id,
                argMin(px, event_at) AS first_px,
                argMax(px, event_at) AS last_px,
                argMinIf(px, event_at, event_at >= toDateTime('{since_5m}')) AS px_5m_ago,
                argMinIf(px, event_at, event_at >= toDateTime('{since_30m}')) AS px_30m_ago,
                argMinIf(px, event_at, event_at >= toDateTime('{since_60m}')) AS px_60m_ago,
                countIf(event_at >= toDateTime('{since_5m}')) AS ticks_5m,
                countIf(event_at >= toDateTime('{since_60m}')) AS ticks_60m,
                avgIf(spread_bps, spread_bps >= 0 AND spread_bps <= 200 AND event_at >= toDateTime('{since_5m}')) AS spread_bps,
                avgIf(px, toHour(toTimezone(event_at, 'Europe/Moscow')) >= 10 AND (toHour(toTimezone(event_at, 'Europe/Moscow')) < 18 OR (toHour(toTimezone(event_at, 'Europe/Moscow')) = 18 AND toMinute(toTimezone(event_at, 'Europe/Moscow')) <= 45))) AS main_vwap,
                maxIf(px, toHour(toTimezone(event_at, 'Europe/Moscow')) >= 7 AND toHour(toTimezone(event_at, 'Europe/Moscow')) < 10) AS morning_hi,
                minIf(px, toHour(toTimezone(event_at, 'Europe/Moscow')) >= 7 AND toHour(toTimezone(event_at, 'Europe/Moscow')) < 10) AS morning_lo,
                maxIf(px, toHour(toTimezone(event_at, 'Europe/Moscow')) = 10 AND toMinute(toTimezone(event_at, 'Europe/Moscow')) < 30) AS orb_hi,
                minIf(px, toHour(toTimezone(event_at, 'Europe/Moscow')) = 10 AND toMinute(toTimezone(event_at, 'Europe/Moscow')) < 30) AS orb_lo,
                countIf(toHour(toTimezone(event_at, 'Europe/Moscow')) = 10 AND toMinute(toTimezone(event_at, 'Europe/Moscow')) < 30) AS orb_ticks
            FROM (
                SELECT
                    instrument_id,
                    event_at,
                    if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
                       (toFloat64(bid_price) + toFloat64(ask_price)) / 2.0,
                       if(last_price > 0, toFloat64(last_price), toFloat64(trade_price))) AS px,
                    if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
                       ((toFloat64(ask_price) - toFloat64(bid_price)) / ((toFloat64(bid_price) + toFloat64(ask_price)) / 2.0)) * 10000.0,
                       -1.0) AS spread_bps
                FROM {self._database}.market_reference_ticks
                WHERE {where_clause}
            )
            WHERE px > 0
            GROUP BY instrument_id
            HAVING last_px > 0
            """

        def _build_latest_day_fallback_sql(where_clause: str) -> str:
            return f"""
            SELECT
                instrument_id,
                argMax(d_first_px, d) AS first_px,
                argMax(d_last_px, d) AS last_px,
                argMax(d_px_5m_ago, d) AS px_5m_ago,
                argMax(d_px_30m_ago, d) AS px_30m_ago,
                argMax(d_px_60m_ago, d) AS px_60m_ago,
                argMax(d_ticks_5m, d) AS ticks_5m,
                argMax(d_ticks_60m, d) AS ticks_60m,
                argMax(d_spread_bps, d) AS spread_bps,
                argMax(d_main_vwap, d) AS main_vwap,
                argMax(d_morning_hi, d) AS morning_hi,
                argMax(d_morning_lo, d) AS morning_lo,
                argMax(d_orb_hi, d) AS orb_hi,
                argMax(d_orb_lo, d) AS orb_lo,
                argMax(d_orb_ticks, d) AS orb_ticks
            FROM (
                SELECT
                    instrument_id,
                    toDate(event_at, 'Europe/Moscow') AS d,
                    argMin(px, event_at) AS d_first_px,
                    argMax(px, event_at) AS d_last_px,
                    argMinIf(px, event_at, event_at >= toDateTime('{since_5m}')) AS d_px_5m_ago,
                    argMinIf(px, event_at, event_at >= toDateTime('{since_30m}')) AS d_px_30m_ago,
                    argMinIf(px, event_at, event_at >= toDateTime('{since_60m}')) AS d_px_60m_ago,
                    countIf(event_at >= toDateTime('{since_5m}')) AS d_ticks_5m,
                    countIf(event_at >= toDateTime('{since_60m}')) AS d_ticks_60m,
                    avgIf(spread_bps, spread_bps >= 0 AND spread_bps <= 200 AND event_at >= toDateTime('{since_5m}')) AS d_spread_bps,
                    avgIf(px, toHour(toTimezone(event_at, 'Europe/Moscow')) >= 10 AND (toHour(toTimezone(event_at, 'Europe/Moscow')) < 18 OR (toHour(toTimezone(event_at, 'Europe/Moscow')) = 18 AND toMinute(toTimezone(event_at, 'Europe/Moscow')) <= 45))) AS d_main_vwap,
                    maxIf(px, toHour(toTimezone(event_at, 'Europe/Moscow')) >= 7 AND toHour(toTimezone(event_at, 'Europe/Moscow')) < 10) AS d_morning_hi,
                    minIf(px, toHour(toTimezone(event_at, 'Europe/Moscow')) >= 7 AND toHour(toTimezone(event_at, 'Europe/Moscow')) < 10) AS d_morning_lo,
                    maxIf(px, toHour(toTimezone(event_at, 'Europe/Moscow')) = 10 AND toMinute(toTimezone(event_at, 'Europe/Moscow')) < 30) AS d_orb_hi,
                    minIf(px, toHour(toTimezone(event_at, 'Europe/Moscow')) = 10 AND toMinute(toTimezone(event_at, 'Europe/Moscow')) < 30) AS d_orb_lo,
                    countIf(toHour(toTimezone(event_at, 'Europe/Moscow')) = 10 AND toMinute(toTimezone(event_at, 'Europe/Moscow')) < 30) AS d_orb_ticks
                FROM (
                    SELECT
                        instrument_id,
                        event_at,
                        if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
                           (toFloat64(bid_price) + toFloat64(ask_price)) / 2.0,
                           if(last_price > 0, toFloat64(last_price), toFloat64(trade_price))) AS px,
                        if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
                           ((toFloat64(ask_price) - toFloat64(bid_price)) / ((toFloat64(bid_price) + toFloat64(ask_price)) / 2.0)) * 10000.0,
                           -1.0) AS spread_bps
                    FROM {self._database}.market_reference_ticks
                    WHERE {where_clause}
                )
                WHERE px > 0
                GROUP BY instrument_id, d
                HAVING d_last_px > 0
            )
            GROUP BY instrument_id
            HAVING last_px > 0
            """

        out: dict[str, dict[str, float]] = {}
        since_day_date = day_start_utc.strftime("%Y-%m-%d")
        try:
            fast_sql = _build_sql(
                f"toDate(event_at) >= toDate('{since_day_date}') "
                f"AND event_at >= toDateTime('{since_day}') "
                f"AND toDate(event_at, 'Europe/Moscow') = toDate('{day_str}')"
            )
            _parse_rows(self._query_json(fast_sql, timeout_seconds=15.0), out, overwrite=True)
            if len(out) < min_instruments:
                since_fallback_dt = now - timedelta(hours=lookback_hours)
                since_fallback = since_fallback_dt.strftime("%Y-%m-%d %H:%M:%S")
                since_fallback_date = since_fallback_dt.strftime("%Y-%m-%d")
                fallback_sql = _build_latest_day_fallback_sql(
                    f"toDate(event_at) >= toDate('{since_fallback_date}') "
                    f"AND event_at >= toDateTime('{since_fallback}')"
                )
                _parse_rows(self._query_json(fallback_sql, timeout_seconds=30.0), out, overwrite=False)
        except Exception as exc:
            logger.warning("ClickHouse latest prices unavailable: %s", exc)
            return out
        return out

    def fetch_prev_day_levels(
        self, *, at: datetime | None = None, lookback_days: int = 7
    ) -> dict[str, dict[str, float]]:
        now = at or datetime.now(tz=UTC)
        if now.tzinfo is None:
            now = now.replace(tzinfo=UTC)
        since_dt = now - timedelta(days=lookback_days)
        since = since_dt.strftime("%Y-%m-%d %H:%M:%S")
        since_date = since_dt.strftime("%Y-%m-%d")
        bar_sql = f"""
        SELECT
            instrument_id,
            toDate(bucket, 'Europe/Moscow') AS d,
            max(px) AS hi,
            min(px) AS lo,
            argMax(px, bucket) AS cl,
            argMinIf(px, bucket, toHour(toTimezone(bucket, 'Europe/Moscow')) >= 10) AS op,
            argMaxIf(px, bucket, toHour(toTimezone(bucket, 'Europe/Moscow')) < 19) AS main_cl
        FROM (
            SELECT
                instrument_id,
                bucket,
                sum(sum_pv) / sum(sum_qty) AS px
            FROM {self._database}.features_trade_bar_1m
            WHERE toDate(bucket) >= toDate('{since_date}')
              AND bucket >= toDateTime('{since}')
            GROUP BY instrument_id, bucket
            HAVING sum(sum_qty) > 0 AND px > 0
        )
        GROUP BY instrument_id, d
        ORDER BY instrument_id, d
        """
        fallback_sql = f"""
        SELECT
            instrument_id,
            toDate(event_at, 'Europe/Moscow') AS d,
            max(px) AS hi,
            min(px) AS lo,
            argMax(px, event_at) AS cl,
            argMinIf(px, event_at, toHour(toTimezone(event_at, 'Europe/Moscow')) >= 10) AS op,
            argMaxIf(px, event_at, toHour(toTimezone(event_at, 'Europe/Moscow')) < 19) AS main_cl
        FROM (
            SELECT
                instrument_id,
                event_at,
                if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
                   (toFloat64(bid_price) + toFloat64(ask_price)) / 2.0,
                   if(last_price > 0, toFloat64(last_price), toFloat64(trade_price))) AS px
            FROM {self._database}.market_reference_ticks
            WHERE toDate(event_at) >= toDate('{since_date}')
              AND event_at >= toDateTime('{since}')
        )
        WHERE px > 0
        GROUP BY instrument_id, d
        ORDER BY instrument_id, d
        """
        rows: list[dict[str, Any]] = []
        try:
            rows = self._query_json(bar_sql, timeout_seconds=45.0)
        except Exception as exc:
            logger.debug("ClickHouse features_trade_bar_1m prev-day levels unavailable: %s", exc)
        if not rows:
            try:
                rows = self._query_json(fallback_sql, timeout_seconds=45.0)
            except Exception as exc:
                logger.warning("ClickHouse prev-day levels unavailable: %s", exc)
                return {}
        by_inst: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            by_inst.setdefault(str(row["instrument_id"]).upper(), []).append(row)
        msk_today = now.astimezone(timezone(timedelta(hours=3))).strftime("%Y-%m-%d")
        levels: dict[str, dict[str, float]] = {}
        for inst, days in by_inst.items():
            if not days:
                continue
            last_rec = days[-1]
            last_day_str = str(last_rec.get("d") or "")[:10]
            if last_day_str and last_day_str < msk_today:
                # Off-hours before today's session opens: the last completed session IS PDH/PDL.
                prev_rec = last_rec
                completed = days
            else:
                prev_rec = days[-2] if len(days) >= 2 else days[-1]
                completed = days[:-1] if len(days) >= 2 else []
            entry: dict[str, float] = {
                "pdh": round(float(prev_rec["hi"]), 6),
                "pdl": round(float(prev_rec["lo"]), 6),
                "prev_close": round(float(prev_rec["cl"]), 6),
                "last": round(float(last_rec["cl"]), 6),
            }
            p_op = float(prev_rec.get("op") or 0.0)
            p_cl = float(prev_rec.get("main_cl") or prev_rec.get("cl") or 0.0)
            if p_op > 0 and p_cl > 0:
                entry["prev_day_ret_bps"] = round(((p_cl - p_op) / p_op) * 10_000.0, 2)
            # Completed trading days (exclude live today only when today's ticks exist)
            if len(completed) >= 4:
                c_end = float(completed[-1].get("main_cl") or completed[-1].get("cl") or 0.0)
                c_old = float(completed[-4].get("main_cl") or completed[-4].get("cl") or 0.0)
                if c_old > 0 and c_end > 0:
                    entry["ret_3d_bps"] = round(((c_end - c_old) / c_old) * 10_000.0, 2)
            levels[inst] = entry
        return levels

    def fetch_intraday_series(
        self,
        ticker: str,
        *,
        hours: int = 8,
        bucket_minutes: int = 5,
        limit: int = 96,
        at: datetime | None = None,
    ) -> tuple[str, list[dict[str, Any]]]:
        """Fetch bucketed intraday price + proxy VWAP points for a ticker from market_reference_ticks."""
        import re as _re

        clean = _re.sub(r"[^A-Z0-9._-]", "", (ticker or "").upper().split("_")[0])[:16]
        if not clean:
            return "", []
        now = at or datetime.now(tz=UTC)
        if now.tzinfo is None:
            now = now.replace(tzinfo=UTC)
        msk_now = now + timedelta(hours=3)
        msk_date = msk_now.date()
        is_non_trading = msk_date.weekday() >= 5 or is_moex_holiday(msk_date)
        prev_non_trading = (
            (msk_date - timedelta(days=1)).weekday() >= 5
            or is_moex_holiday(msk_date - timedelta(days=1))
        )
        if is_non_trading or (prev_non_trading and msk_now.hour < 10):
            lookback_h = max(hours, 144)
        elif msk_now.hour < 10:
            lookback_h = max(hours, 36)
        else:
            lookback_h = hours
        since_dt = now - timedelta(hours=lookback_h)
        since = since_dt.strftime("%Y-%m-%d %H:%M:%S")
        since_date = since_dt.strftime("%Y-%m-%d")
        bm = max(1, min(240, int(bucket_minutes)))
        variants = _intraday_ticker_variants(clean)
        exact_ids: list[str] = []
        for v in variants:
            for eid in (f"{v}_TQBR", f"{v}_SPBFUT", f"{v}_SPBDMFUT", v):
                if eid not in exact_ids:
                    exact_ids.append(eid)
        in_list = ", ".join(f"'{eid}'" for eid in exact_ids)
        lim = max(10, min(360, int(limit)))

        def _build_sql(where_inst: str, *, include_exact_rank: bool) -> str:
            rank_expr = f"(instrument_id IN ({in_list})) DESC, " if include_exact_rank else ""
            return f"""
        SELECT
            instrument_id,
            toStartOfInterval(event_at, INTERVAL {bm} MINUTE) AS bucket_utc,
            argMin(px, event_at) AS open_px,
            argMax(px, event_at) AS close_px,
            max(px) AS high_px,
            min(px) AS low_px,
            avg(px) AS avg_px,
            countIf(has_trade = 1) AS trade_count,
            count() AS tick_count,
            avg(spread_bps) AS spread_bps,
            avg(obi_val) AS obi
        FROM (
            SELECT
                instrument_id,
                event_at,
                has_trade,
                if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
                   (toFloat64(bid_price) + toFloat64(ask_price)) / 2.0,
                   if(last_price > 0, toFloat64(last_price), toFloat64(trade_price))) AS px,
                if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
                   ((toFloat64(ask_price) - toFloat64(bid_price)) / ((toFloat64(bid_price) + toFloat64(ask_price)) / 2.0)) * 10000.0,
                   NULL) AS spread_bps,
                if(has_valid_book = 1 AND (bid_quantity + ask_quantity) > 0,
                   (toFloat64(bid_quantity) - toFloat64(ask_quantity)) / (toFloat64(bid_quantity) + toFloat64(ask_quantity)),
                   NULL) AS obi_val
            FROM {self._database}.market_reference_ticks
            WHERE toDate(event_at) >= toDate('{since_date}')
              AND event_at >= toDateTime('{since}')
              AND ({where_inst})
        )
        WHERE px > 0
        GROUP BY instrument_id, bucket_utc
        ORDER BY {rank_expr}bucket_utc DESC
        LIMIT {lim}
        """

        # Fast primary-key path: exact instrument_id IN (...) avoids full-partition scans
        rows: list[dict[str, Any]] = []
        try:
            rows = self._query_json(_build_sql(f"instrument_id IN ({in_list})", include_exact_rank=True))
        except Exception as exc:
            logger.debug("ClickHouse exact intraday series failed for %s: %s", clean, exc)
            rows = []

        if not rows and len(clean) <= 3:
            starts_clause = " OR ".join(f"startsWith(instrument_id, '{v}_')" for v in variants)
            try:
                rows = self._query_json(_build_sql(starts_clause, include_exact_rank=False))
            except Exception as exc:
                logger.debug("ClickHouse prefix intraday series failed for %s: %s", clean, exc)
                return clean, []

        if not rows:
            return clean, []
        best_inst = str(rows[0]["instrument_id"])
        # Exact ticker match first; otherwise prefix match only for 2-char futures codes
        exact = [r for r in rows if str(r["instrument_id"]).upper().split("_")[0] == clean]
        if exact:
            best_inst = str(exact[0]["instrument_id"])
            filtered = [r for r in exact if str(r["instrument_id"]) == best_inst]
        else:
            filtered = [r for r in rows if str(r["instrument_id"]) == best_inst]
        filtered.reverse()
        return best_inst, filtered

    def fetch_orderflow_bars(
        self,
        instrument_id: str,
        *,
        hours: int = 24,
        bucket_minutes: int = 15,
        limit: int = 180,
        at: datetime | None = None,
    ) -> dict[str, dict[str, float]]:
        """Fetch bucketed real Buy/Sell volume, PV sum, and Open Interest from market_raw_events."""
        safe_inst = (instrument_id or "").strip()
        if not re.fullmatch(r"[A-Za-z0-9._-]{1,32}", safe_inst):
            return {}
        now = at or datetime.now(tz=UTC)
        if now.tzinfo is None:
            now = now.replace(tzinfo=UTC)
        msk_now = now + timedelta(hours=3)
        msk_date = msk_now.date()
        is_non_trading = msk_date.weekday() >= 5 or is_moex_holiday(msk_date)
        prev_non_trading = (
            (msk_date - timedelta(days=1)).weekday() >= 5
            or is_moex_holiday(msk_date - timedelta(days=1))
        )
        if is_non_trading or (prev_non_trading and msk_now.hour < 10):
            lookback_h = max(hours, 144)
        elif msk_now.hour < 10:
            lookback_h = max(hours, 36)
        else:
            lookback_h = hours
        # market_raw_events has a 7-day TTL
        lookback_h = min(max(1, int(lookback_h)), 168)
        since_dt = now - timedelta(hours=lookback_h)
        since = since_dt.strftime("%Y-%m-%d %H:%M:%S")
        since_date = since_dt.strftime("%Y-%m-%d")
        bm = max(1, min(240, int(bucket_minutes)))
        lim = max(10, min(360, int(limit)))
        sql = f"""
        SELECT
            toStartOfInterval(source_time, INTERVAL {bm} MINUTE) AS bucket_utc,
            sumIf(
                JSONExtractFloat(payload_json, 'quantity'),
                event_type = 'trade' AND position(payload_json, 'BUY') > 0
            ) AS buy_qty,
            sumIf(
                JSONExtractFloat(payload_json, 'quantity'),
                event_type = 'trade' AND position(payload_json, 'SELL') > 0
            ) AS sell_qty,
            sumIf(
                (JSONExtractFloat(payload_json, 'price', 'units') + JSONExtractFloat(payload_json, 'price', 'nano') / 1e9)
                * JSONExtractFloat(payload_json, 'quantity'),
                event_type = 'trade'
            ) AS sum_pv,
            argMaxIf(
                JSONExtractFloat(payload_json, 'open_interest'),
                source_time,
                event_type = 'open_interest' AND JSONExtractFloat(payload_json, 'open_interest') > 0
            ) AS oi
        FROM {self._database}.market_raw_events
        WHERE event_type IN ('trade', 'open_interest')
          AND toDate(source_time) >= toDate('{since_date}')
          AND instrument_id = '{safe_inst}'
          AND source_time >= toDateTime('{since}')
        GROUP BY bucket_utc
        HAVING (buy_qty + sell_qty) > 0 OR oi > 0
        ORDER BY bucket_utc DESC
        LIMIT {lim}
        """
        try:
            rows = self._query_json(sql)
        except Exception as exc:
            logger.debug("ClickHouse orderflow bars failed for %s: %s", safe_inst, exc)
            return {}
        out: dict[str, dict[str, float]] = {}
        for r in rows:
            bkey = str(r.get("bucket_utc") or "")[:19]
            if not bkey:
                continue
            out[bkey] = {
                "buy_qty": float(r.get("buy_qty") or 0.0),
                "sell_qty": float(r.get("sell_qty") or 0.0),
                "sum_pv": float(r.get("sum_pv") or 0.0),
                "oi": float(r.get("oi") or 0.0),
            }
        return out

    def fetch_intraday_series_multi(
        self,
        tickers: Sequence[str],
        *,
        hours: int = 8,
        bucket_minutes: int = 5,
        limit: int = 96,
        at: datetime | None = None,
    ) -> dict[str, tuple[str, list[dict[str, Any]]]]:
        """Fetch bucketed intraday series for multiple tickers in a single ClickHouse LIMIT BY query."""
        import re as _re

        ordered = list(dict.fromkeys(tickers))
        if not ordered:
            return {}
        now = at or datetime.now(tz=UTC)
        if now.tzinfo is None:
            now = now.replace(tzinfo=UTC)
        msk_now = now + timedelta(hours=3)
        msk_date = msk_now.date()
        is_non_trading = msk_date.weekday() >= 5 or is_moex_holiday(msk_date)
        prev_non_trading = (
            (msk_date - timedelta(days=1)).weekday() >= 5
            or is_moex_holiday(msk_date - timedelta(days=1))
        )
        if is_non_trading or (prev_non_trading and msk_now.hour < 10):
            lookback_h = max(hours, 144)
        elif msk_now.hour < 10:
            lookback_h = max(hours, 36)
        else:
            lookback_h = hours
        since_dt = now - timedelta(hours=lookback_h)
        since = since_dt.strftime("%Y-%m-%d %H:%M:%S")
        since_date = since_dt.strftime("%Y-%m-%d")
        bm = max(1, min(60, int(bucket_minutes)))
        lim = max(10, min(200, int(limit)))

        cleaned_map: dict[str, str] = {}
        cands_map: dict[str, list[str]] = {}
        all_exact_ids: list[str] = []
        seen_ids: set[str] = set()
        for raw in ordered:
            clean = _re.sub(r"[^A-Z0-9._-]", "", (raw or "").upper().split("_")[0])[:16]
            cleaned_map[raw] = clean
            if not clean:
                cands_map[raw] = []
                continue
            variants = _intraday_ticker_variants(clean)
            cands: list[str] = []
            for v in variants:
                for eid in (f"{v}_TQBR", f"{v}_SPBFUT", f"{v}_SPBDMFUT", v):
                    if eid not in cands:
                        cands.append(eid)
                    if eid not in seen_ids:
                        seen_ids.add(eid)
                        all_exact_ids.append(eid)
            cands_map[raw] = cands

        if not all_exact_ids:
            return {raw: (cleaned_map[raw], []) for raw in ordered}

        in_list = ", ".join(f"'{eid}'" for eid in all_exact_ids)
        rows: list[dict[str, Any]] = []
        bar_table = "features_trade_bar_15m" if bm >= 15 else ("features_trade_bar_5m" if bm >= 5 else None)
        if bar_table is not None:
            bar_sql = f"""
            SELECT
                instrument_id,
                toStartOfInterval(bucket, INTERVAL {bm} MINUTE) AS bucket_utc,
                sum(sum_pv) / sum(sum_qty) AS close_px,
                sum(sum_pv) / sum(sum_qty) AS high_px,
                sum(sum_pv) / sum(sum_qty) AS low_px,
                sum(sum_pv) / sum(sum_qty) AS avg_px,
                CAST(NULL AS Nullable(Float64)) AS spread_bps
            FROM {self._database}.{bar_table}
            WHERE bucket >= toDateTime('{since}')
              AND instrument_id IN ({in_list})
            GROUP BY instrument_id, bucket_utc
            HAVING sum(sum_qty) > 0
            ORDER BY instrument_id, bucket_utc DESC
            LIMIT {lim} BY instrument_id
            """
            try:
                rows = self._query_json(bar_sql)
            except Exception as exc:
                logger.debug("ClickHouse %s multi query failed for %s: %s", bar_table, ordered, exc)
                rows = []

        if not rows:
            sql = f"""
            SELECT
                instrument_id,
                toStartOfInterval(event_at, INTERVAL {bm} MINUTE) AS bucket_utc,
                argMax(px, event_at) AS close_px,
                max(px) AS high_px,
                min(px) AS low_px,
                avg(px) AS avg_px,
                avg(spread_bps) AS spread_bps
            FROM (
                SELECT
                    instrument_id,
                    event_at,
                    if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
                       (toFloat64(bid_price) + toFloat64(ask_price)) / 2.0,
                       if(last_price > 0, toFloat64(last_price), toFloat64(trade_price))) AS px,
                    if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
                       ((toFloat64(ask_price) - toFloat64(bid_price)) / ((toFloat64(bid_price) + toFloat64(ask_price)) / 2.0)) * 10000.0,
                       NULL) AS spread_bps
                FROM {self._database}.market_reference_ticks
                WHERE toDate(event_at) >= toDate('{since_date}')
                  AND event_at >= toDateTime('{since}')
                  AND instrument_id IN ({in_list})
            )
            WHERE px > 0
            GROUP BY instrument_id, bucket_utc
            ORDER BY instrument_id, bucket_utc DESC
            LIMIT {lim} BY instrument_id
            """
            try:
                rows = self._query_json(sql)
            except Exception as exc:
                logger.debug("ClickHouse multi intraday series failed for %s: %s", ordered, exc)
                return {raw: (cleaned_map[raw], []) for raw in ordered}

        by_inst: dict[str, list[dict[str, Any]]] = {}
        for r in rows:
            inst_id = str(r["instrument_id"])
            by_inst.setdefault(inst_id, []).append(r)
        for inst_rows in by_inst.values():
            inst_rows.reverse()

        out: dict[str, tuple[str, list[dict[str, Any]]]] = {}
        for raw in ordered:
            clean = cleaned_map[raw]
            if not clean:
                out[raw] = ("", [])
                continue
            matched = next((eid for eid in cands_map[raw] if eid in by_inst), None)
            if matched is not None:
                out[raw] = (matched, list(by_inst[matched]))
            elif 1 <= len(clean) <= 3:
                out[raw] = self.fetch_intraday_series(
                    raw, hours=hours, bucket_minutes=bucket_minutes, limit=limit, at=at
                )
            else:
                out[raw] = (clean, [])
        return out

    def fetch_latest_price_for_ticker(self, raw_ticker: str) -> tuple[str, float] | None:
        """Lightweight single-ticker latest price lookup from ClickHouse (last 24h)."""
        clean = re.sub(r"[^A-Z0-9._-]", "", (raw_ticker or "").upper().split("_", 1)[0])[:16]
        if not clean:
            return None
        cands: list[str] = []
        for variant in _intraday_ticker_variants(clean):
            for eid in (f"{variant}_TQBR", f"{variant}_SPBFUT", f"{variant}_SPBDMFUT", variant):
                if eid not in cands:
                    cands.append(eid)
        in_list = ", ".join(f"'{eid}'" for eid in cands)
        sql = f"""
        SELECT
            instrument_id,
            argMax(px, event_at) AS last_px
        FROM (
            SELECT
                instrument_id,
                event_at,
                if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
                   (toFloat64(bid_price) + toFloat64(ask_price)) / 2.0,
                   if(last_price > 0, toFloat64(last_price), toFloat64(trade_price))) AS px
            FROM {self._database}.market_reference_ticks
            WHERE event_at >= now() - INTERVAL 1 DAY
              AND instrument_id IN ({in_list})
        )
        WHERE px > 0
        GROUP BY instrument_id
        HAVING last_px > 0
        """
        try:
            rows = self._query_json(sql)
        except Exception as exc:
            logger.debug("Single-ticker ClickHouse price fallback failed for %s: %s", clean, exc)
            return None
        by_id: dict[str, float] = {}
        for row in rows:
            inst = str(row.get("instrument_id") or "")
            try:
                px = float(row.get("last_px") or 0.0)
            except (TypeError, ValueError):
                continue
            if inst and px > 0:
                by_id[inst] = px
        for eid in cands:
            if eid in by_id:
                return eid.split("_", 1)[0].upper(), by_id[eid]
        return None


class NullMoexStatsAdapter(MoexIntradayStatsPort):
    def fetch_stats(self, *, at: datetime) -> dict[str, float | None]:
        del at
        return {}


_REDIS_CLIENT_CACHE: dict[tuple[str, str, int], tuple[Any, float]] = {}
_REDIS_CACHE_LOCK = threading.Lock()


def close_cached_redis_clients() -> None:
    """Close and evict cached Redis clients (called during graceful shutdown)."""
    with _REDIS_CACHE_LOCK:
        items = list(_REDIS_CLIENT_CACHE.values())
        _REDIS_CLIENT_CACHE.clear()
    for client, _ in items:
        with contextlib.suppress(Exception):
            client.close()


def build_redis_client() -> Any | None:
    try:
        import redis  # type: ignore[import-not-found]
    except Exception:
        return None
    import time as _time

    host = (os.getenv("REDIS_HOST") or "redis").strip()
    raw_port = (os.getenv("REDIS_PORT") or "6379").strip()
    try:
        port = int(raw_port)
    except ValueError:
        logger.warning("Invalid REDIS_PORT=%r; falling back to 6379", raw_port)
        port = 6379
    url = (os.getenv("REDIS_URL") or "").strip()
    if not url:
        url_file = (os.getenv("REDIS_URL_FILE") or "").strip()
        if url_file:
            try:
                from pathlib import Path
                url = Path(url_file).read_text(encoding="utf-8").strip()
            except Exception:
                url = ""
    cache_key = (url, host, port)
    now_mono = _time.monotonic()
    with _REDIS_CACHE_LOCK:
        cached = _REDIS_CLIENT_CACHE.get(cache_key)
    if cached is not None:
        cached_client, last_ping = cached
        if now_mono - last_ping < 30.0:
            return cached_client
        try:
            cached_client.ping()
        except Exception as exc:
            logger.debug("Cached Redis client ping failed; reconnecting: %s", exc)
            with _REDIS_CACHE_LOCK:
                _REDIS_CLIENT_CACHE.pop(cache_key, None)
            with contextlib.suppress(Exception):
                cached_client.close()
        else:
            with _REDIS_CACHE_LOCK:
                _REDIS_CLIENT_CACHE[cache_key] = (cached_client, now_mono)
            return cached_client
    try:
        if url:
            client = redis.from_url(url, socket_connect_timeout=2.0, socket_timeout=2.0)
        else:
            client = redis.Redis(host=host, port=port, socket_connect_timeout=2.0, socket_timeout=2.0)
        client.ping()
    except Exception as exc:
        logger.debug("Redis unavailable for market pulse: %s", exc)
        return None
    with _REDIS_CACHE_LOCK:
        _REDIS_CLIENT_CACHE[cache_key] = (client, now_mono)
    return client


def build_market_regime_store() -> MarketRegimeStorePort:
    client = build_redis_client()
    if client is not None:
        return RedisMarketRegimeStore(client)
    return InMemoryMarketRegimeStore()


class SpotOverlayGlobalQuotesAdapter(GlobalQuoteProviderPort):
    """Wraps a base global quote provider with rollover-free commodity spot quotes from Redis."""

    def __init__(
        self,
        base: GlobalQuoteProviderPort,
        *,
        venue_store: RedisGlobalVenueStore | None = None,
    ) -> None:
        self._base = base
        self._venue_store = venue_store

    def fetch_quotes(self) -> tuple[GlobalQuote, ...]:
        quotes = self._base.fetch_quotes()
        venue_quotes = self._venue_store.load_quotes() if self._venue_store is not None else ()
        return apply_commodity_spot_overlay(quotes, venue_quotes, now=datetime.now(tz=UTC))


def refresh_market_regime_once(*, tracked_tickers: tuple[str, ...] = ("SBER", "GAZP", "LKOH", "ROSN", "NVTK", "PLZL", "GMKN", "T", "YDEX", "VTBR")) -> MarketRegimeSnapshot:
    from tinvest_signal_engine.config import load_secret

    ch_url = (os.getenv("CLICKHOUSE_HTTP_URL") or "").strip()
    ch_user = (os.getenv("CLICKHOUSE_USERNAME") or os.getenv("CLICKHOUSE_USER") or "investment_signals").strip()
    ch_db = (os.getenv("CLICKHOUSE_DATABASE") or os.getenv("CLICKHOUSE_DB") or "signal_engine").strip()
    ch_pass = ""
    try:
        ch_pass = (os.getenv("CLICKHOUSE_PASSWORD") or load_secret("CLICKHOUSE_PASSWORD", service_name="channel_performance") or "").strip()
    except Exception:
        ch_pass = (os.getenv("CLICKHOUSE_PASSWORD") or "").strip()

    stats_adapter: MoexIntradayStatsPort
    if ch_url and ch_pass:
        stats_adapter = ClickHouseMoexStatsAdapter(
            base_url=ch_url,
            database=ch_db,
            username=ch_user,
            password=ch_pass,
        )
    else:
        stats_adapter = NullMoexStatsAdapter()

    base_quotes_adapter = YahooGlobalQuotesAdapter()
    redis_client = build_redis_client()
    venue_store = RedisGlobalVenueStore(redis_client) if redis_client is not None else None
    quotes_adapter = SpotOverlayGlobalQuotesAdapter(base_quotes_adapter, venue_store=venue_store)
    calendar_adapter = MoexCalendarAdapter(tracked_tickers=tracked_tickers)
    store: MarketRegimeStorePort = (
        RedisMarketRegimeStore(redis_client) if redis_client is not None else InMemoryMarketRegimeStore()
    )
    try:
        uc = MarketRegimeUseCase(
            quote_provider=quotes_adapter,
            calendar_provider=calendar_adapter,
            intraday_stats=stats_adapter,
            store=store,
        )
        return uc.refresh()
    finally:
        base_quotes_adapter.close()
        calendar_adapter.close()
        if isinstance(stats_adapter, ClickHouseMoexStatsAdapter):
            stats_adapter.close()
