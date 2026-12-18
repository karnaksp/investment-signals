"""Lightweight ClickHouse-backed MOEX intraday stats adapter and Market Pulse refresher."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

from tinvest_signal_engine.adapters.global_quotes import YahooGlobalQuotesAdapter
from tinvest_signal_engine.adapters.moex_calendar import MoexCalendarAdapter
from tinvest_signal_engine.adapters.redis_market_regime import (
    InMemoryMarketRegimeStore,
    RedisMarketRegimeStore,
)
from tinvest_signal_engine.application.market_regime import (
    MarketRegimeStorePort,
    MarketRegimeUseCase,
    MoexIntradayStatsPort,
)
from tinvest_signal_engine.domain.market_regime import MarketRegimeSnapshot

logger = logging.getLogger(__name__)


class ClickHouseMoexStatsAdapter(MoexIntradayStatsPort):
    """Computes IMOEX, FX, breadth, and average spread directly from ClickHouse."""

    def __init__(
        self,
        *,
        base_url: str,
        database: str = "signal_engine",
        username: str = "investment_signals",
        password: str = "",
        timeout_seconds: float = 5.0,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._database = database
        self._username = username
        self._password = password
        self._client = httpx.Client(timeout=timeout_seconds, trust_env=False)

    def close(self) -> None:
        try:
            self._client.close()
        except Exception:
            pass

    def _query_json(self, sql: str) -> list[dict[str, Any]]:
        resp = self._client.post(
            self._base_url,
            params={"database": self._database},
            content=f"{sql} FORMAT JSONEachRow".encode("utf-8"),
            auth=(self._username, self._password),
        )
        if resp.status_code != 200:
            return []
        import json

        rows: list[dict[str, Any]] = []
        for line in resp.text.splitlines():
            line = line.strip()
            if line:
                rows.append(json.loads(line))
        return rows

    def fetch_stats(self, *, at: datetime) -> dict[str, float | None]:
        if at.tzinfo is None:
            at = at.replace(tzinfo=timezone.utc)
        since = (at - timedelta(hours=24)).strftime("%Y-%m-%d %H:%M:%S")
        sql = f"""
        SELECT
            instrument_id,
            argMin(mid_price, event_at) AS first_mid,
            argMax(mid_price, event_at) AS last_mid,
            avg(spread_bps) AS avg_spread
        FROM (
            SELECT
                instrument_id,
                event_at,
                (best_bid + best_ask) / 2.0 AS mid_price,
                if(best_bid > 0 AND best_ask > best_bid,
                   ((best_ask - best_bid) / ((best_bid + best_ask) / 2.0)) * 10000.0,
                   NULL) AS spread_bps
            FROM {self._database}.market_reference_ticks
            WHERE event_at >= toDateTime('{since}')
              AND best_bid > 0 AND best_ask > best_bid
        )
        GROUP BY instrument_id
        HAVING first_mid > 0 AND last_mid > 0
        """
        try:
            rows = self._query_json(sql)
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

        imoex_pct = None
        for key in sorted(changes):
            if key.startswith(("MX", "MM")) and key.endswith("_SPBFUT"):
                imoex_pct = changes[key]
                break
        if imoex_pct is None and equity_changes:
            imoex_pct = sum(equity_changes) / len(equity_changes)

        rub_pct = None
        for prefix in ("SI", "CR"):
            for key in sorted(changes):
                if key.startswith(prefix) and key.endswith("_SPBFUT"):
                    rub_pct = changes[key]
                    break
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


class NullMoexStatsAdapter(MoexIntradayStatsPort):
    def fetch_stats(self, *, at: datetime) -> dict[str, float | None]:
        return {}


def build_redis_client() -> Any | None:
    try:
        import redis  # type: ignore[import-not-found]
    except Exception:
        return None
    host = (os.getenv("REDIS_HOST") or "redis").strip()
    port = int(os.getenv("REDIS_PORT") or "6379")
    url = (os.getenv("REDIS_URL") or "").strip()
    if not url:
        url_file = (os.getenv("REDIS_URL_FILE") or "").strip()
        if url_file:
            try:
                from pathlib import Path
                url = Path(url_file).read_text(encoding="utf-8").strip()
            except Exception:
                url = ""
    try:
        if url:
            client = redis.from_url(url, socket_connect_timeout=2.0, socket_timeout=2.0)
        else:
            client = redis.Redis(host=host, port=port, socket_connect_timeout=2.0, socket_timeout=2.0)
        client.ping()
        return client
    except Exception as exc:
        logger.debug("Redis unavailable for market pulse: %s", exc)
        return None


def build_market_regime_store() -> MarketRegimeStorePort:
    client = build_redis_client()
    if client is not None:
        return RedisMarketRegimeStore(client)
    return InMemoryMarketRegimeStore()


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

    quotes_adapter = YahooGlobalQuotesAdapter()
    calendar_adapter = MoexCalendarAdapter(tracked_tickers=tracked_tickers)
    store = build_market_regime_store()
    try:
        uc = MarketRegimeUseCase(
            quote_provider=quotes_adapter,
            calendar_provider=calendar_adapter,
            intraday_stats=stats_adapter,
            store=store,
        )
        return uc.refresh()
    finally:
        quotes_adapter.close()
        calendar_adapter.close()
        if isinstance(stats_adapter, ClickHouseMoexStatsAdapter):
            stats_adapter.close()
