"""PostgreSQL and ClickHouse adapters for the channel performance dashboard."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from typing import Any
from zoneinfo import ZoneInfo

import httpx
from psycopg.rows import dict_row

from tinvest_signal_engine.application.channel_performance import (
    DeliveredSignalCandidate,
    ForwardPriceWindow,
)


_MSK = ZoneInfo("Europe/Moscow")


class PostgresDeliveredSignalSource:
    """Load signals that were actually delivered to Telegram subscribers."""

    def __init__(self, connection: Any) -> None:
        self._connection = connection

    def load_delivered_signals(
        self,
        *,
        since: datetime,
        until: datetime,
    ) -> tuple[DeliveredSignalCandidate, ...]:
        if since.tzinfo is None or until.tzinfo is None:
            raise ValueError("time window must be timezone-aware")
        with self._connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                """
                SELECT
                    signal_id::text AS signal_id,
                    ticker,
                    instrument_id,
                    signal_type,
                    COALESCE(source_event_at, detected_at) AS detected_at,
                    metric_value,
                    payload_json
                FROM market_signals
                WHERE detected_at >= %(since)s
                  AND detected_at < %(until)s
                  AND source_event_type <> 'historical_candle_replay'
                  AND signal_type NOT LIKE 'market_session_%%'
                  AND signal_type <> 'daily_futures_position_report'
                  AND (
                      payload_json->>'delivery_status' = 'delivered'
                      OR (
                          payload_json->>'delivery_reason_code' IN (
                              'delivery_event_age_exceeded',
                              'delivery_event_time_in_future'
                          )
                          AND COALESCE((payload_json->>'quality_score')::int, 0) >= 80
                      )
                      OR (
                          signal_type = 'price_jump'
                          AND class_code = 'TQBR'
                          AND COALESCE((payload_json->>'quality_score')::int, 0) >= 90
                          AND COALESCE((payload_json->>'window_notional')::double precision, 0) >= 10000000
                      )
                  )
                ORDER BY detected_at DESC, signal_id DESC
                """,
                {"since": since, "until": until},
            )
            rows = cursor.fetchall()
        results: list[DeliveredSignalCandidate] = []
        for row in rows:
            detected_at = row["detected_at"]
            if detected_at.tzinfo is None:
                detected_at = detected_at.replace(tzinfo=timezone.utc)
            payload = row["payload_json"]
            if isinstance(payload, str):
                payload = json.loads(payload)
            results.append(
                DeliveredSignalCandidate(
                    signal_id=str(row["signal_id"]),
                    ticker=str(row["ticker"]),
                    instrument_id=str(row["instrument_id"]),
                    signal_type=str(row["signal_type"]),
                    detected_at=detected_at,
                    metric_value=(
                        float(row["metric_value"])
                        if row["metric_value"] is not None
                        else None
                    ),
                    payload=dict(payload) if isinstance(payload, dict) else {},
                )
            )
        return tuple(results)


class ClickHouseForwardPriceSource:
    """Query ClickHouse 1m trade VWAP bars (with reference tick fallback) for signal outcomes."""

    def __init__(
        self,
        *,
        http_url: str,
        database: str = "signal_engine",
        username: str | None = None,
        password: str | None = None,
        client: httpx.Client | None = None,
    ) -> None:
        self._http_url = http_url.rstrip("/")
        self._database = database
        self._username = username
        self._password = password
        self._owns_client = client is None
        self._client = client or httpx.Client(
            timeout=httpx.Timeout(15.0, connect=5.0),
            trust_env=False,
        )

    def load_price_window(
        self,
        *,
        instrument_id: str,
        signal_at: datetime,
        horizons_seconds: tuple[int, ...],
        payload_price: float | None = None,
    ) -> ForwardPriceWindow:
        if not horizons_seconds:
            return ForwardPriceWindow(entry_price=payload_price, horizon_prices=())
        bars = self._fetch_1m_bars(
            instrument_id=instrument_id,
            start_at=signal_at - timedelta(minutes=5),
            end_at=signal_at + timedelta(seconds=max(horizons_seconds)) + timedelta(minutes=5),
        )
        if not bars:
            return ForwardPriceWindow(entry_price=payload_price, horizon_prices=())
        return extract_price_window_from_bars(
            bars=bars,
            signal_at=signal_at,
            horizons_seconds=horizons_seconds,
            payload_price=payload_price,
        )

    def _fetch_1m_bars(
        self,
        *,
        instrument_id: str,
        start_at: datetime,
        end_at: datetime,
    ) -> list[tuple[datetime, float]]:
        start_str = start_at.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        end_str = end_at.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        query = (
            "SELECT toUnixTimestamp(bucket) AS ts, sum_pv / sum_qty AS price "
            "FROM features_trade_bar_1m "
            "WHERE instrument_id = {instrument_id:String} "
            "AND bucket >= parseDateTimeBestEffort({start_at:String}) "
            "AND bucket <= parseDateTimeBestEffort({end_at:String}) "
            "AND sum_qty > 0 "
            "ORDER BY bucket ASC "
            "FORMAT JSONEachRow"
        )
        params = {
            "database": self._database,
            "param_instrument_id": instrument_id,
            "param_start_at": start_str,
            "param_end_at": end_str,
        }
        headers: dict[str, str] = {}
        if self._username:
            headers["X-ClickHouse-User"] = self._username
        if self._password:
            headers["X-ClickHouse-Key"] = self._password
        response = self._client.post(
            f"{self._http_url}/",
            params=params,
            content=query.encode("utf-8"),
            headers=headers,
        )
        response.raise_for_status()
        bars: list[tuple[datetime, float]] = []
        for raw_line in response.text.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            item = json.loads(line)
            price = float(item["price"])
            if price > 0:
                ts = datetime.fromtimestamp(int(item["ts"]), tz=timezone.utc)
                bars.append((ts, price))
        return bars

    def close(self) -> None:
        if self._owns_client:
            self._client.close()


def extract_price_window_from_bars(
    *,
    bars: list[tuple[datetime, float]],
    signal_at: datetime,
    horizons_seconds: tuple[int, ...],
    payload_price: float | None = None,
) -> ForwardPriceWindow:
    """Extract entry price and forward prices within the same Moscow trading day."""
    sig_utc = signal_at.astimezone(timezone.utc)
    sig_day = sig_utc.astimezone(_MSK).date()

    entry_price = payload_price if (payload_price is not None and payload_price > 0) else None
    if entry_price is None:
        before = [price for ts, price in bars if ts <= sig_utc and ts.astimezone(_MSK).date() == sig_day]
        if before:
            entry_price = before[-1]
        else:
            same_min = [
                price
                for ts, price in bars
                if abs((ts - sig_utc).total_seconds()) <= 60 and ts.astimezone(_MSK).date() == sig_day
            ]
            if same_min:
                entry_price = same_min[0]

    if entry_price is None:
        return ForwardPriceWindow(entry_price=None, horizon_prices=())

    horizon_prices: list[float] = []
    horizon_points: list[tuple[int, float]] = []
    for horizon in horizons_seconds:
        target = sig_utc + timedelta(seconds=horizon)
        if target.astimezone(_MSK).date() != sig_day:
            continue
        candidates = [
            price
            for ts, price in bars
            if sig_utc < ts <= target and (target - ts).total_seconds() <= 300
        ]
        if candidates:
            p = candidates[-1]
            horizon_prices.append(p)
            horizon_points.append((horizon, p))
    return ForwardPriceWindow(
        entry_price=entry_price,
        horizon_prices=tuple(horizon_prices),
        horizon_points=tuple(horizon_points),
    )
