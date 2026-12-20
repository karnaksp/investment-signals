"""Live market data provider adapter implementing MarketDataProviderPort."""

from __future__ import annotations

import logging
import os
import re
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx

from tinvest_signal_engine.application.trader_copilot import MarketDataProviderPort
from tinvest_signal_engine.domain.futures_expiration import (
    resolve_front_month_instrument,
)
from tinvest_signal_engine.domain.trader_copilot import MarketContextSnapshot

logger = logging.getLogger(__name__)
_MSK = ZoneInfo("Europe/Moscow")

INSTRUMENT_MAP: dict[str, str] = {
    "SBER": "SBER_TQBR",
    "GAZP": "GAZP_TQBR",
    "LKOH": "LKOH_TQBR",
    "ROSN": "ROSN_TQBR",
    "VTBR": "VTBR_TQBR",
    "T": "T_TQBR",
    "PLZL": "PLZL_TQBR",
    "MOEX": "MOEX_TQBR",
    "NVTK": "NVTK_TQBR",
    "YDEX": "YDEX_TQBR",
    "YNDX": "YDEX_TQBR",
    "MGNT": "MGNT_TQBR",
    "CHMF": "CHMF_TQBR",
    "NLMK": "NLMK_TQBR",
    "ALRS": "ALRS_TQBR",
    "AFLT": "AFLT_TQBR",
    "SI": "SIH7_SPBFUT",
    "Si": "SIH7_SPBFUT",
    "CR": "CRH7_SPBFUT",
    "IMOEX": "MXH7_SPBFUT",
    "MX": "MXH7_SPBFUT",
    "BR": "BMF7_SPBFUT",
    "GOLD": "GDH7_SPBFUT",
}


def _instrument_id_sql_candidates(instrument_id: str) -> tuple[str, ...]:
    """Return index-safe ClickHouse instrument_id candidates including mixed-case Si/Eu."""
    clean = re.sub(r"[^A-Za-z0-9._-]", "", str(instrument_id or "").strip())
    if not clean:
        return ()
    out: list[str] = [clean]
    if clean.upper().endswith("_SPBFUT"):
        sym = clean.split("_", 1)[0]
        if len(sym) == 4 and sym[:2].upper() in ("SI", "EU"):
            mixed = f"{sym[0].upper()}{sym[1].lower()}{sym[2:].upper()}_SPBFUT"
            if mixed not in out:
                out.append(mixed)
    return tuple(out)


def _in_clause(col: str, values: tuple[str, ...]) -> str:
    safe_vals = tuple(re.sub(r"[^A-Za-z0-9._-]", "", v) for v in values if v)
    if not safe_vals:
        return f"{col} = ''"
    if len(safe_vals) == 1:
        return f"{col} = '{safe_vals[0]}'"
    quoted = ", ".join(f"'{v}'" for v in safe_vals)
    return f"{col} IN ({quoted})"


class CompositeMarketDataProvider(MarketDataProviderPort):
    """Fetches market ticks and bars from ClickHouse and recent signals from PostgreSQL."""

    def __init__(
        self,
        *,
        clickhouse_url: str | None = None,
        clickhouse_user: str | None = None,
        clickhouse_password: str | None = None,
        postgres_host: str | None = None,
        postgres_port: int = 5432,
        postgres_db: str | None = None,
        postgres_user: str | None = None,
        postgres_password: str | None = None,
        timeout_seconds: float = 4.0,
    ) -> None:
        self._ch_url = (clickhouse_url or os.getenv("CLICKHOUSE_HTTP_URL") or "http://clickhouse:8123").rstrip("/")
        self._ch_user = clickhouse_user or os.getenv("CLICKHOUSE_USER") or "investment_signals"
        self._ch_pass = clickhouse_password or os.getenv("CLICKHOUSE_PASSWORD") or ""
        self._pg_host = postgres_host or os.getenv("POSTGRES_HOST") or "postgres"
        self._pg_port = postgres_port
        self._pg_db = postgres_db or os.getenv("POSTGRES_DB") or "investment_signals"
        self._pg_user = postgres_user or os.getenv("POSTGRES_USER") or "investment_signals"
        self._pg_pass = postgres_password or os.getenv("POSTGRES_PASSWORD") or ""
        self._timeout = timeout_seconds

        # Read secret files if env vars are file paths
        if not self._ch_pass:
            candidates = (
                os.getenv("CLICKHOUSE_PASSWORD_FILE"),
                "/run/secrets/clickhouse_password",
                "/var/lib/investment-signals-pro/signalctl/runtime-secrets/delivery-worker/clickhouse-password",
            )
            for path in candidates:
                if path and Path(path).is_file():
                    try:
                        with Path(path).open(encoding="utf-8") as fh:
                            self._ch_pass = fh.read().strip()
                        break
                    except Exception as exc:
                        logger.debug(
                            "Skipping unreadable ClickHouse password file candidate: %s",
                            type(exc).__name__,
                        )

        if not self._pg_pass:
            pg_pw_file = os.getenv("POSTGRES_PASSWORD_FILE")
            if pg_pw_file and Path(pg_pw_file).is_file():
                try:
                    with Path(pg_pw_file).open(encoding="utf-8") as fh:
                        self._pg_pass = fh.read().strip()
                except Exception as exc:
                    logger.debug(
                        "Skipping unreadable Postgres password file: %s",
                        type(exc).__name__,
                    )

    def get_market_snapshot(self, ticker: str) -> MarketContextSnapshot | None:
        clean_ticker = ticker.upper().strip()
        instrument_id = resolve_front_month_instrument(clean_ticker)

        last_price: float | None = None
        bid_price: float | None = None
        ask_price: float | None = None
        spread_bps: float | None = None
        vwap: float | None = None
        volume: float | None = None
        last_tick_at: datetime | None = None

        # 1. Fetch latest reference tick from ClickHouse
        auth = (self._ch_user, self._ch_pass) if self._ch_user and self._ch_pass else None
        id_candidates = _instrument_id_sql_candidates(instrument_id)
        where_inst = _in_clause("instrument_id", id_candidates)
        try:
            with httpx.Client(timeout=self._timeout, auth=auth, trust_env=False) as client:
                query = (
                    f"SELECT event_at, trade_price, last_price, bid_price, ask_price "
                    f"FROM signal_engine.market_reference_ticks "
                    f"WHERE {where_inst} "
                    f"AND (trade_price > 0 OR last_price > 0 OR bid_price > 0) "
                    f"ORDER BY event_at DESC LIMIT 1 FORMAT TabSeparated"
                )
                resp = client.post(self._ch_url, content=query.encode("utf-8"))
                if resp.status_code == 200 and resp.text.strip():
                    parts = resp.text.strip().split("\t")
                    if len(parts) >= 5:
                        raw_ts = parts[0].strip()
                        if raw_ts:
                            try:
                                parsed_ts = datetime.fromisoformat(raw_ts.replace(" ", "T"))
                                last_tick_at = (
                                    parsed_ts.replace(tzinfo=UTC)
                                    if parsed_ts.tzinfo is None
                                    else parsed_ts.astimezone(UTC)
                                )
                            except ValueError:
                                last_tick_at = None
                        tp = float(parts[1]) if parts[1] != "0" else None
                        lp = float(parts[2]) if parts[2] != "0" else None
                        bp = float(parts[3]) if parts[3] != "0" else None
                        ap = float(parts[4]) if parts[4] != "0" else None
                        last_price = tp or lp or bp
                        bid_price = bp
                        ask_price = ap
                        if bp and ap and (bp + ap) > 0:
                            spread_bps = round(((ap - bp) / ((ap + bp) / 2.0)) * 10000.0, 2)

                # Fetch VWAP from recent trade bars
                vwap_query = (
                    f"SELECT sum(sum_pv)/nullIf(sum(sum_qty), 0), sum(sum_qty) "
                    f"FROM signal_engine.features_trade_bar_1m "
                    f"WHERE {where_inst} "
                    f"AND bucket >= now() - INTERVAL 12 HOUR FORMAT TabSeparated"
                )
                vwap_resp = client.post(self._ch_url, content=vwap_query.encode("utf-8"))
                if vwap_resp.status_code == 200 and vwap_resp.text.strip():
                    v_parts = vwap_resp.text.strip().split("\t")
                    if len(v_parts) >= 2:
                        try:
                            if v_parts[0] and v_parts[0] != "\\N":
                                vwap = round(float(v_parts[0]), 2)
                            if v_parts[1] and v_parts[1] != "\\N":
                                volume = round(float(v_parts[1]), 2)
                        except (ValueError, TypeError):
                            pass
        except Exception as ex:
            logger.debug("ClickHouse market tick lookup failed for %s: %s", instrument_id, ex)

        # 2. Fetch recent signals
        signals = self.get_recent_signals(clean_ticker, limit=4)

        return MarketContextSnapshot(
            ticker=clean_ticker,
            instrument_id=instrument_id,
            last_price=last_price,
            bid_price=bid_price,
            ask_price=ask_price,
            spread_bps=spread_bps,
            vwap=vwap,
            volume_24h=volume,
            recent_signals_summary=signals,
            last_tick_at=last_tick_at,
            captured_at=datetime.now(tz=UTC),
        )

    def get_recent_signals(self, ticker: str, *, limit: int = 5) -> tuple[str, ...]:
        clean_ticker = ticker.upper().strip()
        results: list[str] = []

        try:
            import psycopg

            conn = psycopg.connect(
                host=self._pg_host,
                port=self._pg_port,
                dbname=self._pg_db,
                user=self._pg_user,
                password=self._pg_pass,
                connect_timeout=3,
            )
            with conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT signal_type, detected_at, summary "
                    "FROM market_signals "
                    "WHERE ticker = %s "
                    "AND detected_at >= now() - INTERVAL '72 hours' "
                    "ORDER BY detected_at DESC LIMIT %s",
                    (clean_ticker, limit),
                )
                rows = cur.fetchall()
                for sig_type, det_at, summary in rows:
                    if isinstance(det_at, datetime):
                        det_utc = det_at.replace(tzinfo=UTC) if det_at.tzinfo is None else det_at.astimezone(UTC)
                        t_str = det_utc.astimezone(_MSK).strftime("%d.%m %H:%M МСК")
                    else:
                        t_str = str(det_at)
                    short_sum = (summary or "").split("\n")[0][:80]
                    results.append(f"{t_str} · {sig_type}: {short_sum}")
        except Exception as ex:
            logger.debug("PostgreSQL recent signals lookup failed for %s: %s", clean_ticker, ex)

        return tuple(results)
