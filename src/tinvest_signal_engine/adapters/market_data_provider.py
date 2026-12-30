"""Live market data provider adapter implementing MarketDataProviderPort."""

from __future__ import annotations

import contextlib
import json
import logging
import os
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import httpx

from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore
from tinvest_signal_engine.adapters.redis_copilot_memory import connect_copilot_redis
from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
from tinvest_signal_engine.application.trader_copilot import MarketDataProviderPort
from tinvest_signal_engine.domain.futures_expiration import (
    lookup_moex_record,
    resolve_front_month_instrument,
)
from tinvest_signal_engine.domain.number_format import signed_float
from tinvest_signal_engine.domain.pivot_levels import compute_pivot_levels
from tinvest_signal_engine.domain.trader_copilot import (
    InternetNewsItem,
    MarketContextSnapshot,
    format_reply_card_freshness_ru,
)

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
    """Return index-safe ClickHouse instrument_id candidates including mixed-case Si/Eu and perpA."""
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
    if "_" in clean:
        sym, board = clean.split("_", 1)
        if len(sym) > 5 and sym.upper().endswith("PERPA"):
            board_up = board.upper()
            for cand in (f"{sym[:-5].upper()}perpA_{board_up}", f"{sym.upper()}_{board_up}"):
                if cand not in out:
                    out.append(cand)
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
        redis_client: Any = None,
        redis_url: str | None = None,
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
        self._redis_client = redis_client
        self._redis_url = redis_url
        self._redis_init_attempted = redis_client is not None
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

    def _get_redis(self) -> Any:
        if self._redis_client is not None:
            return self._redis_client
        if self._redis_init_attempted:
            return None
        self._redis_init_attempted = True
        self._redis_client = connect_copilot_redis(
            redis_url=self._redis_url,
            timeout_seconds=0.5,
        )
        return self._redis_client

    def _load_redis_dict(self, rc: Any, key: str) -> dict[str, Any]:
        if rc is None:
            return {}
        try:
            raw = rc.get(key)
            if not raw:
                return {}
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            data = json.loads(text)
            return data if isinstance(data, dict) else {}
        except Exception as exc:
            logger.debug("Redis dict load failed for %s: %s", key, type(exc).__name__)
            return {}

    def _format_msk_ts(self, raw_ts: str) -> tuple[str, datetime | None]:
        raw = (raw_ts or "").strip()
        if not raw:
            return "", None
        try:
            dt = datetime.fromisoformat(raw)
        except ValueError:
            return raw, None
        dt_utc = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
        return dt_utc.astimezone(_MSK).strftime("%d.%m.%Y %H:%M МСК"), dt_utc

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
        change_pct: float | None = None
        change_5m_pct: float | None = None
        change_30m_pct: float | None = None
        change_60m_pct: float | None = None
        pdh: float | None = None
        pdl: float | None = None
        prev_close: float | None = None
        pivot_summary: str | None = None
        positions_ratio_summary: str | None = None
        global_venues_summary: str | None = None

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

        # 2. Enrich with Redis MOEX prices, PDH/PDL levels & classic Pivot levels
        rc = self._get_redis()
        if rc is not None:
            moex_prices = self._load_redis_dict(rc, "market:moex:prices")
            moex_levels = self._load_redis_dict(rc, "market:moex:levels")
            p_hit = lookup_moex_record(clean_ticker, moex_prices)
            if p_hit is not None and isinstance(p_hit[1], dict):
                rec = p_hit[1]
                with contextlib.suppress(TypeError, ValueError):
                    if rec.get("change_pct") is not None:
                        change_pct = round(float(rec["change_pct"]), 2)
                    if rec.get("change_5m_pct") is not None:
                        change_5m_pct = round(float(rec["change_5m_pct"]), 2)
                    if last_price is None and rec.get("last"):
                        cand_px = float(rec["last"])
                        if cand_px > 0:
                            last_price = cand_px
                    ref_px = last_price or (
                        float(rec["last"]) if rec.get("last") and float(rec["last"]) > 0 else None
                    )
                    if ref_px is not None and ref_px > 0:
                        px_30m = float(rec.get("px_30m_ago") or 0.0)
                        if px_30m > 0:
                            change_30m_pct = round((ref_px / px_30m - 1.0) * 100.0, 2)
                        px_60m = float(rec.get("px_60m_ago") or 0.0)
                        if px_60m > 0:
                            change_60m_pct = round((ref_px / px_60m - 1.0) * 100.0, 2)
            l_hit = lookup_moex_record(clean_ticker, moex_levels)
            if l_hit is not None and isinstance(l_hit[1], dict):
                lrec = l_hit[1]
                with contextlib.suppress(TypeError, ValueError):
                    raw_pdh = float(lrec.get("pdh") or 0.0)
                    raw_pdl = float(lrec.get("pdl") or 0.0)
                    raw_pc = float(lrec.get("prev_close") or 0.0)
                    pdh = raw_pdh if raw_pdh > 0 else None
                    pdl = raw_pdl if raw_pdl > 0 else None
                    prev_close = raw_pc if raw_pc > 0 else None
                if pdh and pdl and prev_close and last_price and pdh >= pdl:
                    with contextlib.suppress(ValueError):
                        piv = compute_pivot_levels(
                            clean_ticker,
                            pdh=pdh,
                            pdl=pdl,
                            prev_close=prev_close,
                            last_price=last_price,
                        )
                        pivot_summary = (
                            f"Pivot {piv.pivot:.2f} · R1 {piv.r1:.2f} · R2 {piv.r2:.2f} · "
                            f"S1 {piv.s1:.2f} · S2 {piv.s2:.2f} · Зона: {piv.zone_label_ru}"
                        )

            pos_parts: list[str] = []
            try:
                from tinvest_signal_engine.adapters.moex_forts_positioning import (
                    RedisFortsPositioningStore,
                )
                from tinvest_signal_engine.domain.moex_forts_positioning import (
                    format_positioning_badge_ru,
                    resolve_positioning_for_ticker,
                    resolve_positioning_zscores_for_ticker,
                )

                f_snap = RedisFortsPositioningStore(rc).load()
                if f_snap is not None:
                    f_pos = resolve_positioning_for_ticker(f_snap, clean_ticker)
                    if f_pos is not None:
                        f_z = resolve_positioning_zscores_for_ticker(f_snap, clean_ticker)
                        f_badge = format_positioning_badge_ru(
                            f_pos,
                            requested_ticker=clean_ticker,
                            z_scores=f_z,
                        )
                        if f_badge:
                            pos_parts.append(f"{f_badge} (локальный контур MOEX, вторичен для мирового сырья)")
            except Exception as ex:
                logger.debug("MOEX FORTS positioning lookup failed for %s: %s", clean_ticker, ex)

            try:
                from tinvest_signal_engine.adapters.redis_commodity_positions import (
                    RedisCommodityPositionsStore,
                )
                from tinvest_signal_engine.domain.commodity_positions import (
                    format_global_commodity_positioning_badge_ru,
                )

                cp_payload = RedisCommodityPositionsStore(rc).load_payload()
                if cp_payload is not None:
                    gp_badge = format_global_commodity_positioning_badge_ru(
                        clean_ticker,
                        cp_payload,
                    )
                    if gp_badge:
                        pos_parts.append(gp_badge)
            except Exception as ex:
                logger.debug("Global commodity positioning lookup failed for %s: %s", clean_ticker, ex)

            if pos_parts:
                positions_ratio_summary = "\n".join(pos_parts)

            try:
                from tinvest_signal_engine.adapters.redis_global_venues import (
                    RedisGlobalVenueStore,
                )
                from tinvest_signal_engine.domain.global_venues import (
                    format_global_venue_context_for_copilot,
                )

                gv_quotes = RedisGlobalVenueStore(rc).load_quotes()
                if gv_quotes:
                    gv_text = format_global_venue_context_for_copilot(
                        gv_quotes,
                        moex_prices,
                        ticker=clean_ticker,
                    )
                    if gv_text:
                        global_venues_summary = gv_text
            except Exception as ex:
                logger.debug("Global venues lookup failed for %s: %s", clean_ticker, ex)

        # 3. Fetch recent signals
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
            change_pct=change_pct,
            change_5m_pct=change_5m_pct,
            change_30m_pct=change_30m_pct,
            change_60m_pct=change_60m_pct,
            pdh=pdh,
            pdl=pdl,
            prev_close=prev_close,
            pivot_summary=pivot_summary,
            positions_ratio_summary=positions_ratio_summary,
            global_venues_summary=global_venues_summary,
            recent_signals_summary=signals,
            last_tick_at=last_tick_at,
            captured_at=datetime.now(tz=UTC),
        )

    def get_market_overview(self) -> str | None:
        """Build concise live MOEX market breadth/movers/regime overview from Redis."""
        rc = self._get_redis()
        if rc is None:
            return None
        lines: list[str] = []
        try:
            reg_store = RedisMarketRegimeStore(rc)
            regime = reg_store.load_regime()
            if regime is not None:
                lines.append(f"Режим MOEX: {regime.compact_badge_ru}")
            quotes = reg_store.load_global_quotes()
            global_bits: list[str] = []
            for sym, label in (("BZ=F", "Brent"), ("GC=F", "Золото"), ("CNY=X", "USD/CNY")):
                q = next((x for x in quotes if x.symbol == sym and x.price > 0), None)
                if q is not None:
                    chg = f" ({signed_float(q.change_pct, 2)}%)" if q.change_pct is not None else ""
                    global_bits.append(f"{label} {q.price:.2f}{chg}")
            if global_bits:
                lines.append("Глобальный фон: " + " · ".join(global_bits))
        except Exception as exc:
            logger.debug("Regime overview lookup failed: %s", type(exc).__name__)

        moex_prices = self._load_redis_dict(rc, "market:moex:prices")
        movers: list[tuple[str, float]] = []
        up_cnt = 0
        down_cnt = 0
        flat_cnt = 0
        for raw_key, rec in moex_prices.items():
            if not str(raw_key).upper().endswith("_TQBR") or not isinstance(rec, dict):
                continue
            raw_chg = rec.get("change_pct")
            if raw_chg is None:
                continue
            try:
                chg = float(raw_chg)
            except (TypeError, ValueError):
                continue
            sym = str(raw_key).split("_", 1)[0].upper()
            movers.append((sym, chg))
            if chg > 0.05:
                up_cnt += 1
            elif chg < -0.05:
                down_cnt += 1
            else:
                flat_cnt += 1
        if movers:
            lines.append(f"Ширина TQBR: рост {up_cnt} · падение {down_cnt} · без изм. {flat_cnt}")
            by_chg = sorted(movers, key=lambda x: x[1], reverse=True)
            gainers = ", ".join(f"{s} {signed_float(c, 2)}%" for s, c in by_chg[:3] if c > 0)
            losers = ", ".join(f"{s} {signed_float(c, 2)}%" for s, c in reversed(by_chg[-3:]) if c < 0)
            if gainers:
                lines.append(f"Лидеры роста: {gainers}")
            if losers:
                lines.append(f"Лидеры снижения: {losers}")
        try:
            from tinvest_signal_engine.adapters.redis_global_venues import (
                RedisGlobalVenueStore,
            )
            from tinvest_signal_engine.domain.global_venues import (
                format_global_venue_context_for_copilot,
            )

            gv_quotes = RedisGlobalVenueStore(rc).load_quotes()
            if gv_quotes:
                gv_ov = format_global_venue_context_for_copilot(gv_quotes, moex_prices)
                if gv_ov:
                    lines.append(gv_ov)
        except Exception as exc:
            logger.debug("Global venues overview lookup failed: %s", type(exc).__name__)
        return "\n".join(lines).strip() or None

    def get_ticker_news(
        self,
        ticker: str,
        *,
        max_age_hours: float = 72.0,
        limit: int = 4,
    ) -> tuple[InternetNewsItem, ...]:
        """Return strictly fresh ticker news from the local 9-feed Russian NewsHub."""
        rc = self._get_redis()
        if rc is None:
            return ()
        now_utc = datetime.now(tz=UTC)
        items: list[InternetNewsItem] = []
        try:
            articles = RedisNewsHubStore(rc).get_recent_news(
                ticker,
                max_age_hours=max(1, int(max_age_hours)),
                limit=limit,
            )
            for art in articles:
                pub_label, pub_dt = self._format_msk_ts(art.published_at)
                if pub_dt is not None and (now_utc - pub_dt).total_seconds() > max_age_hours * 3600.0:
                    continue
                items.append(
                    InternetNewsItem(
                        title=art.title,
                        source=art.source,
                        summary=art.summary,
                        url=art.url,
                        published_at=pub_label,
                        source_urls=art.source_urls,
                    )
                )
        except Exception as exc:
            logger.debug("Local NewsHub ticker lookup failed for %s: %s", ticker, type(exc).__name__)
        return tuple(items)

    def get_top_market_news(
        self,
        *,
        max_age_hours: float = 48.0,
        limit: int = 5,
    ) -> tuple[InternetNewsItem, ...]:
        """Return top fresh Russian financial news clusters for market overview questions."""
        rc = self._get_redis()
        if rc is None:
            return ()
        items: list[InternetNewsItem] = []
        try:
            store = RedisNewsHubStore(rc)
            clusters = store.recent_clusters(limit=limit, min_impact=25, max_age_hours=max_age_hours)
            if not clusters:
                clusters = store.recent_clusters(limit=limit, min_impact=0, max_age_hours=max_age_hours)
            for c in clusters[:limit]:
                pub_utc = (
                    c.published_at.replace(tzinfo=UTC)
                    if c.published_at.tzinfo is None
                    else c.published_at.astimezone(UTC)
                )
                items.append(
                    InternetNewsItem(
                        title=c.title,
                        source=", ".join(c.sources),
                        summary=c.summary,
                        url=c.url,
                        published_at=pub_utc.astimezone(_MSK).strftime("%d.%m.%Y %H:%M МСК"),
                        source_urls=c.source_urls,
                    )
                )
        except Exception as exc:
            logger.debug("Local NewsHub market overview lookup failed: %s", type(exc).__name__)
        return tuple(items)

    def get_reply_card_freshness(
        self,
        chat_id: int | str,
        message_id: int,
        *,
        now_utc: datetime | None = None,
    ) -> str | None:
        """Build a freshness/status banner for a replied Telegram signal card from Redis."""
        rc = self._get_redis()
        if rc is None:
            return None
        ref_now = now_utc or datetime.now(tz=UTC)
        if ref_now.tzinfo is None:
            ref_now = ref_now.replace(tzinfo=UTC)
        lc = self._load_redis_dict(rc, f"lifecycle:msg:{chat_id}:{message_id}")
        if lc:
            opened_raw = str(lc.get("opened_at") or "").strip()
            opened_dt: datetime | None = None
            if opened_raw:
                with contextlib.suppress(ValueError):
                    opened_dt = datetime.fromisoformat(opened_raw.replace("Z", "+00:00"))
            entry_px: float | None = None
            with contextlib.suppress(TypeError, ValueError):
                raw_ep = lc.get("entry_price")
                if raw_ep is not None:
                    entry_px = float(raw_ep)
            note = format_reply_card_freshness_ru(
                opened_at_utc=opened_dt,
                now_utc=ref_now,
                post_status=str(lc.get("post_status") or ""),
                horizon=str(lc.get("horizon") or "INTRADAY"),
                entry_price=entry_px,
            )
            if note:
                return note
        msg_rec = self._load_redis_dict(rc, f"copilot:msg:{chat_id}:{message_id}")
        if msg_rec and msg_rec.get("ts") is not None:
            with contextlib.suppress(TypeError, ValueError, OSError):
                ts_dt = datetime.fromtimestamp(float(msg_rec["ts"]), tz=UTC)
                return format_reply_card_freshness_ru(
                    opened_at_utc=ts_dt,
                    now_utc=ref_now,
                )
        return None

    def get_recent_signals(self, ticker: str, *, limit: int = 5) -> tuple[str, ...]:
        clean_ticker = ticker.upper().strip()
        results: list[str] = []
        now_utc = datetime.now(tz=UTC)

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
                    "AND detected_at >= now() - INTERVAL '24 hours' "
                    "ORDER BY detected_at DESC LIMIT %s",
                    (clean_ticker, limit),
                )
                rows = cur.fetchall()
                for sig_type, det_at, summary in rows:
                    age_tag = ""
                    if isinstance(det_at, datetime):
                        det_utc = det_at.replace(tzinfo=UTC) if det_at.tzinfo is None else det_at.astimezone(UTC)
                        t_str = det_utc.astimezone(_MSK).strftime("%d.%m %H:%M МСК")
                        age_min = max(0, int((now_utc - det_utc).total_seconds() // 60))
                        if age_min <= 15:
                            age_tag = f" [свежий, {age_min} мин назад]"
                        elif age_min <= 90:
                            age_tag = (
                                f" [устаревающий, {age_min} мин назад — "
                                "НЕ считать актуальным без подтверждения текущей ценой/Δ5м]"
                            )
                        else:
                            age_h = max(1, round(age_min / 60))
                            age_tag = f" [АРХИВ, {age_h} ч назад — НЕ текущий импульс]"
                    else:
                        t_str = str(det_at)
                    short_sum = (summary or "").split("\n")[0][:80]
                    results.append(f"{t_str}{age_tag} · {sig_type}: {short_sum}")
        except Exception as ex:
            logger.debug("PostgreSQL recent signals lookup failed for %s: %s", clean_ticker, ex)

        return tuple(results)
