"""MOEX ISS bond universe/history fetcher and medium-term (5-20d) LONG-ONLY bond swing scanner."""

from __future__ import annotations

import contextlib
import logging
import ssl
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any

import httpx

from tinvest_signal_engine.adapters.clickhouse_swing_store import ClickHouseSwingStore
from tinvest_signal_engine.adapters.redis_signal_lifecycle import (
    RedisSignalLifecycleStore,
)
from tinvest_signal_engine.adapters.redis_swing_store import RedisSwingStore
from tinvest_signal_engine.domain.indicators.bond_lab_patterns import (
    BOND_LAB_DETECTORS,
    BondDailyBar,
    _bond_issuer_key,
    _eval_ns_coupon,
    _fit_ns_coupon,
    compute_bond_lagged_cmom60,
    detect_bond_lab_candidates,
)
from tinvest_signal_engine.domain.signal_horizon import (
    ActiveSwingState,
    decide_swing_position_action,
)
from tinvest_signal_engine.domain.signal_lifecycle import SignalFollowupRecord
from tinvest_signal_engine.domain.swing_lifecycle import (
    build_swing_outcome_from_state,
)

logger = logging.getLogger(__name__)

BOND_MIN_DAILY_TURNOVER_RUB = 40_000_000.0
_RUB_CURRENCIES = frozenset({"SUR", "RUB", ""})
_FORBIDDEN_BOND_ALIAS_TOKENS: tuple[str, ...] = ("cny", "usd", "eur", "юан", "дол", "суб")


@dataclass(frozen=True, slots=True)
class BondUniverseItem:
    """Liquid RUB bond metadata from MOEX ISS snapshot."""

    ticker: str
    instrument_id: str
    class_code: str
    short_name: str
    last_price: float
    turnover_rub: float
    yield_pct: float | None = None
    duration_days: float | None = None
    coupon_pct: float | None = None
    maturity_date: str | None = None


def _opt_float(val: object) -> float | None:
    if val in (None, ""):
        return None
    try:
        num = float(val)  # type: ignore[arg-type]
        return num if num == num else None
    except (TypeError, ValueError):
        return None


def fetch_moex_iss_bond_universe(
    *,
    min_turnover_rub: float = BOND_MIN_DAILY_TURNOVER_RUB,
    boards: tuple[str, ...] = ("TQOB", "TQCB"),
    max_per_board: int = 40,
    client: httpx.Client | None = None,
) -> list[BondUniverseItem]:
    """Fetch liquid RUB bonds (turnover >= min_turnover_rub) from MOEX ISS TQOB/TQCB."""
    owns_client = client is None
    http = client or httpx.Client(
        timeout=12.0, trust_env=False, verify=ssl.create_default_context()
    )
    items: list[BondUniverseItem] = []
    try:
        for board in boards:
            cc = board.strip().upper()
            url = (
                f"https://iss.moex.com/iss/engines/stock/markets/bonds/"
                f"boards/{cc}/securities.json"
            )
            params = {
                "iss.meta": "off",
                "iss.only": "securities,marketdata",
                "securities.columns": "SECID,SHORTNAME,MATDATE,COUPONPERCENT,CURRENCYID,FACEUNIT",
                "marketdata.columns": "SECID,LAST,VALTODAY,YIELD,DURATION",
            }
            resp = http.get(url, params=params)
            if resp.status_code != 200:
                logger.debug("MOEX ISS bond universe HTTP %s for %s", resp.status_code, cc)
                continue
            data = resp.json() or {}
            sec_block = data.get("securities") or {}
            md_block = data.get("marketdata") or {}
            sec_cols = {str(c): i for i, c in enumerate(sec_block.get("columns") or [])}
            md_cols = {str(c): i for i, c in enumerate(md_block.get("columns") or [])}
            sec_map: dict[str, dict[str, Any]] = {}
            for row in sec_block.get("data") or []:
                secid = str(row[sec_cols["SECID"]] or "").strip().upper()
                if not secid:
                    continue
                curr = str(row[sec_cols["CURRENCYID"]] or "").strip().upper()
                if curr not in _RUB_CURRENCIES:
                    continue
                if "FACEUNIT" in sec_cols:
                    face_unit = str(row[sec_cols["FACEUNIT"]] or "").strip().upper()
                    if face_unit not in _RUB_CURRENCIES:
                        continue
                short_name = str(row[sec_cols["SHORTNAME"]] or secid).strip()
                matdate = str(row[sec_cols["MATDATE"]] or "").strip() or None
                coupon_pct = _opt_float(row[sec_cols["COUPONPERCENT"]])
                # Filter floaters, CPI linkers, FX/subordinated/perpetual issues BEFORE top-N slicing.
                if matdate and matdate.startswith("0000"):
                    continue
                if any(tok in short_name.lower() for tok in _FORBIDDEN_BOND_ALIAS_TOKENS):
                    continue
                if cc == "TQOB":
                    if not secid.startswith("SU26") or coupon_pct is None or coupon_pct <= 0.0:
                        continue
                elif cc == "TQCB":
                    if coupon_pct is None or coupon_pct < 5.0:
                        continue
                sec_map[secid] = {
                    "short_name": short_name,
                    "matdate": matdate,
                    "coupon_pct": coupon_pct,
                }
            board_items: list[BondUniverseItem] = []
            for row in md_block.get("data") or []:
                secid = str(row[md_cols["SECID"]] or "").strip().upper()
                meta = sec_map.get(secid)
                if meta is None:
                    continue
                last_px = _opt_float(row[md_cols["LAST"]]) or 0.0
                val_today = _opt_float(row[md_cols["VALTODAY"]]) or 0.0
                if last_px <= 0.0 or val_today < min_turnover_rub:
                    continue
                board_items.append(
                    BondUniverseItem(
                        ticker=secid,
                        instrument_id=f"{secid}_{cc}",
                        class_code=cc,
                        short_name=meta["short_name"],
                        last_price=last_px,
                        turnover_rub=val_today,
                        yield_pct=_opt_float(row[md_cols["YIELD"]]),
                        duration_days=_opt_float(row[md_cols["DURATION"]]),
                        coupon_pct=meta["coupon_pct"],
                        maturity_date=meta["matdate"],
                    )
                )
            board_items.sort(key=lambda x: x.turnover_rub, reverse=True)
            items.extend(board_items[: max(1, int(max_per_board))])
    except Exception as exc:
        logger.warning("MOEX ISS bond universe fetch failed: %s", type(exc).__name__)
    finally:
        if owns_client:
            with contextlib.suppress(Exception):
                http.close()
    return items


def fetch_moex_iss_bond_daily_bars(
    ticker: str,
    class_code: str,
    *,
    days: int = 365,
    coupon_pct: float | None = None,
    client: httpx.Client | None = None,
) -> tuple[BondDailyBar, ...]:
    """Fetch daily OHLC + yield/duration history from MOEX ISS for TQOB/TQCB bonds."""
    cc = class_code.strip().upper()
    if cc not in {"TQOB", "TQCB", "TQOD", "TQIR"}:
        return ()
    from_date = (datetime.now(tz=UTC) - timedelta(days=days)).strftime("%Y-%m-%d")
    url = (
        f"https://iss.moex.com/iss/history/engines/stock/markets/bonds/"
        f"boards/{cc}/securities/{ticker.strip().upper()}.json"
    )
    owns_client = client is None
    http = client or httpx.Client(
        timeout=10.0, trust_env=False, verify=ssl.create_default_context()
    )
    out: list[BondDailyBar] = []
    seen_dates: set[str] = set()
    try:
        start = 0
        for _ in range(10):
            params = {
                "iss.meta": "off",
                "from": from_date,
                "start": str(start),
                "history.columns": (
                    "TRADEDATE,OPEN,HIGH,LOW,CLOSE,VALUE,VOLUME,NUMTRADES,YIELDCLOSE,DURATION"
                ),
            }
            resp = http.get(url, params=params)
            if resp.status_code != 200:
                break
            hist = (resp.json() or {}).get("history") or {}
            cols = {str(c): i for i, c in enumerate(hist.get("columns") or [])}
            rows = hist.get("data") or []
            if not cols or not rows:
                break
            added = 0
            for row in rows:
                td = str(row[cols["TRADEDATE"]] or "").strip()
                if not td or td in seen_dates:
                    continue
                o = _opt_float(row[cols["OPEN"]])
                h = _opt_float(row[cols["HIGH"]])
                lo = _opt_float(row[cols["LOW"]])
                c = _opt_float(row[cols["CLOSE"]])
                if not (o and h and lo and c and min(o, h, lo, c) > 0.0):
                    continue
                seen_dates.add(td)
                dt = datetime.fromisoformat(td).replace(tzinfo=UTC)
                nt_val = _opt_float(row[cols["NUMTRADES"]]) if "NUMTRADES" in cols else None
                out.append(
                    BondDailyBar(
                        ts=dt,
                        open=o,
                        high=h,
                        low=lo,
                        close=c,
                        volume=_opt_float(row[cols["VOLUME"]]) or 0.0,
                        value_rub=_opt_float(row[cols["VALUE"]]) or 0.0,
                        yield_close=_opt_float(row[cols["YIELDCLOSE"]]),
                        duration_days=_opt_float(row[cols["DURATION"]]),
                        coupon_pct=coupon_pct,
                        num_trades=max(0, int(nt_val)) if nt_val is not None else 0,
                    )
                )
                added += 1
            if len(rows) < 100 or added == 0:
                break
            start += len(rows)
        out.sort(key=lambda b: b.ts)
    except Exception as exc:
        logger.debug("MOEX ISS bond history failed for %s (%s): %s", ticker, cc, type(exc).__name__)
        return ()
    finally:
        if owns_client:
            with contextlib.suppress(Exception):
                http.close()
    return tuple(out)


def run_bond_swing_scan_once(
    *,
    send: bool = True,
    min_turnover_rub: float = BOND_MIN_DAILY_TURNOVER_RUB,
    max_per_day: int = 3,
    rc: Any | None = None,
    now_utc: datetime | None = None,
    event_catalyst_gate: bool | None = None,
) -> dict[str, Any]:
    """Scan liquid TQOB/TQCB bonds using registered Bond Pattern Lab detectors into SWING."""
    if not BOND_LAB_DETECTORS:
        return {
            "scanned": 0,
            "candidates": 0,
            "eligible": 0,
            "sent": 0,
            "reason": "no_bond_detectors",
        }

    from tinvest_signal_engine.services.market_pulse import build_redis_client
    from tinvest_signal_engine.services.swing_lab_service import (
        resolve_effective_swing_approval,
    )
    from tinvest_signal_engine.services.swing_scanner_service import (
        _evaluate_swing_event_gate_and_enrich,
        _load_or_refresh_swing_winrates,
        _reconcile_active_swings,
        _resolve_swing_event_gate_config,
        _resolve_swing_telegram_target,
        _send_swing_alert,
        fetch_moex_iss_daily_bars,
        is_swing_strategy_approved,
        resolve_swing_win_rate_pct,
    )

    redis_client = rc if rc is not None else build_redis_client()
    if redis_client is None:
        return {"scanned": 0, "candidates": 0, "eligible": 0, "sent": 0, "reason": "redis_unavailable"}

    now = (now_utc or datetime.now(tz=UTC)).astimezone(UTC)
    universe = fetch_moex_iss_bond_universe(min_turnover_rub=min_turnover_rub)
    if not universe:
        return {"scanned": 0, "candidates": 0, "eligible": 0, "sent": 0, "reason": "empty_universe"}

    store = RedisSwingStore(redis_client)
    rgbi_bars = store.load_cached_bars("RGBI_SNDX")
    if not rgbi_bars or len(rgbi_bars) < 22:
        rgbi_bars = fetch_moex_iss_daily_bars("RGBI", "SNDX", days=200)
        if rgbi_bars:
            store.save_cached_bars("RGBI_SNDX", rgbi_bars)

    def _fetch_item(item: BondUniverseItem) -> tuple[BondUniverseItem, tuple[BondDailyBar, ...]]:
        bars = fetch_moex_iss_bond_daily_bars(
            item.ticker,
            item.class_code,
            days=260,
            coupon_pct=item.coupon_pct,
        )
        return item, bars

    results: list[tuple[BondUniverseItem, tuple[BondDailyBar, ...]]] = []
    with ThreadPoolExecutor(max_workers=2) as pool:
        results.extend(pool.map(_fetch_item, universe))

    # Build exact same-date SU26* fixed-coupon OFZ curve from already-fetched TQOB bars (zero extra HTTP).
    curve_raw: dict[date, list[tuple[str, float, float]]] = defaultdict(list)
    ofz_coupons: dict[str, float] = {}
    for item, bars in results:
        if (
            item.class_code != "TQOB"
            or not item.ticker.startswith("SU26")
            or item.coupon_pct is None
        ):
            continue
        ofz_coupons[item.ticker] = float(item.coupon_pct)
        for bar in bars:
            if (
                bar.yield_close is not None
                and bar.duration_days is not None
                and 5.0 <= bar.yield_close <= 30.0
                and bar.duration_days >= 60.0
            ):
                curve_raw[bar.ts.date()].append(
                    (item.ticker, float(bar.duration_days), float(bar.yield_close))
                )
    ofz_curve_by_date: dict[date, tuple[tuple[str, float, float], ...]] = {
        dt: tuple(sorted(pts, key=lambda x: x[1])) for dt, pts in curve_raw.items()
    }

    # Build peer 4p NS+Coupon G-spread map across clean fixed-coupon TQCB bars (zero extra HTTP).
    ns4_by_date = {}
    for dt, pts in ofz_curve_by_date.items():
        pts4 = [
            (d_val, y_val, float(ofz_coupons[pt_tk]))
            for pt_tk, d_val, y_val in pts
            if d_val >= 120.0 and 5.0 <= y_val <= 30.0 and pt_tk in ofz_coupons
        ]
        beta4 = _fit_ns_coupon(pts4)
        if beta4 is not None:
            ns4_by_date[dt] = beta4
    peer_g4_by_date: dict[date, dict[str, tuple[str, float]]] = defaultdict(dict)
    for item, bars in results:
        if item.class_code != "TQCB" or item.coupon_pct is None or item.coupon_pct < 5.0:
            continue
        iss_key = _bond_issuer_key(item.short_name, item.ticker)
        for bar in bars:
            beta4 = ns4_by_date.get(bar.ts.date())
            if (
                beta4 is None
                or bar.yield_close is None
                or bar.duration_days is None
                or not (150.0 <= bar.duration_days <= 950.0)
                or not (10.0 <= bar.yield_close <= 24.0)
            ):
                continue
            bar_cpn = float(bar.coupon_pct if bar.coupon_pct is not None else item.coupon_pct)
            g4 = float(bar.yield_close) - _eval_ns_coupon(beta4, float(bar.duration_days), bar_cpn)
            if 0.5 <= g4 <= 5.5:
                peer_g4_by_date[bar.ts.date()][item.ticker] = (iss_key, g4)

    # Build peer lagged 60-bar beta-stripped credit-momentum map across clean TQCB (zero extra HTTP).
    rgbi_close_by_date = {rb.ts.date(): float(rb.close) for rb in rgbi_bars if rb.close > 0.0}
    peer_cmom60_by_date: dict[date, dict[str, tuple[str, float]]] = defaultdict(dict)
    for item, bars in results:
        if item.class_code != "TQCB" or item.coupon_pct is None or item.coupon_pct < 5.0:
            continue
        iss_key = _bond_issuer_key(item.short_name, item.ticker)
        for idx in range(62, len(bars)):
            bar = bars[idx]
            if (
                bar.yield_close is None
                or bar.duration_days is None
                or not (150.0 <= bar.duration_days <= 950.0)
                or not (10.0 <= bar.yield_close <= 20.0)
            ):
                continue
            cmom60 = compute_bond_lagged_cmom60(bars, rgbi_close_by_date, idx, window=60)
            if cmom60 is not None:
                peer_cmom60_by_date[bar.ts.date()][item.ticker] = (iss_key, cmom60)

    candidates = []
    prices_map: dict[str, dict[str, float]] = {}
    for item, bars in results:
        prices_map[item.instrument_id] = {"last": item.last_price}
        if len(bars) < 20:
            continue
        dtm: int | None = None
        if item.maturity_date:
            with contextlib.suppress(ValueError):
                mat_d = datetime.fromisoformat(item.maturity_date).date()
                dtm = max(0, (mat_d - now.date()).days)
        cands = detect_bond_lab_candidates(
            item.ticker,
            item.instrument_id,
            bars,
            rgbi_bars=rgbi_bars,
            alias=item.short_name,
            coupon_pct=item.coupon_pct,
            duration_days=item.duration_days,
            days_to_maturity=dtm,
            ofz_curve_by_date=ofz_curve_by_date,
            ofz_coupons=ofz_coupons,
            peer_g4_by_date=peer_g4_by_date,
            peer_cmom60_by_date=peer_cmom60_by_date,
        )
        candidates.extend(cands)

    candidates.sort(key=lambda c: (c.confluence_score, c.risk_reward, c.potential_pct), reverse=True)
    for cand in candidates:
        store.record_shadow_event(cand.to_dict())

    token, chat_id, thread_id = _resolve_swing_telegram_target()
    topic_configured = bool(token and chat_id and thread_id is not None)
    lstore = RedisSignalLifecycleStore(redis_client)
    ch_store = ClickHouseSwingStore()
    _reconcile_active_swings(
        store,
        lstore,
        prices_map,
        chat_id=chat_id,
        send_replies=send and topic_configured,
        ch_store=ch_store,
    )

    approved_by_class = resolve_effective_swing_approval(redis_client) or {}
    eligible = []
    for cand in candidates:
        if not is_swing_strategy_approved(
            cand.signal_type,
            cand.instrument_id,
            approved_by_class=approved_by_class,
        ):
            continue
        if store.is_on_cooldown(cand.ticker, cand.signal_type, now=now):
            continue
        eligible.append(cand)
    eligible = eligible[: max(0, int(max_per_day))]

    sent = 0
    skipped_no_event_catalyst = 0
    gate_enabled, gate_fail_closed = _resolve_swing_event_gate_config(event_catalyst_gate)
    if send and topic_configured and token is not None and chat_id is not None and thread_id is not None:
        wr_map = _load_or_refresh_swing_winrates(redis_client)
        for cand in eligible:
            active = store.get_active_swing(cand.ticker)
            if decide_swing_position_action(active, cand) == "SKIP_ACTIVE":
                continue
            pre_llm: dict[str, Any] | None = None
            if gate_enabled:
                allowed, pre_llm, gate_dec = _evaluate_swing_event_gate_and_enrich(
                    cand,
                    gate_enabled=gate_enabled,
                    fail_closed=gate_fail_closed,
                    rc=redis_client,
                )
                if not allowed:
                    skipped_no_event_catalyst += 1
                    logger.info(
                        "Bond SWING event-catalyst gate blocked %s (%s): %s [%s]",
                        cand.ticker,
                        cand.signal_type,
                        gate_dec.reason_code,
                        gate_dec.reason_ru,
                    )
                    continue
            msg_id = _send_swing_alert(
                cand,
                token=token,
                chat_id=chat_id,
                thread_id=thread_id,
                win_rate_pct=resolve_swing_win_rate_pct(
                    wr_map,
                    signal_type=cand.signal_type,
                    instrument_id=cand.instrument_id,
                ),
                precomputed_llm=pre_llm,
            )
            if msg_id is None:
                continue
            store.mark_sent(cand.ticker, cand.signal_type, now=now)
            sig_id = f"bond:{cand.ticker}:{cand.signal_type}:{int(now.timestamp())}"
            new_state = ActiveSwingState(
                ticker=cand.ticker,
                root=cand.ticker,
                signal_type=cand.signal_type,
                direction="long",
                entry_mid=cand.entry_mid,
                stop_price=cand.stop_price,
                tp1_price=cand.tp1_price,
                tp2_price=cand.tp2_price,
                potential_pct=cand.potential_pct,
                confluence_score=cand.confluence_score,
                opened_at=now,
                message_id=msg_id,
                signal_id=sig_id,
                instrument_id=cand.instrument_id,
                peak_price=cand.entry_mid,
            )
            store.save_active_swing(new_state)
            with contextlib.suppress(Exception):
                ch_store.upsert_outcome(
                    build_swing_outcome_from_state(new_state, status="OPEN", now=now)
                )
            lstore.save_followup(
                SignalFollowupRecord(
                    signal_id=sig_id,
                    ticker=cand.ticker,
                    instrument_id=cand.instrument_id,
                    signal_type=cand.signal_type,
                    direction="long",
                    entry_price=cand.entry_mid,
                    chat_id=chat_id,
                    message_id=msg_id,
                    opened_at=now,
                    entry_regime="SWING",
                    stop_price=cand.stop_price,
                    horizon="SWING",
                    tp1_price=cand.tp1_price,
                    tp2_price=cand.tp2_price,
                )
            )
            sent += 1

    return {
        "scanned": len(results),
        "candidates": len(candidates),
        "eligible": len(eligible),
        "sent": sent,
        "skipped_no_event_catalyst": skipped_no_event_catalyst,
        "topic_configured": topic_configured,
    }
