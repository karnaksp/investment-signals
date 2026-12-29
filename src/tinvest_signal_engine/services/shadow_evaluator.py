"""Lightweight 60s background evaluator: live shadow detectors, signal lifecycle replies, and breaking news."""

from __future__ import annotations

import json
import logging
import math
import os
import time
from collections.abc import Mapping
from dataclasses import replace as dc_replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore
from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
from tinvest_signal_engine.adapters.redis_signal_lifecycle import (
    RedisSignalLifecycleStore,
)
from tinvest_signal_engine.adapters.redis_trader_profile import RedisTraderProfileStore
from tinvest_signal_engine.application.breaking_news_alerts import (
    is_duplicate_of_recent_breaking,
    passes_deterministic_fallback,
    select_breaking_news_alerts,
)
from tinvest_signal_engine.domain.futures_expiration import (
    is_expired_quarterly_forts_contract,
    lookup_moex_record,
)
from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
    ALPHA_LAB_OKX_CRYPTO_PAIRS,
    ALPHA_LAB_SHADOW_SIGNAL_TYPES,
    OkxMoexBasisBaseline,
    OkxMoexFastBasisState,
    TradeBar5m,
    compute_okx_moex_basis_baseline,
    compute_okx_moex_fast_basis_state,
    compute_okx_rsj_48,
    evaluate_alpha_lab_iter5_5m_universe,
    evaluate_okx_moex_basis_jump_mr,
    evaluate_okx_moex_basis_z_reversion,
    evaluate_okx_moex_fast_basis_rsj,
    evaluate_okx_moex_multicoin_basis_mr,
    is_alpha_lab_moex33_instrument,
)
from tinvest_signal_engine.domain.indicators.global_parity import (
    detect_global_commodity_lead_moex_lag,
)
from tinvest_signal_engine.domain.indicators.moex_relative_value import (
    ENERGY_FX_EXPORTER_PAIRS,
    GOLD_MINER_CATCHUP_PAIRS,
    detect_energy_fx_exporter_catchup,
    detect_gold_miner_catchup,
)
from tinvest_signal_engine.domain.indicators.moex_session_patterns import (
    detect_clearing_trap_rebound,
    detect_evening_thin_dislocation,
    detect_morning_open_gap_play,
)
from tinvest_signal_engine.domain.indicators.moex_wave2_patterns import (
    detect_multiday_dump_bounce,
    detect_oi_short_squeeze_fade,
    detect_orb_breakdown_trend_down,
    detect_prev_day_open_reversion,
    detect_vwap_trend_pullback_short,
)
from tinvest_signal_engine.domain.key_levels import compute_global_moex_parity
from tinvest_signal_engine.domain.macro_calendar import (
    MacroEventCalendar,
    parse_macro_calendar_payload,
)
from tinvest_signal_engine.domain.market_regime import (
    MoexSessionPhase,
    classify_moex_session_phase,
)
from tinvest_signal_engine.domain.shadow_calibration import (
    CLEARING_CAL,
    ENERGY_FX_CATCHUP_CAL,
    EVENING_DISLOCATION_CAL,
    FUTURES_BULL_TRAP_CAL,
    GOLD_MINER_CATCHUP_CAL,
    MORNING_GAP_CAL,
    MULTIDAY_DUMP_BOUNCE_CAL,
    OI_SQUEEZE_FADE_CAL,
    ORB_TREND_DOWN_CAL,
    PREV_DAY_OPEN_REV_CAL,
    TQBR_TRAP_CAL,
    VWAP_PULLBACK_SHORT_CAL,
    is_main_session_msk,
)
from tinvest_signal_engine.domain.signal_lifecycle import evaluate_tracked_signal

if TYPE_CHECKING:
    from datetime import date

logger = logging.getLogger(__name__)

KEY_MOEX_PRICES = "market:moex:prices"
KEY_MOEX_LEVELS = "market:moex:levels"
KEY_SHADOW_LIVE_EVENTS = "shadow:live:events"
KEY_SHADOW_COOLDOWN_PREFIX = "shadow:live:cd:"
SHADOW_LIVE_COOLDOWN_SECONDS = 3600
KEY_BREAKING_SENT_SET = "news:breaking:sent_ids"
KEY_BREAKING_HOURLY = "news:breaking:hourly"
KEY_BREAKING_RECENT_SIGS = "news:breaking:recent_sigs"
KEY_BREAKING_GATE_PREFIX = "llm:breaking_gate:v1:"
MAX_SHADOW_EVENTS = 500


def _fmt_signed_bps_0(val: float) -> str:
    return "0" if abs(val) < 0.5 else f"{val:+.0f}"


def _load_json_dict(rc: Any, key: str) -> dict[str, Any]:
    raw = rc.get(key)
    if not raw:
        return {}
    try:
        text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
        data = json.loads(text)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _backfill_missing_prices_from_levels(
    prices: Mapping[str, dict[str, float]],
    levels: Mapping[str, Mapping[str, float]],
    *,
    today: date,
) -> dict[str, dict[str, float]]:
    """Fill active instruments missing from today's fast price tick using 7d levels closes (0 extra DB queries)."""
    merged: dict[str, dict[str, float]] = dict(prices)
    for inst, rec in (levels or {}).items():
        if inst in merged or not isinstance(rec, Mapping):
            continue
        if is_expired_quarterly_forts_contract(inst, today=today):
            continue
        last_px = float(rec.get("last") or 0.0)
        if last_px <= 0:
            continue
        prev_close = float(rec.get("prev_close") or 0.0)
        chg = ((last_px - prev_close) / prev_close) * 100.0 if prev_close > 0 else 0.0
        merged[inst] = {
            "last": round(last_px, 6),
            "change_pct": round(chg, 3),
            "change_5m_pct": 0.0,
        }
    return merged


_MOEX_PRICES_TTL_SECONDS = 3600
_MOEX_LEVELS_TTL_SECONDS = 21600
_MOEX_LEVELS_REFRESH_BELOW_TTL = 18000
_MOEX_LEVELS_FAILURE_BACKOFF_SECONDS = 300.0
_MOEX_LEVELS_RETRY_AFTER_MONO: float = 0.0


def refresh_moex_caches_in_redis(rc: Any) -> tuple[dict[str, dict[str, float]], dict[str, dict[str, float]]]:
    """Fetch latest MOEX prices (fast, every tick) and PDH/PDL levels (hourly, 6h TTL with backoff)."""
    global _MOEX_LEVELS_RETRY_AFTER_MONO

    from tinvest_signal_engine.config import load_secret
    from tinvest_signal_engine.services.market_pulse import ClickHouseMoexStatsAdapter

    prices = _load_json_dict(rc, KEY_MOEX_PRICES)
    levels = _load_json_dict(rc, KEY_MOEX_LEVELS)

    ch_url = (os.getenv("CLICKHOUSE_HTTP_URL") or "").strip()
    ch_user = (os.getenv("CLICKHOUSE_USERNAME") or os.getenv("CLICKHOUSE_USER") or "investment_signals").strip()
    ch_db = (os.getenv("CLICKHOUSE_DATABASE") or os.getenv("CLICKHOUSE_DB") or "signal_engine").strip()
    ch_pass = (
        os.getenv("CLICKHOUSE_PASSWORD")
        or load_secret("CLICKHOUSE_PASSWORD", service_name="delivery_worker")
        or ""
    ).strip()
    if not (ch_url and ch_pass):
        return prices, levels

    today_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    adapter = ClickHouseMoexStatsAdapter(
        base_url=ch_url,
        database=ch_db,
        username=ch_user,
        password=ch_pass,
        timeout_seconds=15.0,
    )
    try:
        # Step A: fast latest prices first (~2.8s) so live UI/signals never wait on heavy 7d scan.
        fresh_prices = adapter.fetch_latest_prices()
        if fresh_prices:
            fresh_prices = {
                k: v
                for k, v in fresh_prices.items()
                if not is_expired_quarterly_forts_contract(k, today=today_msk)
            }
        if fresh_prices:
            fresh_prices = _backfill_missing_prices_from_levels(
                fresh_prices, levels, today=today_msk
            )
            rc.set(
                KEY_MOEX_PRICES,
                json.dumps(fresh_prices, ensure_ascii=False),
                ex=_MOEX_PRICES_TTL_SECONDS,
            )
            prices = fresh_prices

        # Step B: heavy 7d PDH/PDL scan once per hour with 6h stale-while-revalidate TTL and 5m failure backoff.
        try:
            levels_ttl = int(rc.ttl(KEY_MOEX_LEVELS))
        except Exception:
            levels_ttl = -2
        now_mono = time.monotonic()
        if (not levels or levels_ttl < _MOEX_LEVELS_REFRESH_BELOW_TTL) and now_mono >= _MOEX_LEVELS_RETRY_AFTER_MONO:
            fresh_levels = adapter.fetch_prev_day_levels()
            if fresh_levels:
                fresh_levels = {
                    k: v
                    for k, v in fresh_levels.items()
                    if not is_expired_quarterly_forts_contract(k, today=today_msk)
                }
            if fresh_levels:
                rc.set(
                    KEY_MOEX_LEVELS,
                    json.dumps(fresh_levels, ensure_ascii=False),
                    ex=_MOEX_LEVELS_TTL_SECONDS,
                )
                levels = fresh_levels
                _MOEX_LEVELS_RETRY_AFTER_MONO = 0.0
                if fresh_prices:
                    backfilled = _backfill_missing_prices_from_levels(
                        fresh_prices, levels, today=today_msk
                    )
                    if len(backfilled) > len(fresh_prices):
                        rc.set(
                            KEY_MOEX_PRICES,
                            json.dumps(backfilled, ensure_ascii=False),
                            ex=_MOEX_PRICES_TTL_SECONDS,
                        )
                        prices = backfilled
            else:
                _MOEX_LEVELS_RETRY_AFTER_MONO = now_mono + _MOEX_LEVELS_FAILURE_BACKOFF_SECONDS
                logger.warning(
                    "MOEX prev-day levels refresh returned empty; backing off for %ds",
                    int(_MOEX_LEVELS_FAILURE_BACKOFF_SECONDS),
                )
    finally:
        adapter.close()
    return prices, levels


def _load_manual_overrides(rc: Any, key: str) -> dict[str, str]:
    """Read manual Cockpit overrides supporting both Redis HASH and JSON string formats."""
    try:
        raw_hash = rc.hgetall(key)
        if isinstance(raw_hash, Mapping) and raw_hash:
            out: dict[str, str] = {}
            for k, v in raw_hash.items():
                ks = k.decode("utf-8") if isinstance(k, (bytes, bytearray)) else str(k)
                vs = v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else str(v)
                if vs.upper() in {"LIVE", "SHADOW", "OFF"}:
                    out[ks] = vs.upper()
            if out:
                return out
    except Exception as exc:
        logger.debug("Ignored recoverable error: %s", type(exc).__name__)
    raw_dict = _load_json_dict(rc, key)
    return {
        str(k): str(v).upper()
        for k, v in raw_dict.items()
        if str(v).upper() in {"LIVE", "SHADOW", "OFF"}
    }


def _evaluate_live_futures_traps(
    rc: Any,
    *,
    ts: datetime,
) -> list[dict[str, object]]:
    """Lightweight 5m-throttled ClickHouse query for SPBFUT futures and top-10 TQBR 5m traps."""
    if not is_main_session_msk(ts):
        return []
    cd_key = "shadow:fut_trap:last_check"
    try:
        if not rc.set(cd_key, "1", nx=True, ex=300):
            return []
    except TypeError:
        if rc.get(cd_key):
            return []
        rc.set(cd_key, "1", ex=300)
    except Exception:
        return []

    from collections import defaultdict

    from tinvest_signal_engine.services.phase6_audit import (
        TOP10_TQBR_SHADOW,
        _ch_query,
        _clickhouse_config,
        _safe_ch_db,
    )

    try:
        _, ch_db, _, _ = _clickhouse_config()
        ch_db = _safe_ch_db(ch_db)
        since = (ts - timedelta(minutes=90)).strftime("%Y-%m-%d %H:%M:%S")
        since_date = (ts - timedelta(minutes=90)).strftime("%Y-%m-%d")
        tqbr_in = ", ".join(f"'{inst}'" for inst in TOP10_TQBR_SHADOW)
        sql = f"""
        SELECT
            instrument_id,
            toStartOfFiveMinute(event_at) AS bar_at,
            argMin(px, event_at) AS o,
            max(px) AS h,
            min(px) AS l,
            argMax(px, event_at) AS c,
            avgIf(spread_bps, spread_bps >= 0 AND spread_bps <= 200) AS sp,
            count() AS v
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
            FROM {ch_db}.market_reference_ticks
            WHERE toDate(event_at) >= toDate('{since_date}')
              AND event_at >= toDateTime('{since}')
              AND (endsWith(instrument_id, '_SPBFUT') OR instrument_id IN ({tqbr_in}))
        )
        WHERE px > 0
        GROUP BY instrument_id, bar_at
        ORDER BY instrument_id, bar_at
        """
        rows = _ch_query(sql)
    except Exception as exc:
        logger.debug("Live 5m trap query failed: %s", exc)
        return []

    by_inst: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_inst[str(r["instrument_id"]).upper()].append(r)

    out: list[dict[str, object]] = []
    for inst, bars in by_inst.items():
        is_fut = inst.endswith("_SPBFUT")
        cal = FUTURES_BULL_TRAP_CAL if is_fut else TQBR_TRAP_CAL
        prefix = "futures" if is_fut else "tqbr"
        lb = cal.lookback_bars
        if len(bars) < lb + 1:
            continue
        cur = bars[-1]
        prev = bars[-(lb + 1) : -1]
        sp = cur.get("sp")
        if sp is not None:
            try:
                if float(sp) > cal.max_entry_spread_bps:
                    continue
            except (TypeError, ValueError):
                pass
        avg_v = sum(float(b["v"]) for b in prev) / lb
        if avg_v <= 0 or float(cur["v"]) / avg_v < cal.min_volume_ratio:
            continue
        o_px, h_px, l_px, c_px = float(cur["o"]), float(cur["h"]), float(cur["l"]), float(cur["c"])
        if min(o_px, h_px, l_px, c_px) <= 0:
            continue
        if ((h_px - l_px) / c_px) * 10_000.0 < cal.min_bar_range_bps:
            continue
        p_hi = max(float(b["h"]) for b in prev)
        p_lo = min(float(b["l"]) for b in prev)
        if h_px > p_hi and c_px < p_hi and (h_px - max(o_px, c_px)) > abs(c_px - o_px):
            out.append({
                "at": ts.isoformat(),
                "signal_type": f"{prefix}_bull_trap_short",
                "ticker": inst.split("_")[0],
                "entry_price": c_px,
                "detail": f"Ложный пробой хая 1ч ({p_hi:g}) на объёме x{float(cur['v'])/avg_v:.1f}",
            })
        elif l_px < p_lo and c_px > p_lo and (min(o_px, c_px) - l_px) > abs(c_px - o_px):
            out.append({
                "at": ts.isoformat(),
                "signal_type": f"{prefix}_bear_trap_long",
                "ticker": inst.split("_")[0],
                "entry_price": c_px,
                "detail": f"Ложный пробой лоя 1ч ({p_lo:g}) на объёме x{float(cur['v'])/avg_v:.1f}",
            })
    return out


def _evaluate_live_alpha_lab_patterns(
    rc: Any,
    *,
    ts: datetime,
    use_live_emit_ts: bool = False,
) -> list[dict[str, object]]:
    """Throttled 5m ClickHouse query evaluating Alpha Pattern Lab detectors on 10m bars (SHADOW-only)."""
    if not is_main_session_msk(ts):
        return []
    cd_key = "shadow:alpha_lab:last_check"
    try:
        if not rc.set(cd_key, "1", nx=True, ex=300):
            return []
    except TypeError:
        if rc.get(cd_key):
            return []
        rc.set(cd_key, "1", ex=300)
    except Exception:
        return []

    from collections import defaultdict

    from tinvest_signal_engine.services.phase6_audit import (
        _ch_query,
        _clickhouse_config,
        _safe_ch_db,
    )

    try:
        _, ch_db, _, _ = _clickhouse_config()
        ch_db = _safe_ch_db(ch_db)
    except Exception as exc:
        logger.debug("Live Alpha Pattern Lab ClickHouse config failed: %s", exc)
        return []

    out: list[dict[str, object]] = []
    # Note: Iteration 1 ml_vwap_momentum_long (10m) was retired in Iteration 7 after post-CD audit;
    # only 5m features_trade_bar_5m query is required for active Alpha Lab detectors.
    try:
        # 35d window shrinks 2D Kalman z_kf init drift 3x (0.61% -> 0.20%, p95=0.094) vs 21d.
        since_flow = (ts - timedelta(days=35)).strftime("%Y-%m-%d %H:%M:%S")
        now_5m_floor = ts.replace(minute=(ts.minute // 5) * 5, second=0, microsecond=0).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        sql_flow = f"""
        SELECT
            instrument_id,
            toString(bucket) AS b5,
            sum(sum_pv) AS pv,
            sum(sum_qty) AS qty,
            sum(n_trades) AS nt
        FROM {ch_db}.features_trade_bar_5m
        WHERE bucket >= toDateTime('{since_flow}')
          AND bucket < toDateTime('{now_5m_floor}')
          AND (
              match(instrument_id, '^(AFLT|ALRS|CHMF|FEES|GAZP|GMKN|LKOH|MAGN|MGNT|MOEX|MTSS|NLMK|NVTK|OZON|PLZL|ROSN|RUAL|SBER|SBERP|SNGS|SNGSP|TATN|TATNP|T|VTBR|YDEX)_TQBR$')
              OR match(instrument_id, '^(BM|CR|EU|Eu|GD|GL|GZ|MX|NG|PD|PT|RI|SR|SV|Si)[A-Z][0-9]_SPBFUT$')
          )
        GROUP BY instrument_id, bucket
        HAVING qty > 0 AND pv > 0
        ORDER BY instrument_id, bucket
        """
        flow_rows = _ch_query(sql_flow)
        flow_by_inst: dict[str, list[TradeBar5m]] = defaultdict(list)
        for r in flow_rows:
            try:
                inst = str(r["instrument_id"]).upper()
                if not is_alpha_lab_moex33_instrument(inst):
                    continue
                dt_raw = str(r["b5"]).replace(" ", "T")
                dt_b = datetime.fromisoformat(dt_raw)
                if dt_b.tzinfo is None:
                    dt_b = dt_b.replace(tzinfo=UTC)
                qty = float(r["qty"])
                pv = float(r["pv"])
                if qty <= 0 or pv <= 0:
                    continue
                flow_by_inst[inst].append(
                    TradeBar5m(
                        ts=dt_b + timedelta(minutes=5),
                        close=pv / qty,
                        sum_qty=qty,
                        sum_pv=pv,
                        n_trades=int(r["nt"]),
                    )
                )
            except Exception as exc:
                logger.debug("Skipping malformed features_trade_bar_5m row: %s", exc)
        # Note: ml_vwap_res_flow_{long,short} retired in Iteration 8 after live-parity & crossing rejection.
        # Active stateless 5m detectors (vwap_pm_rsj_pullback v3, ml_vwap_regime_rsj k=12,
        # ml_cusum_regime_rsj p>=0.475, ml_zkf_sb_rsj ZKF_CROSS 2.0 k=6).
        # Official cbr.ru key-rate Fridays & US BLS CPI dates (2026-2027); overridable via MACRO_CALENDAR_JSON or Redis.
        latest_pv_by_ticker: dict[str, tuple[datetime, float]] = {}
        for inst_key, inst_bars in flow_by_inst.items():
            if not inst_bars:
                continue
            last_bar = inst_bars[-1]
            if not (math.isfinite(last_bar.sum_pv) and last_bar.sum_pv > 0.0):
                continue
            tkr_key = inst_key.split("_", 1)[0].upper()
            prev = latest_pv_by_ticker.get(tkr_key)
            if prev is None or (last_bar.ts, last_bar.sum_pv) > prev:
                latest_pv_by_ticker[tkr_key] = (last_bar.ts, float(last_bar.sum_pv))
        macro_cal = _load_macro_event_calendar(rc)
        detections = evaluate_alpha_lab_iter5_5m_universe(
            flow_by_inst,
            cbr_key_rate_dates=macro_cal.cbr_key_rate_dates,
            cpi_release_dates=macro_cal.cpi_release_dates,
            uk_cpi_release_dates=macro_cal.uk_cpi_release_dates,
            us_empire_release_dates=macro_cal.us_empire_release_dates,
            us_nfp_release_dates=macro_cal.us_nfp_release_dates,
            boc_rate_decision_dates=macro_cal.boc_rate_decision_dates,
            us_ppi_release_dates=macro_cal.us_ppi_release_dates,
            us_retail_release_dates=macro_cal.us_retail_release_dates,
            ecb_accounts_release_dates=macro_cal.ecb_accounts_release_dates,
        )
        emit_ts = datetime.now(tz=UTC) if use_live_emit_ts else ts
        for det in detections:
            item: dict[str, object] = {
                "at": emit_ts.isoformat(),
                "signal_type": det.signal_type,
                "ticker": det.ticker,
                "entry_price": det.entry_price,
                "detail": det.reason_ru,
            }
            pv_hit = latest_pv_by_ticker.get(str(det.ticker or "").split("_", 1)[0].upper())
            if pv_hit is not None and math.isfinite(pv_hit[1]) and pv_hit[1] > 0.0:
                item["window_notional"] = pv_hit[1]
                item["window_notional_currency"] = "price_units"
            out.append(item)
    except Exception as exc:
        logger.debug("Live Alpha Pattern Lab flow query failed: %s", exc)
    return out


def _evaluate_live_oi_squeeze_fade(
    rc: Any,
    *,
    ts: datetime,
) -> list[dict[str, object]]:
    """Lightweight 5m-throttled ClickHouse query for futures OI short-squeeze fade."""
    if not is_main_session_msk(ts):
        return []
    cd_key = "shadow:oi_fade:last_check"
    try:
        if not rc.set(cd_key, "1", nx=True, ex=300):
            return []
    except TypeError:
        if rc.get(cd_key):
            return []
        rc.set(cd_key, "1", ex=300)
    except Exception:
        return []

    from collections import defaultdict

    from tinvest_signal_engine.services.phase6_audit import (
        _ch_query,
        _clickhouse_config,
        _safe_ch_db,
    )

    try:
        _, ch_db, _, _ = _clickhouse_config()
        ch_db = _safe_ch_db(ch_db)
        since = (ts - timedelta(minutes=45)).strftime("%Y-%m-%d %H:%M:%S")
        since_date = (ts - timedelta(minutes=45)).strftime("%Y-%m-%d")
        sql = f"""
        SELECT
            instrument_id,
            toUnixTimestamp(toStartOfFiveMinute(source_time)) AS ts,
            argMaxIf(JSONExtractFloat(payload_json, 'open_interest'), source_time, event_type = 'open_interest') AS oi,
            argMaxIf(
                JSONExtractFloat(payload_json, 'price', 'units') + JSONExtractFloat(payload_json, 'price', 'nano') / 1e9,
                source_time, event_type = 'trade'
            ) AS px
        FROM {ch_db}.market_raw_events
        WHERE event_type IN ('open_interest', 'trade')
          AND toDate(source_time) >= toDate('{since_date}')
          AND endsWith(instrument_id, '_SPBFUT')
          AND source_time >= toDateTime('{since}')
        GROUP BY instrument_id, ts
        HAVING px > 0
        ORDER BY instrument_id, ts
        """
        rows = _ch_query(sql)
    except Exception as exc:
        logger.debug("Live OI squeeze fade query failed: %s", exc)
        return []

    by_inst: dict[str, list[tuple[int, float, float]]] = defaultdict(list)
    last_oi: dict[str, float] = {}
    for r in rows:
        ik = str(r["instrument_id"]).upper()
        oi_v = float(r.get("oi") or 0.0)
        if oi_v > 0:
            last_oi[ik] = oi_v
        else:
            oi_v = last_oi.get(ik, 0.0)
        by_inst[ik].append((int(r["ts"]), float(r["px"]), oi_v))

    out: list[dict[str, object]] = []
    for ik, series in by_inst.items():
        if len(series) < 7:
            continue
        ts0, px0, oi0 = series[-7]
        ts1, px1, oi1 = series[-1]
        if ts1 - ts0 > 2400 or min(px0, px1, oi0, oi1) <= 0:
            continue
        px_mv = ((px1 - px0) / px0) * 10_000.0
        oi_chg = ((oi1 - oi0) / oi0) * 100.0
        sig = detect_oi_short_squeeze_fade(
            ticker=ik,
            at=ts,
            is_futures=True,
            price_move_30m_bps=px_mv,
            oi_change_30m_pct=oi_chg,
            current_price=px1,
            reference_price=px0,
            min_price_move_bps=OI_SQUEEZE_FADE_CAL.min_price_move_bps,
            max_oi_drop_pct=OI_SQUEEZE_FADE_CAL.max_oi_drop_pct,
        )
        if sig is not None:
            out.append({
                "at": ts.isoformat(),
                "signal_type": sig.signal_type,
                "ticker": ik.split("_")[0],
                "entry_price": px1,
                "detail": sig.reason_ru,
            })
    return out


def _load_merged_manual_overrides(rc: Any) -> dict[str, str]:
    """Load and merge ``shadow:manual:overrides`` and ``detector:manual:overrides``."""
    from tinvest_signal_engine.domain.detector_overrides_control import (
        merge_manual_overrides,
    )

    shadow_ov = _load_manual_overrides(rc, "shadow:manual:overrides")
    live_ov = _load_manual_overrides(rc, "detector:manual:overrides")
    return merge_manual_overrides(shadow_ov, live_ov)


def _persist_shadow_triggers(
    rc: Any,
    triggers: list[dict[str, object]],
    *,
    policy_state: dict[str, object],
    manual_overrides: dict[str, str],
) -> int:
    from tinvest_signal_engine.adapters.clickhouse_shadow_store import (
        ClickHouseShadowStore,
    )
    from tinvest_signal_engine.config import load_detector_rotation_config
    from tinvest_signal_engine.domain.detector_overrides_control import (
        resolve_detector_effective_state,
    )
    from tinvest_signal_engine.domain.indicators.cross_venue_arbitrage import (
        FROZEN_REF_GUARD_SIGNAL_TYPES,
        build_cross_venue_ref_signature,
    )

    rotation = load_detector_rotation_config()
    fresh_triggers: list[dict[str, object]] = []
    seen_batch: set[tuple[str, str]] = set()
    for t in triggers:
        st = str(t.get("signal_type") or "")
        tk = str(t.get("ticker") or "")
        pair = (st, tk)
        if not st or not tk or pair in seen_batch:
            continue
        mode = resolve_detector_effective_state(
            st,
            policy_state=policy_state,
            shadow_overrides=manual_overrides,
            default_mode="SHADOW",
            config_shadow_types=rotation.force_shadow_types,
            config_promote_shadow_types=rotation.promote_shadow_types,
        ).effective_mode
        if mode == "OFF":
            continue
        seen_batch.add(pair)
        if st.startswith("evening_thin_dislocation_"):
            cd_seconds = 14_400
        elif st in {
            "okx_moex_basis_z_mr_long",
            "okx_moex_basis_z_mr_short",
            "okx_moex_fast_basis_rsj_long",
            "okx_moex_fast_basis_rsj_short",
            "okx_moex_basis_jump_mr_long",
            "okx_moex_basis_jump_mr_short",
            "okx_moex_multicoin_basis_mr_long",
            "okx_moex_multicoin_basis_mr_short",
        }:
            cd_seconds = 7_200
        elif st in {
            "vwap_pm_rsj_pullback_long",
            "vwap_pm_rsj_pullback_short",
            "ml_vwap_regime_rsj_long",
            "ml_vwap_regime_rsj_short",
            "ml_cusum_regime_rsj_long",
            "ml_cusum_regime_rsj_short",
            "ml_zkf_sb_rsj_short",
        }:
            cd_seconds = 5_400
        elif st in {
            "prev_day_pump_open_fade_short",
            "prev_day_dump_open_bounce_long",
            "multiday_3d_dump_bounce_long",
            "vwap_trend_pullback_short",
            "orb_breakdown_trend_down_short",
            "gap_sbn_fade_long",
            "gap_sbn_fade_short",
            "gap_id_ov10_fade_short",
            "eve_cont_morn_fade_long",
            "eve_cont_morn_fade_short",
            "mx_eve_cont_morn_fade_long",
            "mx_eve_cont_morn_fade_short",
            "mx_ri_fri_1730_mom_long",
            "mx_ri_fri_1730_mom_short",
            "mx_ri_monthend_1700_mom_long",
            "mx_ri_monthend_1700_mom_short",
            "empire_0830et_pre30_fade_long",
            "empire_0830et_pre30_fade_short",
            "nfp_gdsv_1700_mom_long",
            "nfp_gdsv_1700_mom_short",
            "boc_1010et_pre40_fade_long",
            "boc_1010et_pre40_fade_short",
            "eom_2831_0830et_pre60_mom_short",
            "eom_2831_nomet4_0830et_pre30_mom_long",
            "ppi_gdsv_0840et_pre20_fade_long",
            "ppi_gdsv_0840et_pre20_fade_short",
            "ng_thu_1730_mom_long",
            "ng_thu_1730_mom_short",
            "mx_thu_1630_mom_long",
            "mx_thu_1630_mom_short",
            "cbr_presser_1600_mom_long",
            "cbr_presser_1600_mom_short",
            "cpi_0830et_pre60_fade_long",
            "cpi_0830et_pre60_fade_short",
            "uk_cpi_0700uk_pre30_fade_long",
            "uk_cpi_0700uk_pre30_fade_short",
        }:
            cd_seconds = 21_600
        else:
            cd_seconds = SHADOW_LIVE_COOLDOWN_SECONDS
        cd_key = f"{KEY_SHADOW_COOLDOWN_PREFIX}{st}:{tk}"
        ref_key: str | None = None
        ref_val: str | None = None
        if st in FROZEN_REF_GUARD_SIGNAL_TYPES and t.get("anchor_price") is not None:
            raw_at = str(t.get("at") or "")
            try:
                ref_dt = datetime.fromisoformat(raw_at) if raw_at else datetime.now(tz=UTC)
            except ValueError:
                ref_dt = datetime.now(tz=UTC)
            ny_day, ext_sym, anc_px = build_cross_venue_ref_signature(
                str(t.get("external_symbol") or ""),
                float(t["anchor_price"]),  # type: ignore[arg-type]
                ref_dt,
            )
            ref_key = f"shadow:live:last_ref:{st}:{tk}"
            ref_val = f"{ny_day}:{ext_sym}:{anc_px}"
            prev_raw = rc.get(ref_key)
            prev_val = (
                prev_raw.decode("utf-8")
                if isinstance(prev_raw, (bytes, bytearray))
                else (str(prev_raw) if prev_raw is not None else None)
            )
            if prev_val == ref_val:
                continue
        try:
            acquired = rc.set(cd_key, "1", nx=True, ex=cd_seconds)
        except TypeError:
            if rc.get(cd_key):
                acquired = False
            else:
                rc.set(cd_key, "1", ex=cd_seconds)
                acquired = True
        if acquired:
            if ref_key is not None and ref_val is not None:
                rc.set(ref_key, ref_val, ex=86_400)
            t["effective_mode"] = mode
            fresh_triggers.append(t)

    if fresh_triggers:
        batch = fresh_triggers[:20]
        pipe = rc.pipeline()
        for t in batch:
            pipe.lpush(KEY_SHADOW_LIVE_EVENTS, json.dumps(t, ensure_ascii=False))
        pipe.ltrim(KEY_SHADOW_LIVE_EVENTS, 0, MAX_SHADOW_EVENTS - 1)
        pipe.expire(KEY_SHADOW_LIVE_EVENTS, 604_800)  # 7d
        pipe.execute()
        try:
            ClickHouseShadowStore().insert_live_events(batch)
        except Exception as exc:
            logger.debug("ClickHouse shadow_live_events insert skipped: %s", exc)
        from tinvest_signal_engine.domain.shadow_live_bridge import (
            is_shadow_bridge_eligible,
        )

        live_bridged = [
            t
            for t in batch
            if str(t.get("effective_mode") or "").upper() == "LIVE"
            and is_shadow_bridge_eligible(str(t.get("signal_type") or ""))
        ]
        if live_bridged:
            try:
                _enqueue_live_shadow_signals_to_delivery(rc, live_bridged)
            except Exception as exc:
                logger.warning("Shadow LIVE delivery bridge error: %s", exc)
    return len(fresh_triggers)


def _load_recent_5m_notional_price_units(
    instrument_ids: list[str] | tuple[str, ...],
) -> dict[str, float]:
    """Batch-fetch real 5m turnover (``sum_pv`` in ``price_units``) from ClickHouse."""
    import re as _re

    safe_ids: list[str] = []
    seen: set[str] = set()
    for raw_inst in instrument_ids:
        inst = str(raw_inst or "").strip()
        if not _re.fullmatch(r"[A-Za-z0-9_.-]{2,40}", inst):
            continue
        inst_u = inst.upper()
        if inst_u not in seen:
            seen.add(inst_u)
            safe_ids.append(inst_u)
    if not safe_ids:
        return {}

    from tinvest_signal_engine.services.phase6_audit import (
        _ch_query,
        _clickhouse_config,
        _safe_ch_db,
    )

    try:
        _, ch_db, _, _ = _clickhouse_config()
        ch_db = _safe_ch_db(ch_db)
        in_clause = ", ".join(f"'{inst_u}'" for inst_u in safe_ids)
        sql = f"""
        SELECT
            inst_u,
            maxIf(bar_pv, bucket >= now() - INTERVAL 10 MINUTE) AS recent_10m_max_pv,
            argMax(bar_pv, bucket) AS latest_30m_pv
        FROM (
            SELECT
                upper(instrument_id) AS inst_u,
                bucket,
                sum(sum_pv) AS bar_pv,
                sum(sum_qty) AS bar_qty
            FROM {ch_db}.features_trade_bar_5m
            WHERE upper(instrument_id) IN ({in_clause})
              AND bucket >= now() - INTERVAL 30 MINUTE
            GROUP BY inst_u, bucket
            HAVING bar_qty > 0 AND bar_pv > 0
        )
        GROUP BY inst_u
        """
        rows = _ch_query(sql)
    except Exception as exc:
        logger.debug("Shadow bridge ClickHouse 5m turnover lookup skipped: %s", exc)
        return {}

    out: dict[str, float] = {}
    for row in rows:
        try:
            row_inst = str(row.get("inst_u") or "").strip().upper()
            recent_pv = float(row.get("recent_10m_max_pv") or 0.0)
            latest_pv = float(row.get("latest_30m_pv") or 0.0)
            chosen = (
                recent_pv
                if math.isfinite(recent_pv) and recent_pv > 0.0
                else latest_pv
            )
            if row_inst and math.isfinite(chosen) and chosen > 0.0:
                out[row_inst] = chosen
        except (TypeError, ValueError):
            continue
    return out


def _enqueue_live_shadow_signals_to_delivery(
    rc: Any,
    live_triggers: list[dict[str, object]],
) -> int:
    """Persist eligible LIVE Shadow/Alpha Lab triggers into the standard PostgreSQL delivery outbox."""
    if os.getenv("SHADOW_LIVE_DELIVERY_BRIDGE_ENABLED", "true").lower() not in {"1", "true", "yes"}:
        return 0
    if not (os.getenv("POSTGRES_HOST") or os.getenv("POSTGRES_DSN")):
        return 0

    import math as _math
    from hashlib import sha256 as _sha256

    from tinvest_signal_engine.adapters.postgres_reliability import (
        connect_reliable_processing_store,
    )
    from tinvest_signal_engine.application.reliable_processing import BrokerEvent
    from tinvest_signal_engine.config import RuntimeSettings
    from tinvest_signal_engine.domain.reliable_processing import (
        DeliveryTarget,
        PreparedSignal,
        SignalRecord,
    )
    from tinvest_signal_engine.domain.shadow_live_bridge import (
        SHADOW_BRIDGE_EVENT_TYPE,
        SHADOW_BRIDGE_TOPIC,
        SHADOW_BRIDGE_VERSION,
        build_bridged_shadow_signal_payload,
        build_shadow_bridge_event_id,
        build_shadow_bridge_offset_id,
        build_shadow_bridge_signal_id,
        is_shadow_bridge_eligible,
        resolve_shadow_instrument_identity,
    )
    from tinvest_signal_engine.serialization import json_dumps

    settings = RuntimeSettings.from_env(service_name="delivery_worker")
    targets: list[DeliveryTarget] = []
    if settings.telegram_bot_token and settings.telegram_chat_id:
        thread_part = str(settings.telegram_message_thread_id or "")
        targets.append(DeliveryTarget("telegram", f"{settings.telegram_chat_id}:{thread_part}"))
    if settings.alert_webhook_url:
        targets.append(DeliveryTarget("webhook", settings.alert_webhook_url))
    if not targets:
        return 0

    moex_prices = _load_json_dict(rc, KEY_MOEX_PRICES)
    prepared_items: list[
        tuple[str, str, str, str, float, datetime, str, float | None, str]
    ] = []
    missing_inst_ids: list[str] = []
    for t in live_triggers:
        st = str(t.get("signal_type") or "").strip()
        raw_tkr = str(t.get("ticker") or "").strip()
        if not st or not raw_tkr or not is_shadow_bridge_eligible(st):
            continue
        raw_px = t.get("entry_price")
        try:
            entry_px = float(raw_px) if raw_px is not None else 0.0
        except (TypeError, ValueError):
            entry_px = 0.0
        if not _math.isfinite(entry_px) or entry_px <= 0:
            continue
        raw_at = str(t.get("at") or "")
        try:
            detected_at = datetime.fromisoformat(raw_at) if raw_at else datetime.now(tz=UTC)
        except ValueError:
            detected_at = datetime.now(tz=UTC)
        if detected_at.tzinfo is None:
            detected_at = detected_at.replace(tzinfo=UTC)

        clean_tkr, class_code, instrument_id = resolve_shadow_instrument_identity(
            raw_tkr, moex_prices
        )
        detail = str(t.get("detail") or "").strip()
        raw_notional = t.get("window_notional")
        trig_notional: float | None = None
        if raw_notional is not None:
            try:
                parsed_notional = float(raw_notional)
                if _math.isfinite(parsed_notional) and parsed_notional > 0.0:
                    trig_notional = parsed_notional
            except (TypeError, ValueError):
                trig_notional = None
        trig_currency = str(t.get("window_notional_currency") or "price_units").strip() or "price_units"
        if trig_notional is None:
            missing_inst_ids.append(instrument_id)
        prepared_items.append(
            (
                st,
                clean_tkr,
                class_code,
                instrument_id,
                entry_px,
                detected_at,
                detail,
                trig_notional,
                trig_currency,
            )
        )
    if not prepared_items:
        return 0

    ch_notional_by_inst = (
        _load_recent_5m_notional_price_units(missing_inst_ids)
        if missing_inst_ids
        else {}
    )
    store = connect_reliable_processing_store(settings)
    enqueued = 0
    try:
        for (
            st,
            clean_tkr,
            class_code,
            instrument_id,
            entry_px,
            detected_at,
            detail,
            trig_notional,
            trig_currency,
        ) in prepared_items:
            if trig_notional is not None:
                eff_notional: float | None = trig_notional
                eff_currency = trig_currency
            else:
                eff_notional = ch_notional_by_inst.get(instrument_id.upper())
                eff_currency = "price_units"
            payload = build_bridged_shadow_signal_payload(
                signal_type=st,
                ticker=clean_tkr,
                entry_price=entry_px,
                detail=detail,
                detected_at=detected_at,
                class_code=class_code,
                window_notional=eff_notional,
                window_notional_currency=eff_currency,
            )
            event_id = build_shadow_bridge_event_id(
                signal_type=st,
                ticker=clean_tkr,
                detected_at=detected_at,
            )
            event_payload: dict[str, object] = {
                "instrument_id": instrument_id,
                "source_time": detected_at.isoformat(),
                "signal_type": st,
                "ticker": clean_tkr,
                "entry_price": entry_px,
            }
            broker_event = BrokerEvent(
                event_id=event_id,
                event_type=SHADOW_BRIDGE_EVENT_TYPE,
                topic=SHADOW_BRIDGE_TOPIC,
                partition_id=0,
                offset_id=build_shadow_bridge_offset_id(event_id),
                payload_sha256=_sha256(json_dumps(event_payload).encode("utf-8")).digest(),
                payload=event_payload,
            )
            sig = SignalRecord(
                signal_id=build_shadow_bridge_signal_id(event_id),
                detected_at=detected_at,
                instrument_id=instrument_id,
                ticker=clean_tkr,
                class_code=class_code,
                alias=clean_tkr,
                source_event_type=SHADOW_BRIDGE_EVENT_TYPE,
                signal_type=st,
                severity=2,
                metric_value=entry_px,
                baseline_value=entry_px,
                z_score=0.0,
                window_seconds=300,
                summary=f"{clean_tkr} {detail}".strip()[:500],
                payload=payload,
                source_event_id=event_id,
                source_event_at=detected_at,
                signal_schema_version="1.0.0",
                expectation_catalog_version=SHADOW_BRIDGE_VERSION,
                detector_config_version=SHADOW_BRIDGE_VERSION,
                delivery_config_version=SHADOW_BRIDGE_VERSION,
                cost_model_version=SHADOW_BRIDGE_VERSION,
                provenance_status="complete",
            )
            prepared = PreparedSignal(signal=sig, delivery_targets=tuple(targets))
            stored = store.persist_bridged_shadow_signal_once(broker_event, prepared)
            if not stored.replayed:
                enqueued += 1
                logger.info(
                    "Bridged LIVE shadow signal into delivery outbox: %s %s (entry=%s)",
                    st,
                    clean_tkr,
                    entry_px,
                )
    finally:
        store.close()
    return enqueued


def _evaluate_cross_venue_triggers(
    rc: Any,
    prices: dict[str, Any],
    *,
    ts: datetime,
    weekend_only: bool,
    fast_crypto_only: bool = False,
) -> list[dict[str, object]]:
    out: list[dict[str, object]] = []
    try:
        from tinvest_signal_engine.adapters.redis_global_venues import (
            RedisGlobalVenueStore,
        )
        from tinvest_signal_engine.domain.global_venues import (
            compute_cross_venue_snapshot,
        )
        from tinvest_signal_engine.domain.indicators.cross_venue_arbitrage import (
            FAST_CRYPTO_SHADOW_SIGNAL_TYPES,
            collect_cross_venue_shadow_signals,
        )
        from tinvest_signal_engine.services.cross_venue_context import (
            collect_active_tier1_news_tickers,
        )

        gv_store = RedisGlobalVenueStore(rc)
        venue_quotes = gv_store.load_quotes()
        if not venue_quotes:
            return out
        basis_stats = gv_store.load_basis_stats()
        tier1_news: frozenset[str] = frozenset()
        if weekend_only and not fast_crypto_only:
            cv_snap = compute_cross_venue_snapshot(
                venue_quotes,
                prices,
                basis_stats=basis_stats,
                updated_at=ts.isoformat(),
            )
            neo_tickers = sorted(
                {c.local_ticker for c in cv_snap.comparisons if c.asset_group == "us_equity"}
            )
            tier1_news = collect_active_tier1_news_tickers(rc, neo_tickers)
        sigs = collect_cross_venue_shadow_signals(
            venue_quotes,
            prices,
            now_utc=ts,
            basis_stats=basis_stats,
            weekend_only=weekend_only,
            active_tier1_news_tickers=tier1_news,
        )
        out.extend(
            {
                "at": ts.isoformat(),
                "signal_type": sig.signal_type,
                "ticker": sig.ticker,
                "entry_price": sig.entry_price,
                "detail": sig.reason_ru,
                "external_symbol": sig.external_symbol,
                "anchor_price": sig.anchor_price,
            }
            for sig in sigs
            if not fast_crypto_only or sig.signal_type in FAST_CRYPTO_SHADOW_SIGNAL_TYPES
        )
    except Exception as exc:
        logger.debug("Cross-venue shadow evaluation error: %s", exc)
    return out


def _load_okx_moex_basis_states(
    rc: Any,
    *,
    ts: datetime,
) -> tuple[dict[str, OkxMoexBasisBaseline], dict[str, OkxMoexFastBasisState]]:
    """Load 24h OKX-only log-basis baselines (with OKX RSJ48) and 12h fast+RSJ12 states, cached in Redis for 5m."""
    cache_key = "shadow:alpha_lab:okx_basis_baselines:v4"
    try:
        raw_cached = rc.get(cache_key)
        if raw_cached:
            parsed = json.loads(raw_cached.decode("utf-8") if isinstance(raw_cached, bytes) else str(raw_cached))
            if isinstance(parsed, dict) and isinstance(parsed.get("slow"), dict) and isinstance(parsed.get("fast"), dict):
                slow_c = {
                    str(tk).upper(): OkxMoexBasisBaseline(
                        local_ticker=str(tk).upper(),
                        mean_bps=float(val["mean_bps"]),
                        std_bps=float(val["std_bps"]),
                        sample_count=int(val["sample_count"]),
                        okx_rsj_48=(float(val["okx_rsj_48"]) if val.get("okx_rsj_48") is not None else None),
                    )
                    for tk, val in parsed["slow"].items()
                    if isinstance(val, dict)
                }
                fast_c = {
                    str(tk).upper(): OkxMoexFastBasisState(
                        local_ticker=str(tk).upper(),
                        mean_bps=float(val["mean_bps"]),
                        std_bps=float(val["std_bps"]),
                        sample_count=int(val["sample_count"]),
                        moex_rsj_12=(float(val["moex_rsj_12"]) if val.get("moex_rsj_12") is not None else None),
                        prev_basis_bps=(float(val["prev_basis_bps"]) if val.get("prev_basis_bps") is not None else None),
                        prev_basis_ts=(int(val["prev_basis_ts"]) if val.get("prev_basis_ts") is not None else None),
                    )
                    for tk, val in parsed["fast"].items()
                    if isinstance(val, dict)
                }
                return slow_c, fast_c
    except Exception as exc:
        logger.debug("OKX-MOEX basis baseline cache read skipped: %s", exc)

    from collections import defaultdict

    from tinvest_signal_engine.services.phase6_audit import (
        _ch_query,
        _clickhouse_config,
        _safe_ch_db,
    )

    try:
        _, ch_db, _, _ = _clickhouse_config()
        ch_db = _safe_ch_db(ch_db)
        since = (ts - timedelta(hours=72)).strftime("%Y-%m-%d %H:%M:%S")
        sql = f"""
        SELECT
            local_ticker,
            toUnixTimestamp(toStartOfInterval(captured_at, INTERVAL 10 MINUTE)) AS b10_ts,
            argMax(log(local_price / external_price) * 10000.0, captured_at) AS b_bps,
            argMax(local_price, captured_at) AS moex_px,
            argMax(external_price, captured_at) AS okx_px
        FROM {ch_db}.global_venue_snapshots_1m
        WHERE captured_at >= toDateTime('{since}')
          AND venue = 'OKX'
          AND local_ticker IN ('BTCUSDF', 'ETHUSDF', 'SOLUSDF')
          AND external_price > 0
          AND local_price > 0
          AND abs(log(local_price / external_price) * 10000.0) <= 500.0
        GROUP BY local_ticker, b10_ts
        ORDER BY local_ticker, b10_ts
        """
        rows = _ch_query(sql)
    except Exception as exc:
        logger.debug("OKX-MOEX basis baseline ClickHouse query failed: %s", exc)
        return {}, {}

    samples: dict[str, list[float]] = defaultdict(list)
    moex_pts: dict[str, list[tuple[int, float]]] = defaultdict(list)
    okx_pts: dict[str, list[tuple[int, float]]] = defaultdict(list)
    basis_pts: dict[str, list[tuple[int, float]]] = defaultdict(list)
    for r in rows:
        try:
            tk = str(r["local_ticker"]).strip().upper()
            b_val = float(r["b_bps"])
            samples[tk].append(b_val)
            b10_ts = int(r["b10_ts"])
            basis_pts[tk].append((b10_ts, b_val))
            moex_px = float(r["moex_px"])
            if moex_px > 0.0:
                moex_pts[tk].append((b10_ts, moex_px))
            okx_px_raw = r.get("okx_px")
            if okx_px_raw is not None:
                okx_px_v = float(okx_px_raw)
                if okx_px_v > 0.0:
                    okx_pts[tk].append((b10_ts, okx_px_v))
        except Exception as exc:
            logger.debug("Skipping malformed OKX-MOEX basis row: %s", exc)

    cur_bucket_ts = (int(ts.timestamp()) // 600) * 600
    baselines: dict[str, OkxMoexBasisBaseline] = {}
    fast_states: dict[str, OkxMoexFastBasisState] = {}
    ser_slow: dict[str, dict[str, float | int | None]] = {}
    ser_fast: dict[str, dict[str, float | int | None]] = {}
    for tk, vals in samples.items():
        bl = compute_okx_moex_basis_baseline(tk, vals)
        if bl is not None:
            orsj48 = compute_okx_rsj_48(okx_pts.get(tk, ()))
            bl = OkxMoexBasisBaseline(
                local_ticker=bl.local_ticker,
                mean_bps=bl.mean_bps,
                std_bps=bl.std_bps,
                sample_count=bl.sample_count,
                okx_rsj_48=orsj48,
            )
            baselines[tk] = bl
            ser_slow[tk] = {
                "mean_bps": bl.mean_bps,
                "std_bps": bl.std_bps,
                "sample_count": bl.sample_count,
                "okx_rsj_48": orsj48,
            }
        prev_b_bps: float | None = None
        prev_b_ts: int | None = None
        for b_ts, b_v in reversed(basis_pts.get(tk, ())):
            if b_ts < cur_bucket_ts:
                prev_b_ts = b_ts
                prev_b_bps = round(b_v, 4)
                break
        fs = compute_okx_moex_fast_basis_state(tk, vals, moex_pts.get(tk, ()))
        if fs is not None:
            fs = OkxMoexFastBasisState(
                local_ticker=fs.local_ticker,
                mean_bps=fs.mean_bps,
                std_bps=fs.std_bps,
                sample_count=fs.sample_count,
                moex_rsj_12=fs.moex_rsj_12,
                prev_basis_bps=prev_b_bps,
                prev_basis_ts=prev_b_ts,
            )
            fast_states[tk] = fs
            ser_fast[tk] = {
                "mean_bps": fs.mean_bps,
                "std_bps": fs.std_bps,
                "sample_count": fs.sample_count,
                "moex_rsj_12": fs.moex_rsj_12,
                "prev_basis_bps": prev_b_bps,
                "prev_basis_ts": prev_b_ts,
            }
    if ser_slow or ser_fast:
        try:
            rc.set(cache_key, json.dumps({"slow": ser_slow, "fast": ser_fast}), ex=300)
        except Exception as exc:
            logger.debug("OKX-MOEX basis baseline cache write skipped: %s", exc)
    return baselines, fast_states


def _load_okx_moex_basis_baselines(
    rc: Any,
    *,
    ts: datetime,
) -> dict[str, OkxMoexBasisBaseline]:
    """Backward-compatible wrapper returning the 24h OKX-only log-basis baselines."""
    baselines, _ = _load_okx_moex_basis_states(rc, ts=ts)
    return baselines


def _load_okx_moex_ref_1h_prices(
    rc: Any,
    *,
    ts: datetime,
) -> dict[str, float]:
    """Load causal OKX reference prices ~1h earlier ([ts-70m, ts-50m]), cached in Redis for 2m."""
    cache_key = "shadow:alpha_lab:okx_ref_1h"
    try:
        raw_cached = rc.get(cache_key)
        if raw_cached:
            parsed = json.loads(raw_cached.decode("utf-8") if isinstance(raw_cached, bytes) else str(raw_cached))
            if isinstance(parsed, dict):
                return {
                    str(tk).upper(): float(val)
                    for tk, val in parsed.items()
                    if float(val) > 0.0
                }
    except Exception as exc:
        logger.debug("OKX 1h reference cache read skipped: %s", exc)

    from tinvest_signal_engine.services.phase6_audit import (
        _ch_query,
        _clickhouse_config,
        _safe_ch_db,
    )

    try:
        _, ch_db, _, _ = _clickhouse_config()
        ch_db = _safe_ch_db(ch_db)
        lo = (ts - timedelta(minutes=70)).strftime("%Y-%m-%d %H:%M:%S")
        hi = (ts - timedelta(minutes=50)).strftime("%Y-%m-%d %H:%M:%S")
        sql = f"""
        SELECT
            local_ticker,
            argMax(external_price, captured_at) AS ref_px
        FROM {ch_db}.global_venue_snapshots_1m
        WHERE captured_at >= toDateTime('{lo}')
          AND captured_at <= toDateTime('{hi}')
          AND venue = 'OKX'
          AND local_ticker IN ('BTCUSDF', 'ETHUSDF', 'SOLUSDF')
          AND external_price > 0
        GROUP BY local_ticker
        """
        rows = _ch_query(sql)
    except Exception as exc:
        logger.debug("OKX 1h reference ClickHouse query failed: %s", exc)
        return {}

    ref_map: dict[str, float] = {}
    for r in rows:
        try:
            tk = str(r["local_ticker"]).strip().upper()
            px = float(r["ref_px"])
            if px > 0.0:
                ref_map[tk] = px
        except Exception as exc:
            logger.debug("Skipping malformed OKX 1h ref row: %s", exc)
    if ref_map:
        try:
            rc.set(cache_key, json.dumps(ref_map), ex=120)
        except Exception as exc:
            logger.debug("OKX 1h reference cache write skipped: %s", exc)
    return ref_map


_DEFAULT_MACRO_CALENDAR_JSON = json.dumps(
    {
        "cbr_key_rate_dates": [
            "2026-12-18",
            "2027-02-12",
            "2027-03-19",
            "2027-04-30",
            "2027-06-11",
            "2027-07-30",
            "2027-09-10",
            "2027-10-22",
            "2027-12-17",
        ],
        "cpi_release_dates": [
            "2026-12-10",
            "2027-01-13",
            "2027-02-11",
            "2027-03-10",
            "2027-04-13",
            "2027-05-12",
            "2027-06-10",
            "2027-07-14",
            "2027-08-11",
            "2027-09-14",
            "2027-10-14",
            "2027-11-10",
            "2027-12-10",
        ],
        "uk_cpi_release_dates": [
            "2026-12-16",
            "2027-01-20",
            "2027-02-17",
            "2027-03-24",
            "2027-04-21",
            "2027-05-19",
            "2027-06-16",
            "2027-07-21",
            "2027-08-18",
            "2027-09-15",
            "2027-10-20",
            "2027-11-17",
            "2027-12-15",
        ],
        "us_empire_release_dates": [
            "2026-12-15",
            "2027-01-15",
            "2027-02-16",
            "2027-03-15",
            "2027-04-15",
            "2027-05-17",
            "2027-06-15",
            "2027-07-15",
            "2027-08-16",
            "2027-09-15",
            "2027-10-15",
            "2027-11-15",
            "2027-12-15",
        ],
        "us_nfp_release_dates": [
            "2026-12-04",
            "2027-01-08",
            "2027-02-05",
            "2027-03-05",
            "2027-04-02",
            "2027-05-07",
            "2027-06-04",
            "2027-07-02",
            "2027-08-06",
            "2027-09-03",
            "2027-10-08",
            "2027-11-05",
            "2027-12-03",
        ],
        "boc_rate_decision_dates": [
            "2026-12-09",
            "2027-01-27",
            "2027-03-03",
            "2027-04-28",
            "2027-06-02",
            "2027-07-21",
            "2027-09-08",
            "2027-10-27",
            "2027-12-08",
        ],
        "us_ppi_release_dates": [
            "2026-12-15",
            "2027-01-14",
            "2027-02-12",
            "2027-03-12",
            "2027-04-14",
            "2027-05-13",
            "2027-06-11",
            "2027-07-15",
            "2027-08-10",
            "2027-09-10",
            "2027-10-15",
            "2027-11-12",
            "2027-12-15",
        ],
        "us_retail_release_dates": [
            "2026-12-16",
            "2027-01-15",
            "2027-02-17",
            "2027-03-16",
            "2027-04-16",
            "2027-05-14",
            "2027-06-16",
            "2027-07-16",
            "2027-08-16",
            "2027-09-16",
            "2027-10-15",
            "2027-11-16",
            "2027-12-15",
        ],
        "ecb_accounts_release_dates": [
            "2027-01-21",
        ],
    }
)


def _load_macro_event_calendar(rc: Any) -> MacroEventCalendar:
    """Load macro calendar from env/Redis, defaulting to official 2026–2027 cbr.ru, BLS, NY Fed, BoC, Census & ONS."""
    defaults = parse_macro_calendar_payload(_DEFAULT_MACRO_CALENDAR_JSON)
    raw_env = os.getenv("MACRO_CALENDAR_JSON")
    if raw_env:
        try:
            cal = parse_macro_calendar_payload(raw_env)
            if (
                cal.cbr_key_rate_dates
                or cal.cpi_release_dates
                or cal.uk_cpi_release_dates
                or cal.us_empire_release_dates
                or cal.us_nfp_release_dates
                or cal.boc_rate_decision_dates
                or cal.us_ppi_release_dates
                or cal.us_retail_release_dates
                or cal.ecb_accounts_release_dates
            ):
                return MacroEventCalendar(
                    cbr_key_rate_dates=cal.cbr_key_rate_dates or defaults.cbr_key_rate_dates,
                    cpi_release_dates=cal.cpi_release_dates or defaults.cpi_release_dates,
                    uk_cpi_release_dates=cal.uk_cpi_release_dates or defaults.uk_cpi_release_dates,
                    us_empire_release_dates=cal.us_empire_release_dates or defaults.us_empire_release_dates,
                    us_nfp_release_dates=cal.us_nfp_release_dates or defaults.us_nfp_release_dates,
                    boc_rate_decision_dates=cal.boc_rate_decision_dates or defaults.boc_rate_decision_dates,
                    us_ppi_release_dates=cal.us_ppi_release_dates or defaults.us_ppi_release_dates,
                    us_retail_release_dates=cal.us_retail_release_dates or defaults.us_retail_release_dates,
                    ecb_accounts_release_dates=cal.ecb_accounts_release_dates or defaults.ecb_accounts_release_dates,
                )
        except Exception as exc:
            logger.debug("Invalid MACRO_CALENDAR_JSON env skipped: %s", exc)
    try:
        raw_redis = rc.get("macro:calendar:events:v1")
        if raw_redis:
            text = raw_redis.decode("utf-8") if isinstance(raw_redis, bytes) else str(raw_redis)
            cal = parse_macro_calendar_payload(text)
            if (
                cal.cbr_key_rate_dates
                or cal.cpi_release_dates
                or cal.uk_cpi_release_dates
                or cal.us_empire_release_dates
                or cal.us_nfp_release_dates
                or cal.boc_rate_decision_dates
                or cal.us_ppi_release_dates
                or cal.us_retail_release_dates
                or cal.ecb_accounts_release_dates
            ):
                return MacroEventCalendar(
                    cbr_key_rate_dates=cal.cbr_key_rate_dates or defaults.cbr_key_rate_dates,
                    cpi_release_dates=cal.cpi_release_dates or defaults.cpi_release_dates,
                    uk_cpi_release_dates=cal.uk_cpi_release_dates or defaults.uk_cpi_release_dates,
                    us_empire_release_dates=cal.us_empire_release_dates or defaults.us_empire_release_dates,
                    us_nfp_release_dates=cal.us_nfp_release_dates or defaults.us_nfp_release_dates,
                    boc_rate_decision_dates=cal.boc_rate_decision_dates or defaults.boc_rate_decision_dates,
                    us_ppi_release_dates=cal.us_ppi_release_dates or defaults.us_ppi_release_dates,
                    us_retail_release_dates=cal.us_retail_release_dates or defaults.us_retail_release_dates,
                    ecb_accounts_release_dates=cal.ecb_accounts_release_dates or defaults.ecb_accounts_release_dates,
                )
    except Exception as exc:
        logger.debug("Redis macro calendar read skipped: %s", exc)
    return defaults


def _load_cbr_key_rate_dates(rc: Any) -> frozenset[str]:
    """Backward-compatible helper returning scheduled CBR key-rate Fridays."""
    return _load_macro_event_calendar(rc).cbr_key_rate_dates


def _fetch_okx_rolling_tbr_60m(okx_symbol: str, rc: Any) -> float | None:
    """On-demand rolling 60m (12 closed 5m bars) OKX taker buy ratio via rubik v5 API."""
    cache_key = f"shadow:alpha_lab:okx_tbr60:{okx_symbol.strip().upper()}"
    try:
        cached = rc.get(cache_key)
        if cached is not None:
            text = cached.decode("utf-8") if isinstance(cached, bytes) else str(cached)
            val = float(text)
            if math.isfinite(val) and 0.0 <= val <= 1.0:
                return val
    except Exception as exc:
        logger.debug("OKX TBR60 cache read skipped: %s", exc)
    try:
        import httpx

        resp = httpx.get(
            "https://www.okx.com/api/v5/rubik/stat/taker-volume-contract",
            params={"instId": okx_symbol.strip().upper(), "period": "5m", "limit": 15},
            timeout=5.0,
            headers={"User-Agent": "Mozilla/5.0"},
            trust_env=False,
        )
        if resp.status_code != 200:
            return None
        payload = resp.json()
        if str(payload.get("code")) != "0":
            return None
        rows = payload.get("data") or []
        now_ms = int(time.time() * 1000)
        # Drop still-forming bar; row format is [ts_open_ms, sell_vol, buy_vol].
        closed = [r for r in rows if len(r) >= 3 and int(r[0]) + 300_000 <= now_ms][:12]
        if len(closed) < 10:
            return None
        sell_vol = sum(float(r[1]) for r in closed)
        buy_vol = sum(float(r[2]) for r in closed)
        tot = sell_vol + buy_vol
        if tot <= 0.0:
            return None
        tbr = round(buy_vol / tot, 6)
    except Exception as exc:
        logger.debug("OKX rubik TBR60 fetch skipped for %s: %s", okx_symbol, exc)
        return None
    try:
        rc.set(cache_key, str(tbr), ex=180)
    except Exception as exc:
        logger.debug("OKX TBR60 cache write skipped: %s", exc)
    return tbr


def _fetch_okx_lsr_chg_4h_pct(okx_symbol: str, rc: Any) -> float | None:
    """On-demand 4h log-change (%) of OKX global 5m long/short account ratio via rubik v5 API."""
    ccy = okx_symbol.strip().upper().split("-", maxsplit=1)[0]
    if not ccy:
        return None
    cache_key = f"shadow:alpha_lab:okx_lsr_c4h:{ccy}"
    try:
        cached = rc.get(cache_key)
        if cached is not None:
            text = cached.decode("utf-8") if isinstance(cached, bytes) else str(cached)
            val = float(text)
            if math.isfinite(val):
                return val
    except Exception as exc:
        logger.debug("OKX LSR4h cache read skipped: %s", exc)
    try:
        import httpx

        resp = httpx.get(
            "https://www.okx.com/api/v5/rubik/stat/contracts/long-short-account-ratio",
            params={"ccy": ccy, "period": "5m"},
            timeout=5.0,
            headers={"User-Agent": "Mozilla/5.0"},
            trust_env=False,
        )
        if resp.status_code != 200:
            return None
        payload = resp.json()
        if str(payload.get("code")) != "0":
            return None
        rows = payload.get("data") or []
        now_ms = int(time.time() * 1000)
        # Drop still-forming bar; row format is [ts_ms, long_short_ratio].
        closed = sorted(
            (
                (int(r[0]), float(r[1]))
                for r in rows
                if len(r) >= 2 and int(r[0]) + 300_000 <= now_ms and float(r[1]) > 0.0
            ),
            key=lambda x: x[0],
            reverse=True,
        )
        if len(closed) < 40:
            return None
        ts_now, lsr_now = closed[0]
        target_ms = ts_now - 4 * 3600 * 1000
        ts_prev, lsr_prev = min(closed[1:], key=lambda x: abs(x[0] - target_ms))
        if abs(ts_prev - target_ms) > 600_000 or lsr_prev <= 0.0:
            return None
        chg_pct = round(math.log(lsr_now / lsr_prev) * 100.0, 4)
        if not math.isfinite(chg_pct):
            return None
    except Exception as exc:
        logger.debug("OKX rubik LSR4h fetch skipped for %s: %s", ccy, exc)
        return None
    try:
        rc.set(cache_key, str(chg_pct), ex=180)
    except Exception as exc:
        logger.debug("OKX LSR4h cache write skipped: %s", exc)
    return chg_pct


def _fetch_okx_oi_usd_chg_4h_pct(okx_symbol: str, rc: Any) -> float | None:
    """On-demand 4h log-change (%) of OKX 1H open interest (USD) via rubik v5 API."""
    inst_id = okx_symbol.strip().upper()
    if not inst_id:
        return None
    cache_key = f"shadow:alpha_lab:okx_oi_usd_c4h:{inst_id}"
    try:
        cached = rc.get(cache_key)
        if cached is not None:
            text = cached.decode("utf-8") if isinstance(cached, bytes) else str(cached)
            val = float(text)
            if math.isfinite(val):
                return val
    except Exception as exc:
        logger.debug("OKX OI4h cache read skipped: %s", exc)
    try:
        import httpx

        resp = httpx.get(
            "https://www.okx.com/api/v5/rubik/stat/contracts/open-interest-history",
            params={"instId": inst_id, "period": "1H", "limit": 12},
            timeout=5.0,
            headers={"User-Agent": "Mozilla/5.0"},
            trust_env=False,
        )
        if resp.status_code != 200:
            return None
        payload = resp.json()
        if str(payload.get("code")) != "0":
            return None
        rows = payload.get("data") or []
        now_ms = int(time.time() * 1000)
        # Drop still-forming 1H bar; row format is [ts_open_ms, oi_contracts, oi_ccy, oi_usd].
        closed = sorted(
            (
                (int(r[0]), float(r[3]))
                for r in rows
                if len(r) >= 4 and int(r[0]) + 3_600_000 <= now_ms and float(r[3]) > 0.0
            ),
            key=lambda x: x[0],
            reverse=True,
        )
        if len(closed) < 5:
            return None
        ts_now, oi_now = closed[0]
        target_ms = ts_now - 4 * 3_600 * 1000
        ts_prev, oi_prev = min(closed[1:], key=lambda x: abs(x[0] - target_ms))
        if abs(ts_prev - target_ms) > 600_000 or oi_prev <= 0.0:
            return None
        chg_pct = round(math.log(oi_now / oi_prev) * 100.0, 4)
        if not math.isfinite(chg_pct):
            return None
    except Exception as exc:
        logger.debug("OKX rubik OI4h fetch skipped for %s: %s", inst_id, exc)
        return None
    try:
        rc.set(cache_key, str(chg_pct), ex=180)
    except Exception as exc:
        logger.debug("OKX OI4h cache write skipped: %s", exc)
    return chg_pct


def _evaluate_live_okx_moex_basis_z(
    rc: Any,
    prices: dict[str, Any],
    *,
    ts: datetime,
) -> list[dict[str, object]]:
    """Fast 15s evaluation of Track 8 OKX↔MOEX basis Z-score mean-reversion with calm guard."""
    out: list[dict[str, object]] = []
    try:
        from tinvest_signal_engine.adapters.redis_global_venues import (
            RedisGlobalVenueStore,
        )

        venue_quotes = RedisGlobalVenueStore(rc).load_quotes()
        if not venue_quotes:
            return out
        okx_px_map = {
            q.symbol.strip().upper(): float(q.price)
            for q in venue_quotes
            if q.venue == "OKX" and q.price > 0
        }
        if not okx_px_map:
            return out
        baselines, fast_states = _load_okx_moex_basis_states(rc, ts=ts)
        if not baselines and not fast_states:
            return out
        ref_1h = _load_okx_moex_ref_1h_prices(rc, ts=ts)
        live_z_map: dict[str, float] = {}
        for local_tk, okx_sym in ALPHA_LAB_OKX_CRYPTO_PAIRS:
            okx_px = okx_px_map.get(okx_sym)
            hit = lookup_moex_record(local_tk, prices)
            bl_cur = baselines.get(local_tk)
            if okx_px is None or hit is None or bl_cur is None or bl_cur.std_bps < 1e-6:
                continue
            moex_px_z = float(hit[1].get("last") or 0.0)
            if moex_px_z > 0.0:
                b_bps_z = math.log(moex_px_z / okx_px) * 10_000.0
                if math.isfinite(b_bps_z) and abs(b_bps_z) <= 500.0:
                    live_z_map[local_tk] = (b_bps_z - bl_cur.mean_bps) / bl_cur.std_bps
        for local_tk, okx_sym in ALPHA_LAB_OKX_CRYPTO_PAIRS:
            okx_px = okx_px_map.get(okx_sym)
            hit = lookup_moex_record(local_tk, prices)
            if okx_px is None or hit is None:
                continue
            rec = hit[1]
            # Iter 27 stale-quote guard: block frozen MOEX ticks (e.g. post-23:00 MSK feed stop).
            t5_raw = rec.get("ticks_5m")
            if t5_raw is not None and float(t5_raw or 0.0) <= 0.0:
                continue
            moex_px = float(rec.get("last") or 0.0)
            sp_raw = rec.get("spread_bps")
            sp_val = float(sp_raw) if sp_raw is not None else None
            ref_px = ref_1h.get(local_tk)
            okx_r1h = (
                ((okx_px - ref_px) / ref_px) * 10_000.0
                if (ref_px is not None and ref_px > 0.0)
                else None
            )
            bl_this = baselines.get(local_tk)
            det = evaluate_okx_moex_basis_z_reversion(
                local_ticker=local_tk,
                moex_price=moex_px,
                okx_price=okx_px,
                baseline=bl_this,
                now_utc=ts,
                spread_bps=sp_val,
                okx_ret_1h_bps=okx_r1h,
            )
            if det is not None and bl_this is not None:
                # On-demand 0ms-overhead enrichment with live OKX rolling 60m taker buy ratio (Iter 20).
                tbr_60m = _fetch_okx_rolling_tbr_60m(okx_sym, rc)
                if tbr_60m is not None:
                    det_enriched = evaluate_okx_moex_basis_z_reversion(
                        local_ticker=local_tk,
                        moex_price=moex_px,
                        okx_price=okx_px,
                        baseline=dc_replace(bl_this, okx_tbr_60m=tbr_60m),
                        now_utc=ts,
                        spread_bps=sp_val,
                        okx_ret_1h_bps=okx_r1h,
                    )
                    if det_enriched is not None:
                        det = det_enriched
                out.append(
                    {
                        "at": ts.isoformat(),
                        "signal_type": det.signal_type,
                        "ticker": det.ticker,
                        "entry_price": det.entry_price,
                        "detail": det.reason_ru,
                    }
                )
            det_fast = evaluate_okx_moex_fast_basis_rsj(
                local_ticker=local_tk,
                moex_price=moex_px,
                okx_price=okx_px,
                state=fast_states.get(local_tk),
                now_utc=ts,
                spread_bps=sp_val,
                okx_ret_1h_bps=okx_r1h,
            )
            if det_fast is not None:
                # On-demand enrichment with live OKX 4h USD open-interest contraction (Iter 23).
                oi_c4h = _fetch_okx_oi_usd_chg_4h_pct(okx_sym, rc)
                if oi_c4h is not None:
                    det_fast_enriched = evaluate_okx_moex_fast_basis_rsj(
                        local_ticker=local_tk,
                        moex_price=moex_px,
                        okx_price=okx_px,
                        state=fast_states.get(local_tk),
                        now_utc=ts,
                        spread_bps=sp_val,
                        okx_ret_1h_bps=okx_r1h,
                        okx_oi_usd_chg_4h_pct=oi_c4h,
                    )
                    if det_fast_enriched is not None:
                        det_fast = det_fast_enriched
                out.append(
                    {
                        "at": ts.isoformat(),
                        "signal_type": det_fast.signal_type,
                        "ticker": det_fast.ticker,
                        "entry_price": det_fast.entry_price,
                        "detail": det_fast.reason_ru,
                    }
                )
            fs_cur = fast_states.get(local_tk)
            det_jump = evaluate_okx_moex_basis_jump_mr(
                local_ticker=local_tk,
                moex_price=moex_px,
                okx_price=okx_px,
                baseline=baselines.get(local_tk),
                prev_basis_bps=fs_cur.prev_basis_bps if fs_cur is not None else None,
                prev_basis_ts=fs_cur.prev_basis_ts if fs_cur is not None else None,
                now_utc=ts,
                spread_bps=sp_val,
                okx_ret_1h_bps=okx_r1h,
            )
            if det_jump is not None:
                # On-demand enrichment with live OKX 4h L/S ratio (Iter 22) & USD OI 4h (Iter 23).
                lsr_c4h = _fetch_okx_lsr_chg_4h_pct(okx_sym, rc)
                oi_c4h = _fetch_okx_oi_usd_chg_4h_pct(okx_sym, rc)
                if lsr_c4h is not None or oi_c4h is not None:
                    det_jump_enriched = evaluate_okx_moex_basis_jump_mr(
                        local_ticker=local_tk,
                        moex_price=moex_px,
                        okx_price=okx_px,
                        baseline=baselines.get(local_tk),
                        prev_basis_bps=fs_cur.prev_basis_bps if fs_cur is not None else None,
                        prev_basis_ts=fs_cur.prev_basis_ts if fs_cur is not None else None,
                        now_utc=ts,
                        spread_bps=sp_val,
                        okx_ret_1h_bps=okx_r1h,
                        okx_lsr_chg_4h_pct=lsr_c4h,
                        okx_oi_usd_chg_4h_pct=oi_c4h,
                    )
                    if det_jump_enriched is not None:
                        det_jump = det_jump_enriched
                out.append(
                    {
                        "at": ts.isoformat(),
                        "signal_type": det_jump.signal_type,
                        "ticker": det_jump.ticker,
                        "entry_price": det_jump.entry_price,
                        "detail": det_jump.reason_ru,
                    }
                )
            det_mc = evaluate_okx_moex_multicoin_basis_mr(
                local_ticker=local_tk,
                moex_price=moex_px,
                okx_price=okx_px,
                baseline=baselines.get(local_tk),
                peer_z_scores=live_z_map,
                now_utc=ts,
                spread_bps=sp_val,
                okx_ret_1h_bps=okx_r1h,
            )
            if det_mc is not None:
                # On-demand enrichment with cached OKX 4h USD open-interest contraction (Iter 24).
                oi_c4h = _fetch_okx_oi_usd_chg_4h_pct(okx_sym, rc)
                if oi_c4h is not None:
                    det_mc_enriched = evaluate_okx_moex_multicoin_basis_mr(
                        local_ticker=local_tk,
                        moex_price=moex_px,
                        okx_price=okx_px,
                        baseline=baselines.get(local_tk),
                        peer_z_scores=live_z_map,
                        now_utc=ts,
                        spread_bps=sp_val,
                        okx_ret_1h_bps=okx_r1h,
                        okx_oi_usd_chg_4h_pct=oi_c4h,
                    )
                    if det_mc_enriched is not None:
                        det_mc = det_mc_enriched
                out.append(
                    {
                        "at": ts.isoformat(),
                        "signal_type": det_mc.signal_type,
                        "ticker": det_mc.ticker,
                        "entry_price": det_mc.entry_price,
                        "detail": det_mc.reason_ru,
                    }
                )
    except Exception as exc:
        logger.debug("Live OKX-MOEX basis Z evaluation error: %s", exc)
    return out


def evaluate_fast_crypto_shadow_once(rc: Any, *, now: datetime | None = None) -> int:
    """Fast 15s evaluation of 24/7 OKX crypto arbitrage signals only."""
    ts = now or datetime.now(tz=UTC)
    prices = _load_json_dict(rc, KEY_MOEX_PRICES)
    if not prices:
        return 0
    policy_state = _load_json_dict(rc, "shadow:policy:state")
    manual_overrides = _load_merged_manual_overrides(rc)
    triggers = _evaluate_cross_venue_triggers(
        rc,
        prices,
        ts=ts,
        weekend_only=False,
        fast_crypto_only=True,
    )
    triggers.extend(_evaluate_live_okx_moex_basis_z(rc, prices, ts=ts))
    return _persist_shadow_triggers(
        rc,
        triggers,
        policy_state=policy_state,
        manual_overrides=manual_overrides,
    )


def evaluate_live_shadow_once(rc: Any, *, now: datetime | None = None) -> int:
    """Evaluate calibrated shadow Russian-market & cross-venue detectors (24/7 for crypto/weekend Neo)."""
    live_clock = now is None
    ts = datetime.now(tz=UTC) if live_clock else now
    phase = classify_moex_session_phase(ts)
    prices = _load_json_dict(rc, KEY_MOEX_PRICES)
    if not prices:
        return 0
    policy_state = _load_json_dict(rc, "shadow:policy:state")
    manual_overrides = _load_merged_manual_overrides(rc)
    if phase in (MoexSessionPhase.CLOSED, MoexSessionPhase.WEEKEND_THIN):
        weekend_triggers = _evaluate_cross_venue_triggers(rc, prices, ts=ts, weekend_only=True)
        return _persist_shadow_triggers(
            rc,
            weekend_triggers,
            policy_state=policy_state,
            manual_overrides=manual_overrides,
        )
    quotes = RedisMarketRegimeStore(rc).load_global_quotes()
    levels = _load_json_dict(rc, KEY_MOEX_LEVELS)
    from tinvest_signal_engine.domain.shadow_evaluation import (
        resolve_effective_shadow_mode,
    )

    triggers: list[dict[str, object]] = []
    in_main = is_main_session_msk(ts)

    # 1. Global commodity lead -> MOEX lag
    for row in compute_global_moex_parity(quotes, prices):
        if row.global_change_pct is None or row.moex_change_pct is None:
            continue
        sig = detect_global_commodity_lead_moex_lag(
            global_symbol=row.global_symbol,
            moex_ticker=row.moex_ticker,
            global_move_bps=row.global_change_pct * 100.0,
            moex_move_bps=row.moex_change_pct * 100.0,
        )
        if sig is not None:
            triggers.append(
                {
                    "at": ts.isoformat(),
                    "signal_type": sig.signal_type,
                    "ticker": sig.moex_ticker,
                    "entry_price": row.moex_price,
                    "detail": f"lag={_fmt_signed_bps_0(sig.lag_bps)}bps",
                }
            )

    # 2. Calibrated cross-asset catch-up (gold miners & energy/FX exporters, main session only)
    if in_main:
        for pairs, detector_fn, cal in (
            (GOLD_MINER_CATCHUP_PAIRS, detect_gold_miner_catchup, GOLD_MINER_CATCHUP_CAL),
            (ENERGY_FX_EXPORTER_PAIRS, detect_energy_fx_exporter_catchup, ENERGY_FX_CATCHUP_CAL),
        ):
            px_key = "px_60m_ago" if cal.lookback_minutes >= 60 else "px_30m_ago"
            for leader_key, follower_key in pairs:
                l_rec = prices.get(leader_key)
                f_rec = prices.get(follower_key)
                if not l_rec or not f_rec:
                    continue
                f_sp = f_rec.get("spread_bps")
                if f_sp is not None and float(f_sp) > cal.max_entry_spread_bps:
                    continue
                lp0 = float(l_rec.get(px_key) or 0.0)
                lp1 = float(l_rec.get("last") or 0.0)
                fp0 = float(f_rec.get(px_key) or 0.0)
                fp1 = float(f_rec.get("last") or 0.0)
                if min(lp0, lp1, fp0, fp1) <= 0:
                    continue
                t5 = float(l_rec.get("ticks_5m") or 0.0)
                t60 = float(l_rec.get("ticks_60m") or 0.0)
                avg_5 = t60 / 12.0 if t60 > 0 else 0.0
                vol_ratio = (t5 / avg_5) if avg_5 > 0 else 1.0
                l_mv = ((lp1 - lp0) / lp0) * 10_000.0
                f_mv = ((fp1 - fp0) / fp0) * 10_000.0
                sig = detector_fn(
                    leader_ticker=leader_key,
                    follower_ticker=follower_key,
                    leader_move_bps=l_mv,
                    follower_move_bps=f_mv,
                    leader_volume_ratio=vol_ratio,
                    min_leader_move_bps=cal.min_leader_move_bps,
                    min_volume_ratio=cal.min_volume_ratio,
                    min_lag_bps=cal.min_lag_bps,
                )
                if sig is not None:
                    triggers.append(
                        {
                            "at": ts.isoformat(),
                            "signal_type": sig.signal_type,
                            "ticker": follower_key.split("_")[0],
                            "entry_price": fp1,
                            "detail": f"{leader_key.split('_')[0]} {_fmt_signed_bps_0(l_mv)}bps vs {_fmt_signed_bps_0(f_mv)}bps (lag {_fmt_signed_bps_0(sig.lag_bps)}bps, v={vol_ratio:.1f}x)",
                        }
                    )

    # 3. Calibrated MOEX session patterns (real main_vwap, morning_hi/lo, spread gate)
    for inst, rec in prices.items():
        last = float(rec.get("last") or 0.0)
        lvl = levels.get(inst)
        if last <= 0 or not lvl:
            continue
        prev_close = float(lvl.get("prev_close") or 0.0)
        if prev_close <= 0:
            continue
        sp_val = rec.get("spread_bps")
        if sp_val is not None and float(sp_val) > EVENING_DISLOCATION_CAL.max_entry_spread_bps:
            continue
        m_hi = float(rec.get("morning_hi") or lvl.get("pdh") or last)
        m_lo = float(rec.get("morning_lo") or lvl.get("pdl") or last)
        real_vwap = float(rec.get("main_vwap") or 0.0)

        # Morning gap reversal (check real morning extreme)
        for m_px in (m_hi, m_lo):
            sig_m = detect_morning_open_gap_play(
                ticker=inst,
                at=ts,
                prev_main_close=prev_close,
                morning_price=m_px,
                open_price=last,
                min_gap_bps=MORNING_GAP_CAL.min_gap_bps,
                min_reversal_fraction=MORNING_GAP_CAL.min_reversal_fraction,
            )
            if sig_m is not None:
                triggers.append(
                    {
                        "at": ts.isoformat(),
                        "signal_type": sig_m.signal_type,
                        "ticker": inst.split("_")[0],
                        "entry_price": last,
                        "detail": sig_m.reason_ru,
                    }
                )
                break

        # Evening thin dislocation (equities only, REAL main VWAP)
        if real_vwap > 0 and (not EVENING_DISLOCATION_CAL.equities_only or inst.endswith("_TQBR")):
            sig_e = detect_evening_thin_dislocation(
                ticker=inst,
                at=ts,
                main_session_vwap=real_vwap,
                current_price=last,
                min_dislocation_bps=EVENING_DISLOCATION_CAL.min_dislocation_bps,
            )
            if sig_e is not None:
                triggers.append(
                    {
                        "at": ts.isoformat(),
                        "signal_type": sig_e.signal_type,
                        "ticker": inst.split("_")[0],
                        "entry_price": last,
                        "detail": f"{sig_e.reason_ru} ({_fmt_signed_bps_0(sig_e.deviation_bps)}bps от VWAP {real_vwap:g})",
                    }
                )

        # Clearing trap rebound
        sig_c = detect_clearing_trap_rebound(
            ticker=inst,
            at=ts,
            pre_clearing_price=prev_close,
            sweep_extreme=float(lvl.get("pdl") if last >= prev_close else lvl.get("pdh") or last),
            rebound_price=last,
            min_sweep_bps=CLEARING_CAL.min_sweep_bps,
        )
        if sig_c is not None:
            triggers.append(
                {
                    "at": ts.isoformat(),
                    "signal_type": sig_c.signal_type,
                    "ticker": inst.split("_")[0],
                    "entry_price": last,
                    "detail": sig_c.reason_ru,
                }
            )

    # 4. Calibrated 5m SPBFUT futures + top-10 TQBR equity traps (throttled to every 5m in main session)
    if in_main and any(
        resolve_effective_shadow_mode(st, policy_state=policy_state, manual_overrides=manual_overrides) != "OFF"
        for st in (
            "futures_bull_trap_short",
            "futures_bear_trap_long",
            "tqbr_bull_trap_short",
            "tqbr_bear_trap_long",
        )
    ):
        triggers.extend(
            _evaluate_live_futures_traps(
                rc, ts=(datetime.now(tz=UTC) if live_clock else ts)
            )
        )

    # 5. Wave 2 calibrated detectors (open reversion, 3d dump bounce, VWAP pullback, regime ORB, OI squeeze fade)
    regime_dict = _load_json_dict(rc, "market:regime:latest")
    eq_reg = str(regime_dict.get("equity_regime") or "").upper()
    imoex_chg = regime_dict.get("imoex_change_pct")
    market_is_trend_down = eq_reg == "TREND_DOWN" or (
        imoex_chg is not None and float(imoex_chg) * 100.0 <= ORB_TREND_DOWN_CAL.market_trend_down_bps
    )
    for inst, rec in prices.items():
        last = float(rec.get("last") or 0.0)
        lvl = levels.get(inst) or {}
        if last <= 0:
            continue
        is_fut = inst.endswith("_SPBFUT")
        sp_val = rec.get("spread_bps")
        if sp_val is not None and float(sp_val) > PREV_DAY_OPEN_REV_CAL.max_entry_spread_bps:
            continue
        prev_close = float(lvl.get("prev_close") or 0.0)
        prev_ret = lvl.get("prev_day_ret_bps")
        if prev_close > 0 and prev_ret is not None:
            sig_rev = detect_prev_day_open_reversion(
                ticker=inst,
                at=ts,
                is_futures=is_fut,
                prev_day_return_bps=float(prev_ret),
                current_price=last,
                reference_price=prev_close,
                min_pump_bps=PREV_DAY_OPEN_REV_CAL.min_pump_bps,
                min_dump_bps=PREV_DAY_OPEN_REV_CAL.min_dump_bps,
            )
            if sig_rev is not None:
                triggers.append({
                    "at": ts.isoformat(),
                    "signal_type": sig_rev.signal_type,
                    "ticker": inst.split("_")[0],
                    "entry_price": last,
                    "detail": sig_rev.reason_ru,
                })
        ret_3d = lvl.get("ret_3d_bps")
        if is_fut and prev_close > 0 and ret_3d is not None:
            sig_3d = detect_multiday_dump_bounce(
                ticker=inst,
                at=ts,
                is_futures=True,
                cum_3d_return_bps=float(ret_3d),
                current_price=last,
                reference_price=prev_close,
                min_dump_bps=MULTIDAY_DUMP_BOUNCE_CAL.min_dump_bps,
            )
            if sig_3d is not None:
                triggers.append({
                    "at": ts.isoformat(),
                    "signal_type": sig_3d.signal_type,
                    "ticker": inst.split("_")[0],
                    "entry_price": last,
                    "detail": sig_3d.reason_ru,
                })
        if is_fut:
            vwap = float(rec.get("main_vwap") or 0.0)
            px_30m = float(rec.get("px_30m_ago") or 0.0)
            chg_5m = float(rec.get("change_5m_pct") or 0.0)
            if vwap > 0 and px_30m > 0:
                sig_vp = detect_vwap_trend_pullback_short(
                    ticker=inst,
                    at=ts,
                    is_futures=True,
                    session_vwap=vwap,
                    price_30m_ago=px_30m,
                    current_price=last,
                    bar_falling=(chg_5m < 0.0),
                    min_prior_below_vwap_bps=VWAP_PULLBACK_SHORT_CAL.min_prior_below_vwap_bps,
                    max_touch_band_bps=VWAP_PULLBACK_SHORT_CAL.max_touch_band_bps,
                )
                if sig_vp is not None:
                    triggers.append({
                        "at": ts.isoformat(),
                        "signal_type": sig_vp.signal_type,
                        "ticker": inst.split("_")[0],
                        "entry_price": last,
                        "detail": sig_vp.reason_ru,
                    })
        else:
            orb_hi = float(rec.get("orb_hi") or 0.0)
            orb_lo = float(rec.get("orb_lo") or 0.0)
            orb_avg = float(rec.get("orb_avg_ticks_5m") or 0.0)
            t5 = float(rec.get("ticks_5m") or 0.0)
            sp_ok = sp_val is None or float(sp_val) <= ORB_TREND_DOWN_CAL.max_entry_spread_bps
            if sp_ok and orb_hi > orb_lo > 0 and orb_avg > 0:
                sig_orb = detect_orb_breakdown_trend_down(
                    ticker=inst,
                    at=ts,
                    is_futures=False,
                    orb_high=orb_hi,
                    orb_low=orb_lo,
                    current_price=last,
                    bar_red=(float(rec.get("change_5m_pct") or 0.0) < 0.0),
                    volume_ratio=(t5 / orb_avg),
                    market_is_trend_down=market_is_trend_down,
                    min_orb_bps=ORB_TREND_DOWN_CAL.min_orb_bps,
                    max_orb_bps=ORB_TREND_DOWN_CAL.max_orb_bps,
                    min_volume_ratio=ORB_TREND_DOWN_CAL.min_volume_ratio,
                )
                if sig_orb is not None:
                    triggers.append({
                        "at": ts.isoformat(),
                        "signal_type": sig_orb.signal_type,
                        "ticker": inst.split("_")[0],
                        "entry_price": last,
                        "detail": sig_orb.reason_ru,
                    })

    if in_main and any(
        resolve_effective_shadow_mode(st, policy_state=policy_state, manual_overrides=manual_overrides) != "OFF"
        for st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
    ):
        triggers.extend(
            _evaluate_live_alpha_lab_patterns(
                rc,
                ts=(datetime.now(tz=UTC) if live_clock else ts),
                use_live_emit_ts=live_clock,
            )
        )

    if in_main and resolve_effective_shadow_mode(
        "oi_short_squeeze_fade_short",
        policy_state=policy_state,
        manual_overrides=manual_overrides,
    ) != "OFF":
        triggers.extend(
            _evaluate_live_oi_squeeze_fade(
                rc, ts=(datetime.now(tz=UTC) if live_clock else ts)
            )
        )

    triggers.extend(
        _evaluate_cross_venue_triggers(
            rc,
            prices,
            ts=(datetime.now(tz=UTC) if live_clock else ts),
            weekend_only=False,
        )
    )
    return _persist_shadow_triggers(
        rc,
        triggers,
        policy_state=policy_state,
        manual_overrides=manual_overrides,
    )


def check_signal_lifecycles_once(rc: Any) -> int:
    """Advance active tracked signals (+1R/target/stop replies) and +15m/+1h follow-up telemetry."""
    from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client
    from tinvest_signal_engine.config import load_secret
    from tinvest_signal_engine.domain.signal_lifecycle import update_followup_telemetry

    store = RedisSignalLifecycleStore(rc)
    prices = _load_json_dict(rc, KEY_MOEX_PRICES)
    if not prices:
        return 0
    now = datetime.now(tz=UTC)

    # 1. Refresh post-signal follow-up telemetry per horizon (INTRADAY: 4h/24h, SWING: 168h/240h)
    for rec_item in store.list_active_followups():
        is_swing = rec_item.horizon.upper() == "SWING"
        freeze_sec = 168 * 3600.0 if is_swing else 4 * 3600.0
        prune_sec = 240 * 3600.0 if is_swing else 86_400.0
        age_sec = (now - rec_item.opened_at).total_seconds()
        if age_sec > prune_sec:
            store.remove_followup_from_index(rec_item.chat_id, rec_item.message_id)
            continue
        if age_sec > freeze_sec:
            continue
        hit_f = lookup_moex_record(rec_item.instrument_id, prices) or lookup_moex_record(
            rec_item.ticker, prices
        )
        if hit_f and float(hit_f[1].get("last") or 0.0) > 0:
            upd_f = update_followup_telemetry(
                rec_item,
                current_price=float(hit_f[1]["last"]),
                now=now,
            )
            if upd_f != rec_item:
                store.save_followup(upd_f)

    # 2. Emit threaded +1R / target / stop replies for tracked 5m patterns
    sent = 0
    active = store.list_active()
    if active:
        token = os.getenv("TELEGRAM_BOT_TOKEN") or load_secret("TELEGRAM_BOT_TOKEN", service_name="delivery_worker")
        if token:
            client = telegram_http_client()
            try:
                for tracked in active:
                    hit = lookup_moex_record(tracked.instrument_id, prices) or lookup_moex_record(
                        tracked.ticker, prices
                    )
                    rec = hit[1] if hit else None
                    if not rec or float(rec.get("last") or 0.0) <= 0:
                        continue
                    updated, event = evaluate_tracked_signal(
                        tracked, current_price=float(rec["last"]), now=now
                    )
                    if event is None:
                        if updated != tracked:
                            store.save(updated)
                        continue
                    if event.reply_html:
                        payload: dict[str, Any] = {
                            "chat_id": tracked.chat_id,
                            "text": event.reply_html,
                            "parse_mode": "HTML",
                            "disable_web_page_preview": True,
                            "reply_to_message_id": tracked.message_id,
                        }
                        if tracked.message_thread_id is not None:
                            payload["message_thread_id"] = tracked.message_thread_id
                        try:
                            resp = client.post(
                                f"https://api.telegram.org/bot{token}/sendMessage",
                                json=payload,
                            )
                            if resp.status_code == 200:
                                sent += 1
                        except Exception as exc:
                            logger.debug("Lifecycle reply failed: %s", exc)
                    if updated.status == "CLOSED":
                        store.remove(tracked.signal_id)
                    else:
                        store.save(updated)
            finally:
                client.close()

    # 3. Advance active SWING setups (TP1 breakeven/trailing, TP2, stop, 7d expiry + ClickHouse outcomes)
    try:
        from tinvest_signal_engine.services.swing_scanner_service import (
            advance_swing_lifecycles_once,
        )

        sent += advance_swing_lifecycles_once(rc, prices=prices, send_replies=True, now=now)
    except Exception as exc:
        logger.warning("SWING lifecycle check failed: %s", exc)
    return sent


def _resolve_breaking_news_telegram_target() -> tuple[str | None, str | None, int | None]:
    """Resolve breaking-news Telegram target: override > Alerts (session) topic > main topic."""
    from tinvest_signal_engine.config import load_secret

    def _get(name: str) -> str | None:
        val = os.getenv(name)
        if val is not None and val.strip():
            return val.strip()
        loaded = load_secret(name, service_name="delivery_worker")
        return loaded.strip() if loaded and loaded.strip() else None

    def _parse_thread(raw: str | None) -> int | None:
        if not raw:
            return None
        try:
            return int(raw)
        except ValueError:
            return None

    bn_chat = _get("BREAKING_NEWS_TELEGRAM_CHAT_ID")
    bn_thread_raw = _get("BREAKING_NEWS_TELEGRAM_MESSAGE_THREAD_ID")
    if bn_chat or bn_thread_raw:
        token = (
            _get("BREAKING_NEWS_TELEGRAM_BOT_TOKEN")
            or _get("SESSION_ALERT_TELEGRAM_BOT_TOKEN")
            or _get("TELEGRAM_BOT_TOKEN")
        )
        chat_id = bn_chat or _get("SESSION_ALERT_TELEGRAM_CHAT_ID") or _get("TELEGRAM_CHAT_ID")
        return token, chat_id, _parse_thread(bn_thread_raw)

    sess_chat = _get("SESSION_ALERT_TELEGRAM_CHAT_ID")
    sess_thread_raw = _get("SESSION_ALERT_TELEGRAM_MESSAGE_THREAD_ID")
    if sess_chat or sess_thread_raw:
        token = _get("SESSION_ALERT_TELEGRAM_BOT_TOKEN") or _get("TELEGRAM_BOT_TOKEN")
        chat_id = sess_chat or _get("TELEGRAM_CHAT_ID")
        return token, chat_id, _parse_thread(sess_thread_raw)

    return (
        _get("TELEGRAM_BOT_TOKEN"),
        _get("TELEGRAM_CHAT_ID"),
        _parse_thread(_get("TELEGRAM_MESSAGE_THREAD_ID")),
    )


def _build_breaking_news_market_context(
    tickers: tuple[str, ...],
    moex_prices: Mapping[str, Mapping[str, float]],
) -> tuple[str, ...]:
    """Build compact live MOEX quote context lines for breaking-news LLM synthesis."""
    from tinvest_signal_engine.domain.number_format import signed_float

    lines: list[str] = []
    seen_bases: set[str] = set()
    for t in tickers[:5]:
        for key, rec in moex_prices.items():
            base = key.split("_", maxsplit=1)[0]
            if base in seen_bases:
                continue
            if base != t and not (len(t) == 2 and base.startswith(t)):
                continue
            price = rec.get("price") or rec.get("last_price")
            if price is None:
                continue
            parts = [f"{base}: цена {float(price):.2f}"]
            chg5 = rec.get("change_5m_pct")
            if chg5 is not None:
                parts.append(f"5м {signed_float(float(chg5), 2)}%")
            chg_day = rec.get("change_day_pct") or rec.get("change_pct")
            if chg_day is not None:
                parts.append(f"сессия {signed_float(float(chg_day), 2)}%")
            lines.append(", ".join(parts))
            seen_bases.add(base)
            break
    return tuple(lines)


def _enrich_breaking_news_candidate_html(
    rc: Any,
    cand: Any,
    moex_prices: Mapping[str, Mapping[str, float]],
) -> str:
    """Synthesize LLM thesis bullets and market impact for one breaking-news alert (fail-open)."""
    if os.getenv("BREAKING_NEWS_LLM_ENABLED", "true").lower() not in {"1", "true", "yes"}:
        return str(cand.message_html)
    from tinvest_signal_engine.config import load_secret

    api_key = (
        os.getenv("GEMINI_API_KEY")
        or load_secret("GEMINI_API_KEY", service_name="delivery_worker")
        or ""
    ).strip()
    if not api_key:
        return str(cand.message_html)

    from tinvest_signal_engine.adapters.gemini_analyzer import GeminiLlmAnalyzer
    from tinvest_signal_engine.adapters.news_article_fetcher import (
        fetch_breaking_news_article_texts,
    )
    from tinvest_signal_engine.adapters.redis_llm_budget import RedisLlmBudgetStore
    from tinvest_signal_engine.domain.breaking_news_llm import (
        BreakingNewsDigestResult,
        BreakingNewsLlmContext,
        build_breaking_news_excerpts,
        render_breaking_news_alert_html,
    )
    from tinvest_signal_engine.domain.llm_budget import LlmBudgetPolicy

    daily_limit = int(os.getenv("LLM_DAILY_TOKEN_BUDGET") or "200000")
    bn_quota_pct = int(os.getenv("BREAKING_NEWS_LLM_QUOTA_PCT") or "45")
    budget_store = RedisLlmBudgetStore(
        rc,
        policy=LlmBudgetPolicy(
            daily_total_tokens=daily_limit,
            quotas_pct={
                "signal_enrichment": 38,
                "briefings": 10,
                "breaking_news": bn_quota_pct,
                "copilot": 7,
            },
        ),
    )
    cluster = cand.cluster
    cache_key = f"llm:breaking_news:v1:{cluster.cluster_id}:{len(cluster.sources)}"
    cached = budget_store.get_cached(cache_key)
    if isinstance(cached, Mapping):
        cached_digest = BreakingNewsDigestResult.from_cache_dict(cached)
        if cached_digest is not None:
            return render_breaking_news_alert_html(
                cluster=cluster,
                linked_move_note=cand.linked_move_note,
                position_warning=cand.position_warning,
                digest=cached_digest,
            )

    if not budget_store.allow(feature="breaking_news", estimated_tokens=1100):
        logger.debug("Breaking news LLM budget exceeded; sending deterministic alert for %s", cluster.cluster_id)
        return str(cand.message_html)

    excerpts = build_breaking_news_excerpts(cluster)
    if cluster.source_urls and any(len(e.text) < 240 for e in excerpts):
        fetched_texts = fetch_breaking_news_article_texts(
            cluster.source_urls,
            timeout_seconds=3.5,
            max_sources=2,
        )
        if fetched_texts:
            excerpts = build_breaking_news_excerpts(cluster, fetched_texts=fetched_texts)

    context = BreakingNewsLlmContext(
        cluster=cluster,
        source_excerpts=excerpts,
        linked_move_note=cand.linked_move_note,
        position_warning=cand.position_warning,
        market_context_lines=_build_breaking_news_market_context(cluster.tickers, moex_prices),
    )
    model_name = (
        os.getenv("BREAKING_NEWS_ANALYZER_MODEL")
        or os.getenv("GEMINI_BREAKING_NEWS_MODEL")
        or "gemini-pro-latest"
    )
    analyzer = GeminiLlmAnalyzer(
        api_key=api_key,
        analyzer_model=model_name,
        timeout_seconds=float(os.getenv("BREAKING_NEWS_LLM_TIMEOUT_SECONDS") or "35.0"),
    )
    try:
        digest = analyzer.synthesize_breaking_news(context)
    except Exception as exc:
        logger.warning("Breaking news LLM synthesis failed for %s: %s", cluster.cluster_id, exc)
        return str(cand.message_html)
    finally:
        analyzer.close()

    if digest is None:
        return str(cand.message_html)
    budget_store.record_usage(feature="breaking_news", tokens_used=digest.tokens_used or 800)
    budget_store.set_cached(cache_key, digest.to_cache_dict())
    return render_breaking_news_alert_html(
        cluster=cluster,
        linked_move_note=cand.linked_move_note,
        position_warning=cand.position_warning,
        digest=digest,
    )


def _load_recent_breaking_sigs(rc: Any) -> list[dict[str, Any]]:
    raw = rc.get(KEY_BREAKING_RECENT_SIGS)
    if not raw:
        return []
    try:
        text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
        items = json.loads(text)
    except Exception:
        return []
    if not isinstance(items, list):
        return []
    cutoff = time.time() - 360 * 60
    return [
        it for it in items
        if isinstance(it, dict) and float(it.get("ts") or 0.0) >= cutoff
    ]


def _save_recent_breaking_sigs(rc: Any, sigs: list[dict[str, Any]]) -> None:
    try:
        rc.set(KEY_BREAKING_RECENT_SIGS, json.dumps(sigs[-60:], ensure_ascii=False), ex=86_400)
    except Exception:
        pass


def _load_news_flow_anomalies(rc: Any) -> list[dict[str, Any]]:
    raw = rc.get("news:anomalies:v1")
    if not raw:
        return []
    try:
        text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
        items = json.loads(text)
        return [it for it in items if isinstance(it, dict)] if isinstance(items, list) else []
    except Exception:
        return []


def _check_breaking_news_llm_gate(
    rc: Any,
    cand: Any,
    *,
    recent_sigs: list[dict[str, Any]] | tuple[Mapping[str, Any], ...] = (),
) -> bool | None:
    """Run cached date-aware binary YES/NO Flash-Lite gatekeeper for a breaking-news candidate."""
    if os.getenv("BREAKING_NEWS_GATE_ENABLED", "true").lower() not in {"1", "true", "yes"}:
        return True
    cluster = cand.cluster
    cache_key = f"{KEY_BREAKING_GATE_PREFIX}{cluster.cluster_id}"
    cached = rc.get(cache_key)
    if cached is not None:
        val = cached.decode("utf-8") if isinstance(cached, (bytes, bytearray)) else str(cached)
        if val == "1":
            return True
        if val == "0":
            return False

    from tinvest_signal_engine.config import load_secret

    api_key = (
        os.getenv("GEMINI_API_KEY")
        or load_secret("GEMINI_API_KEY", service_name="delivery_worker")
        or ""
    ).strip()
    if not api_key:
        return None

    from tinvest_signal_engine.adapters.gemini_analyzer import GeminiLlmAnalyzer

    gate_model = os.getenv("BREAKING_NEWS_GATE_MODEL") or "gemini-3.8-flash"
    analyzer = GeminiLlmAnalyzer(
        api_key=api_key,
        gatekeeper_model=gate_model,
        timeout_seconds=float(os.getenv("BREAKING_NEWS_GATE_TIMEOUT_SECONDS") or "12.0"),
    )
    recent_headlines = tuple(
        str(s.get("headline_ru") or s.get("title") or "").strip()
        for s in recent_sigs[-15:]
        if str(s.get("headline_ru") or s.get("title") or "").strip()
    )
    try:
        verdict = analyzer.is_breaking_news_publishable(
            title=cluster.title,
            summary=cluster.summary,
            category=str(cluster.category),
            tickers=tuple(cluster.tickers),
            linked_move_note=cand.linked_move_note,
            flow_note=cand.flow_note,
            position_warning=cand.position_warning,
            watchlist_hit=cand.watchlist_hit,
            source_url=cluster.url,
            recent_published_headlines=recent_headlines,
        )
    except Exception as exc:
        logger.warning("Breaking news binary LLM gate failed for %s: %s", cluster.cluster_id, exc)
        return None
    finally:
        analyzer.close()

    if verdict is not None:
        try:
            rc.set(cache_key, "1" if verdict else "0", ex=86_400)
        except Exception:
            pass
    return verdict


def dispatch_breaking_news_once(rc: Any, *, now_utc: datetime | None = None) -> int:
    """Send fast first-source breaking news alerts gated by combined rules + binary YES/NO LLM."""
    if os.getenv("BREAKING_NEWS_ALERTS_ENABLED", "true").lower() not in {"1", "true", "yes"}:
        return 0
    from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client
    from tinvest_signal_engine.config import load_quiet_hours_policy_from_env

    raw_max_per_hour = int(os.getenv("BREAKING_NEWS_MAX_PER_HOUR") or "0")
    max_per_hour: int | None = raw_max_per_hour if raw_max_per_hour > 0 else None
    max_age_minutes = int(os.getenv("BREAKING_NEWS_MAX_AGE_MINUTES") or "30")
    hub = RedisNewsHubStore(rc)
    clusters = hub.recent_clusters(limit=30, min_impact=55, max_age_hours=1.0)
    if not clusters:
        return 0
    prices = _load_json_dict(rc, KEY_MOEX_PRICES)
    profile = RedisTraderProfileStore(rc).load()
    raw_sent = rc.smembers(KEY_BREAKING_SENT_SET) or set()
    already_sent = {
        x.decode("utf-8") if isinstance(x, (bytes, bytearray)) else str(x)
        for x in raw_sent
    }
    hourly_bucket = f"{KEY_BREAKING_HOURLY}:{int(time.time() // 3600)}"
    hourly_count = int(rc.get(hourly_bucket) or 0)
    remaining_slots: int | None = (
        max(0, max_per_hour - hourly_count) if max_per_hour is not None else None
    )
    if remaining_slots == 0:
        return 0

    ref_now = (
        datetime.now(tz=UTC)
        if now_utc is None
        else (now_utc.replace(tzinfo=UTC) if now_utc.tzinfo is None else now_utc.astimezone(UTC))
    )
    quiet_policy = load_quiet_hours_policy_from_env()
    recent_sigs = _load_recent_breaking_sigs(rc)
    flow_anomalies = _load_news_flow_anomalies(rc)

    candidates = select_breaking_news_alerts(
        clusters,
        moex_prices=prices,
        trader_profile=profile,
        already_sent_ids=already_sent,
        hourly_sent_count=hourly_count,
        max_per_hour=max_per_hour,
        now=ref_now,
        max_age_minutes=max_age_minutes,
        impulse_max_age_minutes=max_age_minutes,
        recent_sent_signatures=recent_sigs,
        flow_anomalies=flow_anomalies,
        max_candidates=max(remaining_slots * 3, 6) if remaining_slots is not None else 12,
    )
    if not candidates:
        return 0

    token, chat_id, thread_id = _resolve_breaking_news_telegram_target()
    if not (token and chat_id):
        return 0

    sent = 0
    client = telegram_http_client()
    try:
        for cand in candidates:
            if remaining_slots is not None and sent >= remaining_slots:
                break
            if is_duplicate_of_recent_breaking(cand.cluster, recent_sigs, now=ref_now):
                rc.sadd(KEY_BREAKING_SENT_SET, cand.cluster.cluster_id)
                rc.expire(KEY_BREAKING_SENT_SET, 86_400)
                continue

            verdict = _check_breaking_news_llm_gate(rc, cand, recent_sigs=recent_sigs)
            if verdict is False:
                logger.info(
                    "Breaking news vetoed by binary LLM gate (kept in ticker history): %s (%s)",
                    cand.cluster.cluster_id,
                    cand.cluster.title[:80],
                )
                rc.sadd(KEY_BREAKING_SENT_SET, cand.cluster.cluster_id)
                rc.expire(KEY_BREAKING_SENT_SET, 86_400)
                continue
            if verdict is None and not passes_deterministic_fallback(cand):
                continue

            msg_text = _enrich_breaking_news_candidate_html(rc, cand, prices)
            if len(msg_text) > 4096:
                from tinvest_signal_engine.adapters.telegram_command_replies import (
                    _safe_truncate_html,
                )

                msg_text = _safe_truncate_html(msg_text, 4096)
            payload: dict[str, Any] = {
                "chat_id": chat_id,
                "text": msg_text,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            }
            if thread_id is not None:
                payload["message_thread_id"] = thread_id
            prio = (
                "critical"
                if cand.position_warning
                else (
                    "high"
                    if cand.cluster.impact_score >= quiet_policy.min_breaking_impact_for_sound
                    else "medium"
                )
            )
            if quiet_policy.should_disable_notification(
                signal_type="breaking_news",
                at_utc=ref_now,
                impact_score=cand.cluster.impact_score,
                priority=prio,
            ):
                payload["disable_notification"] = True
            try:
                resp = client.post(
                    f"https://api.telegram.org/bot{token}/sendMessage",
                    json=payload,
                )
                if resp.status_code == 200:
                    rc.sadd(KEY_BREAKING_SENT_SET, cand.cluster.cluster_id)
                    rc.expire(KEY_BREAKING_SENT_SET, 86_400)
                    headline_plain = ""
                    if "<b>" in msg_text and "</b>" in msg_text:
                        import re as _re

                        m_hl = _re.search(r"<b>(.*?)</b>", msg_text, flags=_re.DOTALL)
                        if m_hl:
                            headline_plain = " ".join(_re.sub(r"<[^>]+>", " ", m_hl.group(1)).split())[:180]
                    recent_sigs.append(
                        {
                            "cluster_id": cand.cluster.cluster_id,
                            "title": cand.cluster.title,
                            "headline_ru": headline_plain,
                            "summary": (cand.cluster.summary or "")[:200],
                            "tickers": list(cand.cluster.tickers),
                            "category": str(cand.cluster.category),
                            "ts": time.time(),
                        }
                    )
                    _save_recent_breaking_sigs(rc, recent_sigs)
                    rc.incr(hourly_bucket)
                    rc.expire(hourly_bucket, 7200)
                    sent += 1
            except Exception as exc:
                logger.debug("Breaking news send failed: %s", exc)
    finally:
        client.close()
    return sent

def check_price_alerts_once(rc: Any) -> int:
    """Evaluate active /alert price and PDH/PDL triggers against Redis prices (0 DB load)."""
    from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client
    from tinvest_signal_engine.adapters.redis_price_alerts import RedisPriceAlertStore
    from tinvest_signal_engine.config import load_secret
    from tinvest_signal_engine.domain.price_alerts import (
        evaluate_alert_trigger,
        format_triggered_alert_html,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_chart_action_keyboard,
    )

    root_store = RedisPriceAlertStore(rc)
    scoped_alerts: list[tuple[RedisPriceAlertStore, tuple[Any, ...]]] = []
    for scope_uid in root_store.list_user_scopes():
        store = RedisPriceAlertStore(rc, user_id=scope_uid)
        alerts = store.load()
        if alerts:
            scoped_alerts.append((store, alerts))
    if not scoped_alerts:
        return 0
    prices = _load_json_dict(rc, KEY_MOEX_PRICES)
    levels = _load_json_dict(rc, KEY_MOEX_LEVELS)
    if not prices:
        return 0
    token = os.getenv("TELEGRAM_BOT_TOKEN") or load_secret("TELEGRAM_BOT_TOKEN", service_name="delivery_worker")
    if not token:
        return 0

    sent = 0
    client = telegram_http_client()
    try:
        for store, alerts in scoped_alerts:
            remaining = []
            for alert in alerts:
                hit, last_px, ref_lvl = evaluate_alert_trigger(
                    alert, moex_prices=prices, moex_levels=levels
                )
                if not hit or last_px is None:
                    remaining.append(alert)
                    continue
                payload: dict[str, Any] = {
                    "chat_id": alert.chat_id,
                    "text": format_triggered_alert_html(alert, current_price=last_px, ref_level=ref_lvl),
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                }
                if alert.thread_id is not None:
                    payload["message_thread_id"] = alert.thread_id
                kb = build_chart_action_keyboard(alert.ticker)
                if kb is not None:
                    payload["reply_markup"] = kb
                try:
                    resp = client.post(
                        f"https://api.telegram.org/bot{token}/sendMessage",
                        json=payload,
                    )
                    if resp.status_code == 200:
                        sent += 1
                    else:
                        remaining.append(alert)
                except Exception as exc:
                    logger.debug("Price alert send failed: %s", exc)
                    remaining.append(alert)
            if len(remaining) != len(alerts):
                store.save(tuple(remaining))
    finally:
        client.close()
    return sent


KEY_NEWS_ANOMALIES = "news:anomalies:v1"


def refresh_news_flow_anomalies_once(rc: Any) -> int:
    """Detect fresh verified news without price confirmation ('already priced in') and merge into Redis."""
    from tinvest_signal_engine.domain.news_flow_anomaly import (
        detect_priced_in_news,
    )

    prices = _load_json_dict(rc, KEY_MOEX_PRICES)
    if not prices:
        return 0
    clusters = RedisNewsHubStore(rc).recent_clusters(limit=60, min_impact=50, max_age_hours=2.0)
    priced_in = detect_priced_in_news(clusters, prices)
    if not priced_in:
        return 0

    existing_silent: list[dict[str, object]] = []
    try:
        raw = rc.get(KEY_NEWS_ANOMALIES)
        if raw:
            txt = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            loaded = json.loads(txt)
            if isinstance(loaded, list):
                from tinvest_signal_engine.domain.chart_models import (
                    is_neo_or_crypto_instrument,
                )

                existing_silent = [
                    x
                    for x in loaded
                    if isinstance(x, dict)
                    and x.get("kind") == "SILENT_MOVE"
                    and not is_neo_or_crypto_instrument(str(x.get("ticker") or ""))
                ][:20]
    except Exception:
        existing_silent = []

    merged = existing_silent + [a.to_dict() for a in priced_in[:20]]
    try:
        rc.set(KEY_NEWS_ANOMALIES, json.dumps(merged[:40], ensure_ascii=False), ex=43_200)
    except Exception as exc:
        logger.debug("Failed saving news anomalies: %s", exc)
    return len(priced_in)


KEY_CARRY_ANOMALIES = "carry:anomalies:v1"


def refresh_carry_anomalies_once(rc: Any) -> int:
    """Scan perpetual basis & FORTS calendar spreads and cache dislocations in Redis."""
    from tinvest_signal_engine.domain.carry_anomaly_radar import (
        detect_carry_anomalies,
    )

    prices = _load_json_dict(rc, KEY_MOEX_PRICES)
    if not prices:
        return 0
    today_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    anomalies = detect_carry_anomalies(prices, today_msk=today_msk)
    try:
        rc.set(
            KEY_CARRY_ANOMALIES,
            json.dumps([a.to_dict() for a in anomalies], ensure_ascii=False),
            ex=900,
        )
    except Exception as exc:
        logger.debug("Failed saving carry anomalies: %s", exc)
    return len(anomalies)

