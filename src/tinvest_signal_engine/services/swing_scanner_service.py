"""Multi-horizon SWING scanner across all tracked assets with strict dedicated Telegram topic routing."""

from __future__ import annotations

import contextlib
import html
import logging
import os
import ssl
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx

from tinvest_signal_engine.adapters.clickhouse_swing_store import ClickHouseSwingStore
from tinvest_signal_engine.adapters.redis_signal_lifecycle import (
    RedisSignalLifecycleStore,
)
from tinvest_signal_engine.adapters.redis_swing_store import RedisSwingStore
from tinvest_signal_engine.adapters.tinvest_shortable import (
    ensure_tinvest_shortable_snapshot,
)
from tinvest_signal_engine.domain.short_availability import (
    ShortabilitySnapshot,
    is_directional_short_signal,
    is_short_allowed_for_instrument,
)
from tinvest_signal_engine.domain.indicators.quant_channels import (
    detect_quant_channel_candidates,
)
from tinvest_signal_engine.domain.indicators.swing_patterns import (
    DailyBar,
    detect_swing_daily_fvg_mss,
    detect_swing_double_top_bottom,
    detect_swing_failed_break_box,
    detect_swing_nr7_mother_expansion,
    detect_swing_positioning_crowding_reversal,
    detect_swing_relative_value_parity,
    detect_swing_rs_benchmark_breakout,
    detect_swing_triangle_breakout,
    detect_swing_vcp_breakout,
    detect_swing_volatility_squeeze_breakout,
    detect_swing_wyckoff_spring_upthrust,
)
from tinvest_signal_engine.domain.signal_horizon import (
    ActiveSwingState,
    SwingCandidate,
    canonical_swing_root,
    decide_swing_position_action,
    format_swing_reversal_close_html,
    format_swing_signal_html,
    resolve_swing_win_rate_pct,
)
from tinvest_signal_engine.domain.signal_lifecycle import SignalFollowupRecord
from tinvest_signal_engine.domain.swing_lifecycle import (
    build_swing_outcome_from_state,
    evaluate_active_swing,
    format_swing_stats_block_html,
)
from tinvest_signal_engine.services.shadow_evaluator import KEY_MOEX_PRICES

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

# Relative-value pairs checked at 1D horizon (target, benchmark, label)
SWING_PAIR_BENCHMARKS: tuple[tuple[str, str, str], ...] = (
    ("SBERP", "SBER", "SBERP/SBER"),
    ("TATNP", "TATN", "TATNP/TATN"),
    ("SNGSP", "SNGS", "SNGSP/SNGS"),
    ("MTLRP", "MTLR", "MTLRP/MTLR"),
    ("PLZL", "GLH7", "PLZL/GL"),
    ("SELG", "GLH7", "SELG/GL"),
    ("LKOH", "BMF7", "LKOH/Brent"),
    ("ROSN", "BMF7", "ROSN/Brent"),
    ("TATN", "BMF7", "TATN/Brent"),
    ("NVTK", "NGF7", "NVTK/NG"),
)

# Strictly calibrated to the 7 strategies proven profitable AND walk-forward stable (H1>0, H2>0)
# on the real 2-year causal backtest (2024-12-22..2026-12-22, 78 MOEX/FORTS/OKX assets + 500d IMOEX,
# fee=12 bps + carry=5.5 bps/day, holding=5d, zero look-ahead). Zero EMA strategies.
DEFAULT_APPROVED_SWING_STRATEGIES: frozenset[str] = frozenset(
    {
        "swing_vcp_breakout_short",
        "swing_volatility_squeeze_breakout_short",
        "swing_vp_poc_rejection_short",
        "swing_rs_laggard_breakdown_short",
        "swing_nr7_mother_expansion_short",
        "swing_tic_step_momentum_short",
        "swing_failed_breakout_short",
    }
)

# Per-class allowlist strictly calibrated to APPROVED + WF_STABLE (H1>0, H2>0) inside each class.
DEFAULT_APPROVED_SWING_BY_CLASS: dict[str, frozenset[str]] = {
    "TQBR": frozenset(
        {
            "swing_vcp_breakout_short",
            "swing_vp_poc_rejection_short",
            "swing_volatility_squeeze_breakout_short",
            "swing_tic_step_momentum_short",
            "swing_rs_laggard_breakdown_short",
        }
    ),
    "SPBFUT": frozenset(
        {
            "swing_triangle_breakdown_short",
            "swing_nr7_mother_expansion_long",
            "swing_lorentzian_channel_short",
            "swing_avwap_pinch_breakout_short",
            "swing_tic_step_momentum_short",
            "swing_daily_fvg_mss_short",
        }
    ),
    "SPBDMFUT": frozenset(
        {
            "swing_tic_step_momentum_long",
            "swing_lorentzian_channel_short",
        }
    ),
}


def is_swing_strategy_approved(
    signal_type: str,
    instrument_id: str,
    *,
    approved_strategies: frozenset[str] | None = None,
    approved_by_class: Mapping[str, frozenset[str]] = DEFAULT_APPROVED_SWING_BY_CLASS,
) -> bool:
    """Return True when ``signal_type`` is approved for ``instrument_id``'s asset class."""
    if approved_strategies is not None:
        return signal_type in approved_strategies
    class_code = instrument_id.split("_", maxsplit=1)[1].upper() if "_" in instrument_id else ""
    if class_code in approved_by_class:
        return signal_type in approved_by_class[class_code]
    return signal_type in DEFAULT_APPROVED_SWING_STRATEGIES


_DEFAULT_SWING_THREAD_SECRET_FILE = Path(
    "/var/lib/investment-signals-pro/signalctl/runtime-secrets/delivery-worker/swing-telegram-message-thread-id"
)


def _resolve_swing_telegram_target(
    *,
    thread_secret_file: Path = _DEFAULT_SWING_THREAD_SECRET_FILE,
) -> tuple[str | None, str | None, int | None]:
    """Resolve dedicated SWING topic target; NEVER falls back to TELEGRAM_MESSAGE_THREAD_ID."""
    from tinvest_signal_engine.config import load_secret

    def _get(name: str) -> str | None:
        val = (os.getenv(name) or load_secret(name, service_name="delivery_worker") or "").strip()
        return val or None

    thread_raw = _get("SWING_TELEGRAM_MESSAGE_THREAD_ID")
    if not thread_raw and os.getenv("SWING_TELEGRAM_MESSAGE_THREAD_ID") is None:
        try:
            if thread_secret_file.is_file():
                thread_raw = thread_secret_file.read_text(encoding="utf-8").strip() or None
        except OSError as exc:
            logger.debug("Swing thread secret file unreadable: %s", exc)
    if not thread_raw:
        return None, None, None
    try:
        thread_id = int(thread_raw)
    except ValueError:
        return None, None, None
    token = _get("SWING_TELEGRAM_BOT_TOKEN") or _get("TELEGRAM_BOT_TOKEN")
    chat_id = _get("SWING_TELEGRAM_CHAT_ID") or _get("TELEGRAM_CHAT_ID")
    return token, chat_id, thread_id


def select_swing_universe(moex_prices: Mapping[str, Mapping[str, Any]]) -> list[tuple[str, str, str]]:
    """Select active instruments across TQBR, front SPBFUT contract per root, and SPBDMFUT."""
    stocks: list[tuple[str, str, str]] = []
    perps: list[tuple[str, str, str]] = []
    forts_by_root: dict[str, list[tuple[str, str, float]]] = {}

    for inst_id, rec in sorted(moex_prices.items()):
        if "_" not in inst_id:
            continue
        ticker, class_code = inst_id.split("_", maxsplit=1)
        if class_code == "TQBR":
            stocks.append((ticker, inst_id, class_code))
        elif class_code == "SPBDMFUT":
            perps.append((ticker, inst_id, class_code))
        elif class_code == "SPBFUT":
            root = canonical_swing_root(ticker)
            vol = float(
                (rec or {}).get("volume")
                or (rec or {}).get("turnover_rub")
                or (rec or {}).get("ticks_60m")
                or (rec or {}).get("ticks_5m")
                or 0.0
            )
            forts_by_root.setdefault(root, []).append((ticker, inst_id, vol))

    forts: list[tuple[str, str, str]] = []
    for candidates in forts_by_root.values():
        candidates.sort(key=lambda row: (row[2], row[0]), reverse=True)
        # Prefer highest-turnover contract; if all 0, pick earliest lexicographically
        if all(row[2] <= 0 for row in candidates):
            candidates.sort(key=lambda row: row[0])
        best_ticker, best_iid, _ = candidates[0]
        forts.append((best_ticker, best_iid, "SPBFUT"))

    return [*stocks, *forts, *perps]


def fetch_moex_iss_daily_bars(
    ticker: str,
    class_code: str,
    *,
    days: int = 120,
    client: httpx.Client | None = None,
) -> tuple[DailyBar, ...]:
    """Fetch 1D OHLCV candles from MOEX ISS for TQBR equities or SPBFUT futures."""
    if class_code == "TQBR":
        url = (
            f"https://iss.moex.com/iss/engines/stock/markets/shares/boards/TQBR/"
            f"securities/{ticker}/candles.json"
        )
    elif class_code == "SPBFUT":
        url = (
            f"https://iss.moex.com/iss/engines/futures/markets/forts/boards/RFUD/"
            f"securities/{ticker}/candles.json"
        )
    elif class_code == "SNDX":
        url = (
            f"https://iss.moex.com/iss/engines/stock/markets/index/boards/SNDX/"
            f"securities/{ticker}/candles.json"
        )
    else:
        return ()

    from_date = (datetime.now(tz=UTC) - timedelta(days=days)).strftime("%Y-%m-%d")
    owns_client = client is None
    http = client or httpx.Client(timeout=8.0, trust_env=False, verify=ssl.create_default_context())
    try:
        out: list[DailyBar] = []
        seen_begins: set[str] = set()
        start = 0
        for _ in range(10):
            params = {
                "interval": "24",
                "from": from_date,
                "start": str(start),
                "iss.meta": "off",
            }
            resp = http.get(url, params=params)
            if resp.status_code != 200:
                break
            payload = resp.json()
            candles = payload.get("candles") or {}
            cols = candles.get("columns") or []
            rows = candles.get("data") or []
            if not cols or not rows:
                break
            idx = {str(c): i for i, c in enumerate(cols)}
            added = 0
            for row in rows:
                begin_raw = str(row[idx["begin"]] or "").strip()
                if not begin_raw or begin_raw in seen_begins:
                    continue
                seen_begins.add(begin_raw)
                dt = datetime.fromisoformat(begin_raw.replace(" ", "T")).replace(tzinfo=UTC)
                out.append(
                    DailyBar(
                        ts=dt,
                        open=float(row[idx["open"]]),
                        high=float(row[idx["high"]]),
                        low=float(row[idx["low"]]),
                        close=float(row[idx["close"]]),
                        volume=float(row[idx["volume"]] or 0.0),
                    )
                )
                added += 1
            if len(rows) < 500 or added == 0:
                break
            start += len(rows)
        out.sort(key=lambda b: b.ts)
    except Exception as exc:
        logger.debug("MOEX ISS 1D fetch failed for %s (%s): %s", ticker, class_code, type(exc).__name__)
        return ()
    else:
        return tuple(out)
    finally:
        if owns_client:
            with contextlib.suppress(Exception):
                http.close()


def fetch_clickhouse_daily_bars(
    instrument_id: str,
    *,
    days: int = 120,
    timeout_seconds: float = 8.0,
) -> tuple[DailyBar, ...]:
    """Roll up 1m candles from ClickHouse scientific_candles_1m into daily OHLCV bars."""
    from tinvest_signal_engine.config import load_secret

    ch_url = (os.getenv("CLICKHOUSE_HTTP_URL") or "http://clickhouse:8123").strip()
    ch_user = (os.getenv("CLICKHOUSE_USER") or "investment_signals").strip()
    ch_db = (os.getenv("CLICKHOUSE_DATABASE") or "signal_engine").strip()
    ch_pw = os.getenv("CLICKHOUSE_PASSWORD") or load_secret("CLICKHOUSE_PASSWORD", service_name="delivery_worker") or ""
    if not ch_pw:
        return ()

    safe_iid = instrument_id.replace("'", "")
    query = (
        f"SELECT trading_day, "
        f"argMin(open_price, candle_at), max(high_price), min(low_price), "
        f"argMax(close_price, candle_at), sum(volume) "
        f"FROM {ch_db}.scientific_candles_1m "
        f"WHERE instrument_id = '{safe_iid}' AND trading_day >= today() - {int(days)} "
        f"GROUP BY trading_day ORDER BY trading_day ASC FORMAT TabSeparated"
    )
    try:
        resp = httpx.get(
            ch_url,
            params={"query": query},
            headers={"X-ClickHouse-User": ch_user, "X-ClickHouse-Key": ch_pw},
            timeout=timeout_seconds,
            trust_env=False,
        )
        if resp.status_code != 200 or not resp.text.strip():
            return ()
        out: list[DailyBar] = []
        for line in resp.text.strip().splitlines():
            parts = line.split("\t")
            if len(parts) != 6:
                continue
            dt = datetime.fromisoformat(parts[0]).replace(tzinfo=UTC)
            out.append(
                DailyBar(
                    ts=dt,
                    open=float(parts[1]),
                    high=float(parts[2]),
                    low=float(parts[3]),
                    close=float(parts[4]),
                    volume=float(parts[5]),
                )
            )
    except Exception as exc:
        logger.debug("ClickHouse 1D rollup failed for %s: %s", instrument_id, type(exc).__name__)
        return ()
    else:
        return tuple(out)


_OKX_PERP_INSTRUMENT_MAP: dict[str, str] = {
    # 5 crypto perpetuals (24/7)
    "BTCUSDF": "BTC-USDT-SWAP",
    "BTCUSDPERPA": "BTC-USDT-SWAP",
    "ETHUSDF": "ETH-USDT-SWAP",
    "ETHUSDPERPA": "ETH-USDT-SWAP",
    "SOLUSDF": "SOL-USDT-SWAP",
    "SOLUSDPERPA": "SOL-USDT-SWAP",
    "XRPUSDPERPA": "XRP-USDT-SWAP",
    "TRXUSDPERPA": "TRX-USDT-SWAP",
    # 14 US equity perpetuals (SPBDMFUT; OKX lists 222-300 daily bars)
    "AAPLPERPA": "AAPL-USDT-SWAP",
    "AMDPERPA": "AMD-USDT-SWAP",
    "AMZNPERPA": "AMZN-USDT-SWAP",
    "ANTPERPA": "ANTHROPIC-USDT-SWAP",
    "COINPERPA": "COIN-USDT-SWAP",
    "GOOGLPERPA": "GOOGL-USDT-SWAP",
    "HOODPERPA": "HOOD-USDT-SWAP",
    "INTCPERPA": "INTC-USDT-SWAP",
    "MSTRPERPA": "MSTR-USDT-SWAP",
    "MUPERPA": "MU-USDT-SWAP",
    "NBISPERPA": "NBIS-USDT-SWAP",
    "NFLXPERPA": "NFLX-USDT-SWAP",
    "NVDAPERPA": "NVDA-USDT-SWAP",
    "TSLAPERPA": "TSLA-USDT-SWAP",
}


def fetch_okx_daily_bars(ticker: str, *, limit: int = 120) -> tuple[DailyBar, ...]:
    """Fallback OKX daily klines (1Dutc) for crypto and US equity SPBDMFUT perpetuals."""
    okx_id = _OKX_PERP_INSTRUMENT_MAP.get(ticker.upper())
    if not okx_id:
        return ()
    target = max(1, int(limit))
    proxy = (os.getenv("HTTPS_PROXY") or os.getenv("GEMINI_HTTPS_PROXY") or "").strip()
    try:
        out: list[DailyBar] = []
        seen_ts: set[str] = set()
        after: str | None = None
        with httpx.Client(
            timeout=8.0,
            proxy=proxy or None,
            trust_env=False,
        ) as http:
            for page in range(6):
                endpoint = (
                    "https://www.okx.com/api/v5/market/candles"
                    if page == 0
                    else "https://www.okx.com/api/v5/market/history-candles"
                )
                page_limit = min(300, target) if page == 0 else min(100, target - len(out))
                if page_limit <= 0:
                    break
                params: dict[str, str] = {
                    "instId": okx_id,
                    "bar": "1Dutc",
                    "limit": str(page_limit),
                }
                if after is not None:
                    params["after"] = after
                resp = http.get(endpoint, params=params)
                if resp.status_code != 200:
                    break
                rows = (resp.json() or {}).get("data") or []
                if not rows:
                    break
                for row in rows:
                    if not isinstance(row, list) or len(row) < 6:
                        continue
                    ts_key = str(row[0])
                    if ts_key in seen_ts:
                        continue
                    seen_ts.add(ts_key)
                    dt = datetime.fromtimestamp(int(row[0]) / 1000.0, tz=UTC)
                    out.append(
                        DailyBar(
                            ts=dt,
                            open=float(row[1]),
                            high=float(row[2]),
                            low=float(row[3]),
                            close=float(row[4]),
                            volume=float(row[5]),
                        )
                    )
                if len(out) >= target or len(rows) < page_limit:
                    break
                after = str(rows[-1][0])
        out.sort(key=lambda b: b.ts)
    except Exception as exc:
        logger.debug("OKX 1D fallback failed for %s: %s", ticker, type(exc).__name__)
        return ()
    else:
        return tuple(out)


def _load_daily_bars_map(
    store: RedisSwingStore,
    universe: Sequence[tuple[str, str, str]],
    *,
    days: int = 120,
    max_workers: int = 6,
) -> dict[str, tuple[DailyBar, ...]]:
    bars_map: dict[str, tuple[DailyBar, ...]] = {}
    missing: list[tuple[str, str, str]] = []
    for ticker, iid, cls in universe:
        cached = store.load_cached_bars(iid)
        if cached and len(cached) >= 20:
            bars_map[ticker] = cached
        else:
            missing.append((ticker, iid, cls))

    if not missing:
        return bars_map

    def _fetch_one(item: tuple[str, str, str]) -> tuple[str, str, tuple[DailyBar, ...]]:
        tkr, iid, cls = item
        if cls in {"TQBR", "SPBFUT"}:
            return tkr, iid, fetch_moex_iss_daily_bars(tkr, cls, days=days)
        ch_bars = fetch_clickhouse_daily_bars(iid, days=days)
        if len(ch_bars) >= 25:
            return tkr, iid, ch_bars
        okx_bars = fetch_okx_daily_bars(tkr, limit=days)
        return tkr, iid, (okx_bars if len(okx_bars) > len(ch_bars) else ch_bars)

    with ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(missing)))) as pool:
        for tkr, iid, bars in pool.map(_fetch_one, missing):
            if bars:
                bars_map[tkr] = bars
                store.save_cached_bars(iid, bars)
    return bars_map


def _load_positioning_map(rc: Any) -> dict[str, tuple[float, int]]:
    """Read optional FORTS/ruble retail long% and juridical net sign from Redis (fail-open)."""
    import json

    out: dict[str, tuple[float, int]] = {}
    try:
        raw = rc.get("forts:positioning:latest") or rc.get("ruble:positioning:latest")
        if not raw:
            return out
        data = json.loads(raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw))
        if isinstance(data, dict):
            for k, v in data.items():
                if not isinstance(v, dict):
                    continue
                rl = v.get("retail_long_pct") or v.get("fiz_long_pct")
                jn = v.get("juridical_net") or v.get("yur_net") or 0
                if rl is not None:
                    sign = 1 if float(jn) > 0 else (-1 if float(jn) < 0 else 0)
                    out[str(k).upper()] = (float(rl), sign)
    except Exception as exc:
        logger.debug("Positioning map unavailable for swing scan: %s", type(exc).__name__)
    return out


def _load_or_refresh_swing_winrates(rc: Any) -> dict[str, Any]:
    """Load cached SWING win-rate map from Redis, refreshing if missing or stale (>30m)."""
    import json
    import time

    from tinvest_signal_engine.services.swing_lab_service import (
        KEY_SWING_WINRATE_STATS,
        refresh_swing_winrate_stats,
    )

    data: dict[str, Any] = {}
    if rc is not None:
        try:
            raw = rc.get(KEY_SWING_WINRATE_STATS)
            if raw:
                text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                parsed = json.loads(text)
                if isinstance(parsed, dict):
                    data = parsed
        except Exception as exc:
            logger.debug("Swing win-rate Redis read failed: %s", exc)

    updated_at = float(data.get("_updated_at") or 0.0) if isinstance(data, dict) else 0.0
    if not data or (time.time() - updated_at) > 1800.0:
        try:
            fresh = refresh_swing_winrate_stats(rc=rc)
            if fresh:
                return fresh
        except Exception as exc:
            logger.debug("Swing win-rate lazy refresh skipped: %s", exc)
    return data


KEY_SWING_EVENT_GATE_LOG = "swing:event_gate:log:v1"


def _resolve_swing_event_gate_config(
    explicit_enabled: bool | None = None,
) -> tuple[bool, bool]:
    """Return ``(gate_enabled, fail_closed)`` for the SWING world-event catalyst gate."""
    if explicit_enabled is not None:
        gate_enabled = bool(explicit_enabled)
    else:
        gate_enabled = (
            os.getenv("SWING_EVENT_CATALYST_GATE_ENABLED", "true").strip().lower()
            in {"1", "true", "yes"}
        )
    fail_closed = (
        os.getenv("SWING_EVENT_CATALYST_GATE_FAIL_CLOSED", "true").strip().lower()
        in {"1", "true", "yes"}
    )
    return gate_enabled, fail_closed


def _evaluate_swing_event_gate_and_enrich(
    cand: SwingCandidate,
    *,
    positioning_note_ru: str = "",
    gate_enabled: bool = True,
    fail_closed: bool = True,
    rc: Any | None = None,
) -> tuple[bool, dict[str, Any], Any]:
    """Query live internet/macro LLM enrichment and apply the SWING event-catalyst gate."""
    import json as _json

    from tinvest_signal_engine.domain.signal_llm import (
        evaluate_swing_event_catalyst_gate,
    )

    swing_llm: dict[str, Any] = {}
    if gate_enabled:
        try:
            from tinvest_signal_engine.adapters.signal_llm_factory import (
                get_global_llm_service,
            )

            llm_svc = get_global_llm_service()
            if llm_svc is not None:
                swing_llm = (
                    llm_svc.enrich_swing_candidate(
                        cand, positioning_note_ru=positioning_note_ru
                    )
                    or {}
                )
        except Exception as exc:
            logger.warning("Swing event-catalyst LLM check failed for %s: %s", cand.ticker, exc)
            swing_llm = {}

    decision = evaluate_swing_event_catalyst_gate(
        swing_llm,
        gate_enabled=gate_enabled,
        fail_closed=fail_closed,
    )
    if rc is not None and gate_enabled:
        try:
            rec = _json.dumps(
                {
                    "at": datetime.now(tz=UTC).isoformat(),
                    "ticker": cand.ticker,
                    "signal_type": cand.signal_type,
                    "direction": cand.direction,
                    "allow": decision.allow_delivery,
                    "reason_code": decision.reason_code,
                    "alignment": decision.alignment,
                    "reason_ru": decision.reason_ru[:240],
                },
                ensure_ascii=False,
            )
            rc.lpush(KEY_SWING_EVENT_GATE_LOG, rec)
            rc.ltrim(KEY_SWING_EVENT_GATE_LOG, 0, 99)
            if hasattr(rc, "expire"):
                rc.expire(KEY_SWING_EVENT_GATE_LOG, 7 * 86_400)
        except Exception as exc:
            logger.debug("Swing event-gate audit log skipped: %s", exc)
    return decision.allow_delivery, swing_llm, decision


def _send_swing_alert(
    cand: SwingCandidate,
    *,
    token: str,
    chat_id: str,
    thread_id: int,
    attach_feedback_buttons: bool | None = None,
    positioning_note_ru: str = "",
    external_context_ru: str = "",
    win_rate_pct: float | None = None,
    precomputed_llm: Mapping[str, Any] | None = None,
) -> int | None:
    from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client
    from tinvest_signal_engine.config import is_signal_feedback_buttons_enabled
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_signal_action_keyboard,
    )
    from tinvest_signal_engine.terminal_links import (
        t_invest_instrument_url,
        t_invest_terminal_open_chart_url,
        t_invest_web_terminal_url,
    )

    class_code = cand.instrument_id.split("_", maxsplit=1)[1] if "_" in cand.instrument_id else "TQBR"
    term_url = t_invest_terminal_open_chart_url(ticker=cand.ticker, class_code=class_code)
    inv_url = t_invest_instrument_url(ticker=cand.ticker, class_code=class_code)
    swing_llm: dict[str, Any] = dict(precomputed_llm) if precomputed_llm is not None else {}
    if precomputed_llm is None:
        try:
            from tinvest_signal_engine.adapters.signal_llm_factory import (
                get_global_llm_service,
            )

            llm_svc = get_global_llm_service()
            if llm_svc is not None:
                swing_llm = llm_svc.enrich_swing_candidate(
                    cand, positioning_note_ru=positioning_note_ru
                )
        except Exception as exc:
            logger.debug("Swing LLM enrichment skipped for %s: %s", cand.ticker, exc)

    eff_wr = win_rate_pct
    if eff_wr is None:
        try:
            from tinvest_signal_engine.services.market_pulse import build_redis_client

            wr_map = _load_or_refresh_swing_winrates(build_redis_client())
            eff_wr = resolve_swing_win_rate_pct(
                wr_map,
                signal_type=cand.signal_type,
                instrument_id=cand.instrument_id,
            )
        except Exception as exc:
            logger.debug("Swing win-rate lookup skipped for %s: %s", cand.ticker, exc)

    payload: dict[str, Any] = {
        "chat_id": chat_id,
        "message_thread_id": thread_id,
        "text": format_swing_signal_html(
            cand,
            ticker_terminal_url=term_url,
            instrument_page_url=inv_url,
            web_terminal_url=t_invest_web_terminal_url(),
            positioning_note_ru=positioning_note_ru,
            external_context_ru=external_context_ru,
            idea_summary_ru=swing_llm.get("idea_summary_ru", ""),
            reasons_html=swing_llm.get("reasons_html", ""),
            risk_summary_ru=swing_llm.get("risk_summary_ru", ""),
            win_rate_pct=eff_wr,
        ),
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    use_feedback = (
        is_signal_feedback_buttons_enabled()
        if attach_feedback_buttons is None
        else bool(attach_feedback_buttons)
    )
    if class_code.upper() not in {"TQOB", "TQCB", "TQOD", "TQIR"}:
        kb = build_signal_action_keyboard(
            cand.ticker,
            cand.direction,
            include_debrief=True,
            include_feedback=use_feedback,
        )
        if kb is not None:
            payload["reply_markup"] = kb
    client = telegram_http_client()
    try:
        resp = client.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json=payload,
        )
        if resp.status_code == 200:
            result = (resp.json() or {}).get("result") or {}
            mid = result.get("message_id")
            msg_int = int(mid) if mid is not None else None
            from tinvest_signal_engine.adapters.redis_audience_analytics import (
                track_published_topic_post,
            )

            track_published_topic_post(
                thread_id=thread_id,
                category="swing_signal",
                label=f"{cand.ticker} · {cand.signal_type}",
                ticker=cand.ticker,
                message_id=msg_int,
            )
            return msg_int
        logger.warning("Swing alert Telegram HTTP %s for %s", resp.status_code, cand.ticker)
    except Exception as exc:
        logger.warning("Swing alert Telegram send failed for %s: %s", cand.ticker, exc)
        return None
    else:
        return None
    finally:
        client.close()


def _send_swing_close_reply(
    text_html: str,
    *,
    token: str,
    chat_id: str,
    thread_id: int,
    reply_to_message_id: int,
) -> None:
    from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client

    payload: dict[str, Any] = {
        "chat_id": chat_id,
        "message_thread_id": thread_id,
        "reply_to_message_id": reply_to_message_id,
        "allow_sending_without_reply": True,
        "text": text_html,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    client = telegram_http_client()
    try:
        resp = client.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json=payload,
        )
        if resp.status_code != 200:
            logger.warning("Swing reversal close reply HTTP %s", resp.status_code)
    except Exception as exc:
        logger.warning("Swing reversal close reply failed: %s", exc)
    finally:
        client.close()


def _extract_live_price(prices: Mapping[str, Mapping[str, Any]], ticker: str) -> float:
    """Return live price matching strictly by exact ticker (never cross-expiration root fallback)."""
    target_t = (ticker or "").upper().split("_", maxsplit=1)[0].strip()
    if not target_t:
        return 0.0
    for iid, rec in prices.items():
        if not isinstance(rec, Mapping):
            continue
        t_part = iid.split("_", maxsplit=1)[0].upper().strip()
        if t_part == target_t or iid.upper().strip() == target_t:
            for key in ("last", "price", "close", "last_price"):
                raw = rec.get(key)
                if raw is None:
                    continue
                try:
                    val = float(raw)
                except (TypeError, ValueError):
                    continue
                if val > 0.0:
                    return val
    return 0.0


def advance_swing_lifecycles_once(
    rc: Any,
    *,
    prices: Mapping[str, Mapping[str, Any]] | None = None,
    send_replies: bool = True,
    ch_store: ClickHouseSwingStore | None = None,
    now: datetime | None = None,
) -> int:
    """Advance active SWING setups: emit TP1/TP2/trailing/breakeven/stop/7d replies and persist outcomes."""
    from dataclasses import replace as _dc_replace

    from tinvest_signal_engine.services.shadow_evaluator import _load_json_dict

    if rc is None:
        return 0
    store = RedisSwingStore(rc)
    active_list = store.list_active_swings()
    if not active_list:
        return 0
    price_map = prices if prices is not None else _load_json_dict(rc, KEY_MOEX_PRICES)
    if not price_map:
        return 0
    ref_now = now or datetime.now(tz=UTC)
    lstore = RedisSignalLifecycleStore(rc)
    token, chat_id, thread_id = _resolve_swing_telegram_target()
    ch = ch_store if ch_store is not None else ClickHouseSwingStore()
    emitted = 0

    for active in active_list:
        live_px = _extract_live_price(price_map, active.ticker)
        if live_px <= 0.0:
            continue
        updated, event = evaluate_active_swing(active, current_price=live_px, now=ref_now)
        if event is None:
            if (
                abs(updated.mfe_pct - active.mfe_pct) >= 0.05
                or abs(updated.mae_pct - active.mae_pct) >= 0.05
                or updated.trailing_stop_price != active.trailing_stop_price
                or (active.peak_price <= 0.0 and updated.peak_price > 0.0)
            ):
                store.save_active_swing(updated)
            continue

        if (
            send_replies
            and event.reply_html
            and active.message_id is not None
            and token
            and chat_id
            and thread_id is not None
        ):
            _send_swing_close_reply(
                event.reply_html,
                token=token,
                chat_id=chat_id,
                thread_id=thread_id,
                reply_to_message_id=active.message_id,
            )

        if chat_id and active.message_id is not None:
            rec = lstore.load_followup_by_message(chat_id, active.message_id)
            if rec is not None:
                upd_rec = _dc_replace(
                    rec,
                    post_status=event.followup_status,
                    last_price=event.current_price,
                    mfe_bps=max(float(getattr(rec, "mfe_bps", 0.0) or 0.0), event.mfe_pct * 100.0),
                    mae_bps=min(float(getattr(rec, "mae_bps", 0.0) or 0.0), event.mae_pct * 100.0),
                    updated_at=ref_now,
                )
                lstore.save_followup(upd_rec)
                if event.is_terminal:
                    lstore.remove_followup_from_index(chat_id, active.message_id)

        try:
            outcome = build_swing_outcome_from_state(
                event.state,
                status=event.kind,
                now=ref_now,
                exit_price=event.current_price if event.is_terminal else 0.0,
                realized_return_pct=event.return_pct if event.is_terminal else 0.0,
                holding_hours=event.holding_hours,
            )
            ch.upsert_outcome(outcome)
        except Exception as exc:
            logger.debug("ClickHouse swing outcome upsert skipped for %s: %s", active.ticker, exc)

        if event.is_terminal:
            store.delete_active_swing(active.ticker)
        else:
            store.save_active_swing(event.state)
        emitted += 1
    return emitted


def _reconcile_active_swings(
    store: RedisSwingStore,
    lstore: RedisSignalLifecycleStore,
    prices: Mapping[str, Mapping[str, Any]],
    *,
    chat_id: str | None,
    send_replies: bool = True,
    ch_store: ClickHouseSwingStore | None = None,
) -> int:
    """Reconcile active SWING positions via the full lifecycle state machine."""
    del lstore, chat_id
    return advance_swing_lifecycles_once(
        store._client,
        prices=prices,
        send_replies=send_replies,
        ch_store=ch_store,
    )


def run_swing_scan_once(
    *,
    rc: Any | None = None,
    send: bool = False,
    weekend_crypto_only: bool = False,
    min_confluence: int | None = None,
    max_per_day: int | None = None,
    approved_strategies: frozenset[str] | None = None,
    approved_by_class: Mapping[str, frozenset[str]] = DEFAULT_APPROVED_SWING_BY_CLASS,
    shortability_snapshot: ShortabilitySnapshot | None = None,
    event_catalyst_gate: bool | None = None,
) -> dict[str, object]:
    """Scan all tracked assets on 1D horizon, update Shadow/ActiveSwingState, and send to dedicated SWING topic."""
    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        detect_swing_lab_candidates,
    )
    from tinvest_signal_engine.services.market_pulse import build_redis_client
    from tinvest_signal_engine.services.shadow_evaluator import _load_json_dict
    from tinvest_signal_engine.services.swing_lab_service import (
        resolve_effective_swing_approval,
    )

    redis_client = rc if rc is not None else build_redis_client()
    if redis_client is None:
        return {"scanned": 0, "candidates": 0, "sent": 0, "topic_configured": False}

    effective_approved_by_class = approved_by_class
    if approved_strategies is None and approved_by_class is DEFAULT_APPROVED_SWING_BY_CLASS:
        dynamic_approval = resolve_effective_swing_approval(redis_client)
        if dynamic_approval is not None:
            effective_approved_by_class = dynamic_approval

    prices = _load_json_dict(redis_client, KEY_MOEX_PRICES)
    if not prices:
        return {"scanned": 0, "candidates": 0, "sent": 0, "topic_configured": False}

    universe = select_swing_universe(prices)
    if weekend_crypto_only:
        universe = [u for u in universe if u[2] == "SPBDMFUT" or u[0].startswith(("BTC", "ETH", "SOL", "XRP", "TRX"))]

    store = RedisSwingStore(redis_client)
    bars_map = _load_daily_bars_map(store, universe)
    imoex_bars = store.load_cached_bars("IMOEX_SNDX")
    if not imoex_bars or len(imoex_bars) < 22:
        imoex_bars = fetch_moex_iss_daily_bars("IMOEX", "SNDX", days=120)
        if imoex_bars:
            store.save_cached_bars("IMOEX_SNDX", imoex_bars)
    pos_map = _load_positioning_map(redis_client)
    forts_pos_snap = None
    pos_hist_map: dict[str, tuple[tuple[str, int, float, int, int, int], ...]] = {}
    try:
        from tinvest_signal_engine.adapters.moex_forts_positioning import (
            ClickHouseFortsPositioningStore,
            RedisFortsPositioningStore,
        )

        forts_pos_snap = RedisFortsPositioningStore(redis_client).load()
        pos_hist_map = ClickHouseFortsPositioningStore().load_daily_history_with_jur_sides()
    except Exception as exc:
        logger.debug("FORTS positioning snapshot/history unavailable for swing scan: %s", type(exc).__name__)
    now = datetime.now(tz=UTC)
    iid_by_ticker = {t: iid for t, iid, _ in universe}
    class_code_by_ticker = {t: cc for t, _, cc in universe}
    eff_shortability = (
        shortability_snapshot
        if shortability_snapshot is not None
        else ensure_tinvest_shortable_snapshot(redis_client)
    )

    modern_detectors = (
        detect_swing_volatility_squeeze_breakout,
        detect_swing_vcp_breakout,
        detect_swing_wyckoff_spring_upthrust,
        detect_swing_double_top_bottom,
        detect_swing_triangle_breakout,
        detect_swing_daily_fvg_mss,
        detect_swing_failed_break_box,
        detect_swing_nr7_mother_expansion,
    )
    candidates: list[SwingCandidate] = []
    for ticker, bars in bars_map.items():
        if len(bars) < 25:
            continue
        iid = iid_by_ticker.get(ticker, ticker)
        for det in modern_detectors:
            c = det(ticker, iid, bars)
            if c is not None:
                candidates.append(c)
        pos_hist: tuple[tuple[str, int, float, int, int, int], ...] = ()
        if pos_hist_map:
            from tinvest_signal_engine.domain.moex_forts_positioning import (
                resolve_positioning_for_ticker,
            )

            f_item = resolve_positioning_for_ticker(forts_pos_snap, ticker)
            ck_key = f_item.canonical_key.upper() if f_item is not None else canonical_swing_root(ticker)
            pos_hist = pos_hist_map.get(ck_key) or pos_hist_map.get(ticker.upper()) or ()
        candidates.extend(
            detect_swing_lab_candidates(
                ticker,
                iid,
                bars,
                benchmark_bars=imoex_bars if imoex_bars and iid.endswith("_TQBR") else (),
                positioning_history=pos_hist,
            )
        )
        if len(bars) >= 36:
            candidates.extend(
                detect_quant_channel_candidates(
                    ticker,
                    iid,
                    bars,
                    flip_mult=2.86,
                    max_step_atr=-0.034,
                    band_mult=2.02,
                    hold_bars=0,
                )
            )
        if imoex_bars and len(imoex_bars) >= 22 and iid.endswith("_TQBR"):
            crs = detect_swing_rs_benchmark_breakout(ticker, iid, bars, imoex_bars)
            if crs is not None:
                candidates.append(crs)
        pos_info = pos_map.get(canonical_swing_root(ticker)) or pos_map.get(ticker)
        if pos_info is not None:
            cp = detect_swing_positioning_crowding_reversal(
                ticker,
                iid,
                bars,
                retail_long_pct=pos_info[0],
                juridical_net_sign=pos_info[1],
            )
            if cp is not None:
                candidates.append(cp)

    for target_t, bench_t, label in SWING_PAIR_BENCHMARKS:
        t_bars = bars_map.get(target_t)
        b_bars = bars_map.get(bench_t)
        if not t_bars or not b_bars:
            continue
        crv = detect_swing_relative_value_parity(
            target_t,
            iid_by_ticker.get(target_t, target_t),
            t_bars,
            b_bars,
            pair_label=label,
        )
        if crv is not None:
            candidates.append(crv)

    # Apply validated causal 60d juridical_net Z-score adjustment (+1 aligned / -1 opposed)
    if forts_pos_snap is not None and forts_pos_snap.stats_60d:
        from dataclasses import replace as _dc_replace_cand

        from tinvest_signal_engine.domain.moex_forts_positioning import (
            evaluate_swing_positioning_adjustment,
            resolve_positioning_zscores_for_ticker,
        )

        adjusted: list[SwingCandidate] = []
        for cand in candidates:
            z_sc = resolve_positioning_zscores_for_ticker(forts_pos_snap, cand.ticker)
            delta, _aligned, reason_ru = evaluate_swing_positioning_adjustment(z_sc, cand.direction)
            if delta != 0:
                new_score = max(0, min(5, cand.confluence_score + delta))
                new_reasons = (
                    (*cand.confluence_reasons_ru, reason_ru)
                    if reason_ru
                    else cand.confluence_reasons_ru
                )
                adjusted.append(
                    _dc_replace_cand(
                        cand,
                        confluence_score=new_score,
                        confluence_reasons_ru=new_reasons,
                    )
                )
            else:
                adjusted.append(cand)
        candidates = adjusted

    # Sort best setups first: highest confluence, then highest R:R
    candidates.sort(key=lambda c: (c.confluence_score, c.risk_reward, c.potential_pct), reverse=True)

    for cand in candidates:
        store.record_shadow_event(cand.to_dict())

    eff_min_conf = min_confluence if min_confluence is not None else int(os.getenv("SWING_MIN_CONFLUENCE") or "3")
    token, chat_id, thread_id = _resolve_swing_telegram_target()
    topic_configured = bool(token and chat_id and thread_id is not None)
    lstore = RedisSignalLifecycleStore(redis_client)
    ch_store = ClickHouseSwingStore()
    _reconcile_active_swings(
        store,
        lstore,
        prices,
        chat_id=chat_id,
        send_replies=send and topic_configured,
        ch_store=ch_store,
    )

    skipped_unshortable = 0
    raw_eligible: list[SwingCandidate] = []
    for c in candidates:
        if not is_swing_strategy_approved(
            c.signal_type,
            c.instrument_id,
            approved_strategies=approved_strategies,
            approved_by_class=effective_approved_by_class,
        ):
            continue
        if c.confluence_score < eff_min_conf:
            continue
        if store.is_on_cooldown(c.ticker, c.signal_type, now=now):
            continue
        if is_directional_short_signal(c.signal_type, direction=c.direction) and not (
            is_short_allowed_for_instrument(
                c.ticker,
                class_code_by_ticker.get(c.ticker),
                snapshot=eff_shortability,
                instrument_id=c.instrument_id,
            )
        ):
            skipped_unshortable += 1
            logger.info(
                "Skipping unshortable TQBR SWING SHORT candidate ticker=%s signal_type=%s",
                c.ticker,
                c.signal_type,
            )
            continue
        raw_eligible.append(c)

    # Deduplicate to at most one strongest candidate per canonical instrument root
    seen_roots: set[str] = set()
    eligible: list[SwingCandidate] = []
    for cand in raw_eligible:
        root = canonical_swing_root(cand.ticker) or cand.ticker.upper()
        if root in seen_roots:
            continue
        seen_roots.add(root)
        eligible.append(cand)

    if max_per_day is not None:
        eligible = eligible[: max(0, max_per_day)]

    sent = 0
    skipped_active = 0
    skipped_no_event_catalyst = 0
    reversed_count = 0
    gate_enabled, gate_fail_closed = _resolve_swing_event_gate_config(event_catalyst_gate)
    if send and not topic_configured:
        logger.info("SWING_TELEGRAM_MESSAGE_THREAD_ID not configured; swing signals stored in Shadow/Redis only")
    else:
        from dataclasses import replace as _dc_replace

        swing_winrates = _load_or_refresh_swing_winrates(redis_client)
        gv_quotes_swing: tuple[Any, ...] = ()
        comm_pos_swing: dict[str, Any] | None = None
        if redis_client is not None:
            try:
                from tinvest_signal_engine.adapters.redis_global_venues import (
                    RedisGlobalVenueStore,
                )

                gv_quotes_swing = RedisGlobalVenueStore(redis_client).load_quotes()
            except Exception as exc:
                logger.debug("Swing global venues load skipped: %s", exc)
            try:
                from tinvest_signal_engine.adapters.redis_commodity_positions import (
                    RedisCommodityPositionsStore,
                )

                comm_pos_swing = RedisCommodityPositionsStore(redis_client).load_payload()
            except Exception as exc:
                logger.debug("Swing commodity positions load skipped: %s", exc)
        for cand in eligible:
            active = store.get_active_swing(cand.ticker)
            action = decide_swing_position_action(active, cand)
            if action == "SKIP_ACTIVE":
                skipped_active += 1
                continue
            if not (send and topic_configured and token is not None and chat_id is not None and thread_id is not None):
                if action == "REVERSE":
                    reversed_count += 1
                continue

            pos_note = ""
            if forts_pos_snap is not None:
                from tinvest_signal_engine.domain.moex_forts_positioning import (
                    format_positioning_badge_ru,
                    resolve_positioning_for_ticker,
                    resolve_positioning_zscores_for_ticker,
                )

                f_pos = resolve_positioning_for_ticker(forts_pos_snap, cand.ticker)
                f_z = resolve_positioning_zscores_for_ticker(forts_pos_snap, cand.ticker)
                if f_pos is not None:
                    pos_note = format_positioning_badge_ru(
                        f_pos,
                        signal_direction=cand.direction,
                        requested_ticker=cand.ticker,
                        z_scores=f_z,
                    )
            ext_ctx_lines: list[str] = []
            if gv_quotes_swing:
                try:
                    from tinvest_signal_engine.domain.global_venues import (
                        format_external_venues_badge_ru,
                    )

                    gv_b = format_external_venues_badge_ru(
                        cand.ticker,
                        gv_quotes_swing,
                        local_price=cand.entry_mid,
                    )
                    if gv_b:
                        ext_ctx_lines.append(gv_b)
                except Exception as exc:
                    logger.debug("Swing external venues badge skipped: %s", exc)
            if comm_pos_swing is not None:
                try:
                    from tinvest_signal_engine.domain.commodity_positions import (
                        format_global_commodity_positioning_badge_ru,
                    )

                    gp_b = format_global_commodity_positioning_badge_ru(
                        cand.ticker,
                        comm_pos_swing,
                        signal_direction=cand.direction,
                    )
                    if gp_b:
                        ext_ctx_lines.append(gp_b)
                except Exception as exc:
                    logger.debug("Swing global positioning badge skipped: %s", exc)
            ext_ctx_ru = "\n".join(ext_ctx_lines)
            pre_llm: dict[str, Any] | None = None
            if gate_enabled:
                allowed, pre_llm, gate_dec = _evaluate_swing_event_gate_and_enrich(
                    cand,
                    positioning_note_ru=pos_note,
                    gate_enabled=gate_enabled,
                    fail_closed=gate_fail_closed,
                    rc=redis_client,
                )
                if not allowed:
                    skipped_no_event_catalyst += 1
                    logger.info(
                        "Swing event-catalyst gate blocked %s (%s): %s [%s]",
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
                positioning_note_ru=pos_note,
                external_context_ru=ext_ctx_ru,
                win_rate_pct=resolve_swing_win_rate_pct(
                    swing_winrates,
                    signal_type=cand.signal_type,
                    instrument_id=cand.instrument_id,
                ),
                precomputed_llm=pre_llm,
            )
            if msg_id is None:
                continue

            if action == "REVERSE" and active is not None:
                close_px = _extract_live_price(prices, active.ticker) or cand.entry_mid
                sign = 1.0 if active.direction == "long" else -1.0
                signed_ret_pct = (
                    ((close_px - active.entry_mid) / active.entry_mid) * 100.0 * sign
                    if active.entry_mid > 0
                    else 0.0
                )
                rev_state = _dc_replace(
                    active,
                    mfe_pct=max(float(active.mfe_pct), signed_ret_pct),
                    mae_pct=min(float(active.mae_pct), signed_ret_pct),
                )
                try:
                    ch_store.upsert_outcome(
                        build_swing_outcome_from_state(
                            rev_state,
                            status="REVERSED",
                            now=now,
                            exit_price=close_px,
                            realized_return_pct=signed_ret_pct,
                        )
                    )
                except Exception as exc:
                    logger.debug("ClickHouse swing REVERSED upsert skipped: %s", exc)
                if active.message_id is not None:
                    old_rec = lstore.load_followup_by_message(chat_id, active.message_id)
                    if old_rec is not None:
                        signed_ret_bps = signed_ret_pct * 100.0
                        new_mfe = max(float(getattr(old_rec, "mfe_bps", 0.0) or 0.0), signed_ret_bps)
                        new_mae = min(float(getattr(old_rec, "mae_bps", 0.0) or 0.0), signed_ret_bps)
                        closed_rec = _dc_replace(
                            old_rec,
                            post_status="INVALIDATED",
                            last_price=close_px,
                            mfe_bps=new_mfe,
                            mae_bps=new_mae,
                            updated_at=now,
                        )
                        lstore.save_followup(closed_rec)
                        lstore.remove_followup_from_index(chat_id, active.message_id)
                    close_html = format_swing_reversal_close_html(
                        active,
                        new_candidate=cand,
                        current_price=close_px,
                    )
                    _send_swing_close_reply(
                        close_html,
                        token=token,
                        chat_id=chat_id,
                        thread_id=thread_id,
                        reply_to_message_id=active.message_id,
                    )
                store.delete_active_swing(active.ticker)
                reversed_count += 1
            store.mark_sent(cand.ticker, cand.signal_type, now=now)
            sig_id = f"swing:{cand.ticker}:{cand.signal_type}:{int(now.timestamp())}"
            new_state = ActiveSwingState(
                ticker=cand.ticker,
                root=canonical_swing_root(cand.ticker),
                signal_type=cand.signal_type,
                direction=cand.direction,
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
            try:
                ch_store.upsert_outcome(
                    build_swing_outcome_from_state(new_state, status="OPEN", now=now)
                )
            except Exception as exc:
                logger.debug("ClickHouse swing OPEN upsert skipped: %s", exc)
            lstore.save_followup(
                SignalFollowupRecord(
                    signal_id=sig_id,
                    ticker=cand.ticker,
                    instrument_id=cand.instrument_id,
                    signal_type=cand.signal_type,
                    direction=cand.direction,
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

    bond_scan: dict[str, Any] | None = None
    if not weekend_crypto_only:
        try:
            from tinvest_signal_engine.services.bond_scanner_service import (
                run_bond_swing_scan_once,
            )

            bond_scan = run_bond_swing_scan_once(
                send=send,
                rc=redis_client,
                now_utc=now,
                event_catalyst_gate=event_catalyst_gate,
            )
        except Exception as exc:
            logger.warning("Bond swing scan failed (non-fatal): %s", type(exc).__name__)
            bond_scan = {"error": type(exc).__name__}

    return {
        "scanned": len(bars_map),
        "candidates": len(candidates),
        "eligible": len(eligible),
        "sent": sent,
        "skipped_active": skipped_active,
        "skipped_unshortable": skipped_unshortable,
        "skipped_no_event_catalyst": skipped_no_event_catalyst,
        "reversed": reversed_count,
        "topic_configured": topic_configured,
        "top_candidates": [c.to_dict() for c in candidates[:8]],
        "bond_scan": bond_scan,
    }


def format_active_swings_summary_html(
    rc: Any,
    *,
    ch_store: ClickHouseSwingStore | None = None,
) -> str:
    """Format active SWING setups with live PnL and durable 30d scorecard for /swing."""
    from tinvest_signal_engine.domain.number_format import signed_float
    from tinvest_signal_engine.domain.signal_horizon import humanize_swing_label_ru
    from tinvest_signal_engine.domain.text_utils import format_display_ticker
    from tinvest_signal_engine.services.shadow_evaluator import _load_json_dict

    swings = RedisSwingStore(rc).list_active_swings()
    prices = _load_json_dict(rc, KEY_MOEX_PRICES) if rc is not None else {}
    _, _, thread_id = _resolve_swing_telegram_target()
    sections: list[str] = []
    if not swings:
        note = (
            ""
            if thread_id is not None
            else "\n• <i>Отдельный топик для свингов пока не задан (<code>SWING_TELEGRAM_MESSAGE_THREAD_ID</code>).</i>"
        )
        sections.append(
            f"<b>🧭 Активные свинг-идеи (1–7 дн.)</b>\n• Сейчас нет активных сетапов с потенциалом ≥ 2%.{note}"
        )
    else:
        lines = ["<b>🧭 Активные свинг-идеи (1–7 дн.)</b>"]
        for st in swings[:12]:
            dir_ru = "ЛОНГ" if st.direction == "long" else "ШОРТ"
            lbl = humanize_swing_label_ru(st.signal_type, st.direction)
            live_px = _extract_live_price(prices, st.ticker)
            pnl_part = ""
            if live_px > 0.0 and st.entry_mid > 0.0:
                sign = 1.0 if st.direction == "long" else -1.0
                ret_pct = ((live_px - st.entry_mid) / st.entry_mid) * 100.0 * sign
                pnl_part = f" · сейчас <code>{live_px:g}</code> (<b>{signed_float(ret_pct, 2)}%</b>)"
            be_badge = " · 🛡 Б/У" if st.tp1_notified else ""
            eff_stop = (
                st.trailing_stop_price
                if (st.tp1_notified and st.trailing_stop_price > 0.0)
                else st.stop_price
            )
            lines.append(
                f"• <b>{html.escape(format_display_ticker(st.ticker))}</b> · {dir_ru}{be_badge}{pnl_part} · "
                f"цель <code>{st.tp2_price:g}</code> · стоп <code>{eff_stop:g}</code> · {html.escape(lbl)}"
            )
        if thread_id is None:
            lines.append(
                "• <i>Режим Shadow: задайте <code>SWING_TELEGRAM_MESSAGE_THREAD_ID</code> для авто-доставки в новый топик.</i>"
            )
        sections.append("\n".join(lines))

    try:
        store_ch = ch_store if ch_store is not None else ClickHouseSwingStore()
        summary = store_ch.fetch_summary(days=30)
        if summary.open_count > 0 or summary.closed_count > 0:
            sections.append(format_swing_stats_block_html(summary))
    except Exception as exc:
        logger.debug("SWING stats summary skipped in /swing: %s", exc)

    return "\n\n".join(sections)
