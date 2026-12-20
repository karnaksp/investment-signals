"""Lightweight 60s background evaluator: live shadow detectors, signal lifecycle replies, and breaking news."""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore
from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
from tinvest_signal_engine.adapters.redis_signal_lifecycle import (
    RedisSignalLifecycleStore,
)
from tinvest_signal_engine.adapters.redis_trader_profile import RedisTraderProfileStore
from tinvest_signal_engine.application.breaking_news_alerts import (
    select_breaking_news_alerts,
)
from tinvest_signal_engine.domain.futures_expiration import (
    is_expired_quarterly_forts_contract,
    lookup_moex_record,
)
from tinvest_signal_engine.domain.indicators.global_parity import (
    detect_global_commodity_lead_moex_lag,
)
from tinvest_signal_engine.domain.indicators.moex_session_patterns import (
    detect_clearing_trap_rebound,
    detect_evening_thin_dislocation,
    detect_morning_open_gap_play,
)
from tinvest_signal_engine.domain.key_levels import compute_global_moex_parity
from tinvest_signal_engine.domain.market_regime import (
    MoexSessionPhase,
    classify_moex_session_phase,
)
from tinvest_signal_engine.domain.signal_lifecycle import evaluate_tracked_signal

if TYPE_CHECKING:
    from datetime import date

logger = logging.getLogger(__name__)

KEY_MOEX_PRICES = "market:moex:prices"
KEY_MOEX_LEVELS = "market:moex:levels"
KEY_SHADOW_LIVE_EVENTS = "shadow:live:events"
KEY_SHADOW_COOLDOWN_PREFIX = "shadow:live:cd:"
SHADOW_LIVE_COOLDOWN_SECONDS = 1800
KEY_BREAKING_SENT_SET = "news:breaking:sent_ids"
KEY_BREAKING_HOURLY = "news:breaking:hourly"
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


def refresh_moex_caches_in_redis(rc: Any) -> tuple[dict[str, dict[str, float]], dict[str, dict[str, float]]]:
    """Fetch latest MOEX prices (every tick) and PDH/PDL levels (TTL 15m) from ClickHouse."""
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
        base_url=ch_url, database=ch_db, username=ch_user, password=ch_pass
    )
    try:
        try:
            levels_ttl = int(rc.ttl(KEY_MOEX_LEVELS))
        except Exception:
            levels_ttl = -2
        if not levels or levels_ttl < 300:
            fresh_levels = adapter.fetch_prev_day_levels()
            if fresh_levels:
                fresh_levels = {
                    k: v
                    for k, v in fresh_levels.items()
                    if not is_expired_quarterly_forts_contract(k, today=today_msk)
                }
            if fresh_levels:
                rc.set(KEY_MOEX_LEVELS, json.dumps(fresh_levels, ensure_ascii=False), ex=1800)
                levels = fresh_levels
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
            rc.set(KEY_MOEX_PRICES, json.dumps(fresh_prices, ensure_ascii=False), ex=300)
            prices = fresh_prices
    finally:
        adapter.close()
    return prices, levels


def evaluate_live_shadow_once(rc: Any, *, now: datetime | None = None) -> int:
    """Evaluate shadow Russian-market detectors in-memory and log to bounded Redis ring-buffer."""
    ts = now or datetime.now(tz=UTC)
    phase = classify_moex_session_phase(ts)
    if phase in (MoexSessionPhase.CLOSED, MoexSessionPhase.WEEKEND_THIN):
        return 0
    quotes = RedisMarketRegimeStore(rc).load_global_quotes()
    prices = _load_json_dict(rc, KEY_MOEX_PRICES)
    levels = _load_json_dict(rc, KEY_MOEX_LEVELS)
    if not prices:
        return 0

    triggers: list[dict[str, object]] = []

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

    # 2. MOEX session patterns
    for inst, rec in prices.items():
        last = float(rec.get("last") or 0.0)
        lvl = levels.get(inst)
        if last <= 0 or not lvl:
            continue
        prev_close = float(lvl.get("prev_close") or 0.0)
        if prev_close <= 0:
            continue
        triggers.extend(
            {
                "at": ts.isoformat(),
                "signal_type": sig.signal_type,
                "ticker": inst.split("_")[0],
                "entry_price": last,
                "detail": sig.reason_ru,
            }
            for sig in (
                detect_morning_open_gap_play(
                    ticker=inst,
                    at=ts,
                    prev_main_close=prev_close,
                    morning_price=float(lvl.get("pdh") or last),
                    open_price=last,
                ),
                detect_evening_thin_dislocation(
                    ticker=inst,
                    at=ts,
                    main_session_vwap=prev_close,
                    current_price=last,
                ),
                detect_clearing_trap_rebound(
                    ticker=inst,
                    at=ts,
                    pre_clearing_price=prev_close,
                    sweep_extreme=float(lvl.get("pdl") if last >= prev_close else lvl.get("pdh") or last),
                    rebound_price=last,
                ),
            )
            if sig is not None
        )

    fresh_triggers: list[dict[str, object]] = []
    promoted_to_send: list[dict[str, object]] = []
    policy_state = _load_json_dict(rc, "shadow:policy:state")
    manual_overrides_raw = _load_json_dict(rc, "shadow:manual:overrides")
    manual_overrides = {
        str(k): str(v).upper()
        for k, v in manual_overrides_raw.items()
        if str(v).upper() in {"LIVE", "SHADOW", "OFF"}
    }
    from tinvest_signal_engine.domain.shadow_evaluation import (
        resolve_effective_shadow_mode,
    )

    seen_batch: set[tuple[str, str]] = set()
    for t in triggers:
        st = str(t.get("signal_type") or "")
        tk = str(t.get("ticker") or "")
        pair = (st, tk)
        if not st or not tk or pair in seen_batch:
            continue
        mode = resolve_effective_shadow_mode(
            st,
            policy_state=policy_state,
            manual_overrides=manual_overrides,
        )
        if mode == "OFF":
            continue
        seen_batch.add(pair)
        cd_key = f"{KEY_SHADOW_COOLDOWN_PREFIX}{st}:{tk}"
        try:
            acquired = rc.set(cd_key, "1", nx=True, ex=SHADOW_LIVE_COOLDOWN_SECONDS)
        except TypeError:
            if rc.get(cd_key):
                acquired = False
            else:
                rc.set(cd_key, "1", ex=SHADOW_LIVE_COOLDOWN_SECONDS)
                acquired = True
        if acquired:
            t["effective_mode"] = mode
            fresh_triggers.append(t)
            if mode == "LIVE":
                promoted_to_send.append(t)

    if fresh_triggers:
        pipe = rc.pipeline()
        for t in fresh_triggers[:20]:
            pipe.lpush(KEY_SHADOW_LIVE_EVENTS, json.dumps(t, ensure_ascii=False))
        pipe.ltrim(KEY_SHADOW_LIVE_EVENTS, 0, MAX_SHADOW_EVENTS - 1)
        pipe.expire(KEY_SHADOW_LIVE_EVENTS, 604_800)  # 7d
        pipe.execute()
    if promoted_to_send:
        _dispatch_auto_promoted_shadow_signals(rc, promoted_to_send)
    return len(fresh_triggers)


def _dispatch_auto_promoted_shadow_signals(
    rc: Any,
    triggers: list[dict[str, object]],
) -> int:
    """Emit AUTO_PROMOTED shadow signals to Momentums topic (capped at 3/hour)."""
    import html as _html

    from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client
    from tinvest_signal_engine.config import load_secret
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_signal_action_keyboard,
    )

    token = os.getenv("TELEGRAM_BOT_TOKEN") or load_secret("TELEGRAM_BOT_TOKEN", service_name="delivery_worker")
    chat_id = os.getenv("TELEGRAM_CHAT_ID") or load_secret("TELEGRAM_CHAT_ID", service_name="delivery_worker")
    thread_raw = os.getenv("TELEGRAM_MESSAGE_THREAD_ID") or load_secret("TELEGRAM_MESSAGE_THREAD_ID", service_name="delivery_worker")
    if not token or not chat_id:
        return 0
    thread_id = int(str(thread_raw).strip()) if thread_raw and str(thread_raw).strip() else None

    hourly_key = f"shadow:live:sent_hourly:{datetime.now(tz=UTC).strftime('%Y%m%d%H')}"
    sent = 0
    client = telegram_http_client()
    try:
        for t in triggers[:3]:
            cur_cnt = int(rc.get(hourly_key) or 0)
            if cur_cnt >= 3:
                break
            st = str(t.get("signal_type") or "")
            tk = str(t.get("ticker") or "").upper()
            ep = float(t.get("entry_price") or 0.0)
            detail = _html.escape(str(t.get("detail") or ""))
            is_short = st.endswith("_short") or "bull_trap" in st
            dir_ru = "ШОРТ" if is_short else "ЛОНГ"
            msg = (
                f"<b>⚡ {tk} · {dir_ru} · {_html.escape(st)}</b>\n"
                f"<i>Проверено в Shadow Lab → авто-промоушен в live</i>\n"
                f"• <b>Ориентир цены:</b> <code>{ep:g}</code>\n"
                + (f"• <b>Деталь:</b> {detail}\n" if detail else "")
            )
            payload: dict[str, Any] = {
                "chat_id": chat_id,
                "text": msg,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            }
            if thread_id is not None:
                payload["message_thread_id"] = thread_id
            kb = build_signal_action_keyboard(tk, "short" if is_short else "long")
            if kb is not None:
                payload["reply_markup"] = kb
            try:
                resp = client.post(
                    f"https://api.telegram.org/bot{token}/sendMessage",
                    json=payload,
                )
                if resp.status_code == 200:
                    rc.incr(hourly_key)
                    rc.expire(hourly_key, 7200)
                    sent += 1
            except Exception as exc:
                logger.debug("Auto-promoted shadow send failed: %s", exc)
    finally:
        client.close()
    return sent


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

    # 1. Refresh +15m/+1h post-signal follow-up telemetry for Copilot replies (0 Telegram calls)
    for rec_item in store.list_active_followups():
        hit_f = lookup_moex_record(rec_item.instrument_id, prices) or lookup_moex_record(
            rec_item.ticker, prices
        )
        if hit_f and float(hit_f[1].get("last") or 0.0) > 0:
            upd_f = update_followup_telemetry(
                rec_item,
                current_price=float(hit_f[1]["last"]),
                now=now,
            )
            store.save_followup(upd_f)

    # 2. Emit threaded +1R / target / stop replies for tracked 5m patterns
    active = store.list_active()
    if not active:
        return 0

    token = os.getenv("TELEGRAM_BOT_TOKEN") or load_secret("TELEGRAM_BOT_TOKEN", service_name="delivery_worker")
    if not token:
        return 0

    sent = 0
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


def dispatch_breaking_news_once(rc: Any) -> int:
    """Send high-precision verified breaking news alerts (0 LLM tokens, max 3/hour)."""
    if os.getenv("BREAKING_NEWS_ALERTS_ENABLED", "true").lower() not in {"1", "true", "yes"}:
        return 0
    from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client

    hub = RedisNewsHubStore(rc)
    clusters = hub.recent_clusters(limit=25, min_impact=65, max_age_hours=2.0)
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

    candidates = select_breaking_news_alerts(
        clusters,
        moex_prices=prices,
        trader_profile=profile,
        already_sent_ids=already_sent,
        hourly_sent_count=hourly_count,
        max_per_hour=3,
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
            msg_text = cand.message_html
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
            try:
                resp = client.post(
                    f"https://api.telegram.org/bot{token}/sendMessage",
                    json=payload,
                )
                if resp.status_code == 200:
                    rc.sadd(KEY_BREAKING_SENT_SET, cand.cluster.cluster_id)
                    rc.expire(KEY_BREAKING_SENT_SET, 86_400)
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

