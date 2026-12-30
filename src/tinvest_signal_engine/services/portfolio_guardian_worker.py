"""Runtime orchestration for Personal Portfolio Guardian DMs, /mybrief, /myjournal, and /riskmap."""

from __future__ import annotations

import json
import logging
import os
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore
from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
from tinvest_signal_engine.adapters.redis_trader_profile import RedisTraderProfileStore
from tinvest_signal_engine.adapters.tinvest_portfolio_sync import (
    _send_dm_html,
    fetch_user_broker_fills,
)
from tinvest_signal_engine.adapters.tinvest_token_vault import RedisTInvestBrokerStore
from tinvest_signal_engine.domain.broker_trade_audit import (
    build_weekly_broker_audit,
    format_broker_trade_audit_html,
    reconstruct_closed_trades_fifo,
)
from tinvest_signal_engine.domain.market_regime import is_moex_holiday
from tinvest_signal_engine.domain.news_intelligence import (
    NewsEventCategory,
    has_tier1_source,
)
from tinvest_signal_engine.domain.portfolio_guardian import (
    build_personal_morning_briefing_html,
    build_personal_news_dm_html,
    build_personal_signal_dm_html,
    find_portfolio_upcoming_events,
    is_guardian_news_duplicate_or_low_value,
    position_matches_ticker,
)
from tinvest_signal_engine.domain.portfolio_riskmap import (
    compute_portfolio_riskmap,
    format_portfolio_riskmap_html,
)

if TYPE_CHECKING:
    from tinvest_signal_engine.models import TriggerSignal

logger = logging.getLogger(__name__)


def _load_json_dict(rc: Any, key: str) -> dict[str, Any]:
    try:
        raw = rc.get(key)
        if not raw:
            return {}
        txt = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
        data = json.loads(txt)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _set_nx_cooldown(rc: Any, key: str, ttl_seconds: int) -> bool:
    try:
        return bool(rc.set(key, "1", nx=True, ex=ttl_seconds))
    except TypeError:
        if rc.get(key):
            return False
        rc.set(key, "1", ex=ttl_seconds)
        return True
    except Exception:
        return False


_GUARDIAN_TITLES_TTL_SECONDS = 43_200  # 12h
_GUARDIAN_TICKER_COOLDOWN_SECONDS = 7_200  # 2h
_GUARDIAN_MAX_RECENT_TITLES = 12


def _load_recent_guardian_titles(rc: Any, uid: int | str, ticker: str) -> list[str]:
    key = f"guardian:news:titles:{uid}:{ticker.upper()}"
    try:
        raw = rc.get(key)
        if not raw:
            return []
        txt = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
        data = json.loads(txt)
        if isinstance(data, list):
            return [str(x) for x in data if x]
    except Exception:
        pass
    return []


def _record_guardian_title(rc: Any, uid: int | str, ticker: str, title: str) -> None:
    key = f"guardian:news:titles:{uid}:{ticker.upper()}"
    titles = _load_recent_guardian_titles(rc, uid, ticker)
    titles.append(title)
    capped = titles[-_GUARDIAN_MAX_RECENT_TITLES:]
    try:
        rc.set(key, json.dumps(capped, ensure_ascii=False), ex=_GUARDIAN_TITLES_TTL_SECONDS)
    except Exception as exc:
        logger.debug("Ignored recoverable error: %s", type(exc).__name__)


def notify_portfolio_holders_of_signal(
    rc: Any,
    *,
    signal: TriggerSignal,
    telegram_token: str,
) -> int:
    """Send quiet DM alerts strictly to users who currently hold the signaled instrument."""
    if not telegram_token or rc is None:
        return 0
    store = RedisTInvestBrokerStore(rc)
    uids = store.list_connected_user_ids()
    if not uids:
        return 0
    sent = 0
    p = signal.payload or {}
    direction = str(p.get("direction") or signal.signal_type)
    headline = str(p.get("headline_ru") or signal.summary or signal.signal_type)
    cur_px = None
    for k in ("price", "last_price", "entry_price", "current_price"):
        if p.get(k) is not None:
            try:
                cur_px = float(p[k])
                break
            except (TypeError, ValueError):
                continue
    for uid in uids:
        conn = store.load_connection(uid)
        snap = store.load_snapshot(uid)
        if conn is None or not conn.chat_id or snap is None or not snap.positions:
            continue
        matched_pos = next(
            (
                pos
                for pos in snap.positions
                if pos.instrument_type.lower() != "currency"
                and position_matches_ticker(pos.ticker, signal.ticker)
            ),
            None,
        )
        if matched_pos is None:
            continue
        cd_key = f"guardian:sig:{uid}:{matched_pos.ticker.upper()}"
        if not _set_nx_cooldown(rc, cd_key, 1800):
            continue
        msg = build_personal_signal_dm_html(
            position=matched_pos,
            signal_ticker=signal.ticker,
            signal_headline_ru=headline,
            signal_direction=direction,
            current_price=cur_px,
        )
        if _send_dm_html(telegram_token, conn.chat_id, msg, ticker=matched_pos.ticker):
            sent += 1
    return sent


def check_portfolio_guardian_once(
    rc: Any,
    *,
    telegram_token: str,
    now: datetime | None = None,
) -> int:
    """Periodic 5m check for fresh held-ticker news (max 3/hr/user) & 3-day dividend/expiry alerts."""
    if not telegram_token or rc is None:
        return 0
    store = RedisTInvestBrokerStore(rc)
    uids = store.list_connected_user_ids()
    if not uids:
        return 0

    ref_now = (
        datetime.now(tz=UTC)
        if now is None
        else (now.replace(tzinfo=UTC) if now.tzinfo is None else now.astimezone(UTC))
    )
    msk_now = ref_now + timedelta(hours=3)
    clusters = RedisNewsHubStore(rc).recent_clusters(limit=40, min_impact=55, max_age_hours=0.5)
    cal_events = RedisMarketRegimeStore(rc).load_calendar()
    sent = 0

    for uid in uids:
        conn = store.load_connection(uid)
        snap = store.load_snapshot(uid)
        if conn is None or not conn.chat_id or snap is None or not snap.positions:
            continue
        held = [p for p in snap.positions if p.instrument_type.lower() != "currency"]
        if not held:
            continue

        # 1) Fresh verified news matching held tickers (max 3/hour/user)
        hourly_key = f"guardian:news:hr:{uid}:{ref_now.strftime('%Y%m%d%H')}"
        try:
            hr_cnt = int(rc.get(hourly_key) or 0)
        except Exception:
            hr_cnt = 0
        for c in clusters:
            if hr_cnt >= 3:
                break
            if c.category == NewsEventCategory.NOISE or (not has_tier1_source(c.sources) and len(c.sources) < 2):
                continue
            matched_pos = next(
                (p for p in held if any(position_matches_ticker(p.ticker, nt) for nt in c.tickers)),
                None,
            )
            if matched_pos is None:
                continue
            ticker_up = matched_pos.ticker.upper()
            recent_titles = _load_recent_guardian_titles(rc, uid, ticker_up)
            if is_guardian_news_duplicate_or_low_value(c, recent_titles=recent_titles):
                continue
            ticker_cd_key = f"guardian:news:ticker:{uid}:{ticker_up}"
            try:
                ticker_on_cooldown = bool(rc.get(ticker_cd_key))
            except Exception:
                ticker_on_cooldown = False
            if ticker_on_cooldown and c.impact_score < 85:
                continue
            if not _set_nx_cooldown(rc, f"guardian:news:{uid}:{c.cluster_id}", 86_400):
                continue
            msg = build_personal_news_dm_html(position=matched_pos, cluster=c)
            if _send_dm_html(telegram_token, conn.chat_id, msg, ticker=matched_pos.ticker):
                sent += 1
                hr_cnt += 1
                try:
                    rc.incr(hourly_key)
                    rc.expire(hourly_key, 7200)
                    rc.set(ticker_cd_key, "1", ex=_GUARDIAN_TICKER_COOLDOWN_SECONDS)
                except Exception as exc:
                    logger.debug("Ignored recoverable error: %s", type(exc).__name__)
                _record_guardian_title(rc, uid, ticker_up, c.title)

        # 2) Once per day after 09:30 MSK: dividend ex-dates & FORTS expirations in <= 3 days
        if (msk_now.hour, msk_now.minute) >= (9, 30):
            ev_warnings = find_portfolio_upcoming_events(held, cal_events, today_msk=msk_now.date(), horizon_days=3)
            if ev_warnings and _set_nx_cooldown(rc, f"guardian:ev:{uid}:{msk_now.date().isoformat()}", 86_400):
                body = "<b>🛡 Напоминание по позициям (горизонт 3 дня)</b>\n" + "\n".join(f"• {w}" for w in ev_warnings[:6])
                if _send_dm_html(telegram_token, conn.chat_id, body):
                    sent += 1
    return sent


def render_riskmap_for_user(rc: Any, user_id: int | str) -> str:
    store = RedisTInvestBrokerStore(rc)
    snap = store.load_snapshot(user_id)
    profile = RedisTraderProfileStore(rc, user_id=user_id).load()
    prices = _load_json_dict(rc, "market:moex:prices")
    return format_portfolio_riskmap_html(compute_portfolio_riskmap(snap, profile, prices))


def render_personal_morning_briefing_for_user(
    rc: Any,
    user_id: int | str,
    *,
    now: datetime | None = None,
) -> str:
    ref_now = now or datetime.now(tz=UTC)
    msk_now = ref_now + timedelta(hours=3)
    store = RedisTInvestBrokerStore(rc)
    conn = store.load_connection(user_id)
    snap = store.load_snapshot(user_id)
    reg_store = RedisMarketRegimeStore(rc)
    quotes = reg_store.load_global_quotes()
    cal_events = reg_store.load_calendar()
    news = RedisNewsHubStore(rc).recent_clusters(limit=80, min_impact=40, max_age_hours=18.0)
    held = [p for p in (snap.positions if snap else ()) if p.instrument_type.lower() != "currency"]
    upcoming = find_portfolio_upcoming_events(held, cal_events, today_msk=msk_now.date(), horizon_days=3)
    return build_personal_morning_briefing_html(
        user_name=conn.user_name if conn else "",
        snapshot=snap,
        global_quotes=quotes,
        overnight_news=news,
        upcoming_events=upcoming,
        trading_date_str=msk_now.date().isoformat(),
    )


def render_broker_trade_audit_for_user(
    rc: Any,
    user_id: int | str,
    *,
    days: int = 7,
) -> str:
    store = RedisTInvestBrokerStore(rc)
    fills = fetch_user_broker_fills(user_id, store=store, days=days)
    recent_sigs: list[dict[str, object]] = []
    try:
        from tinvest_signal_engine.adapters.redis_signal_lifecycle import (
            RedisSignalLifecycleStore,
        )

        recent_sigs.extend(
            {
                "ticker": f.ticker,
                "direction": f.direction,
                "signal_type": f.signal_type,
                "opened_at": f.opened_at,
            }
            for f in RedisSignalLifecycleStore(rc).list_active_followups()
        )
    except Exception:
        recent_sigs = []
    trades = reconstruct_closed_trades_fifo(fills, recent_signals=recent_sigs)
    return format_broker_trade_audit_html(build_weekly_broker_audit(trades, days=days))


def send_all_personal_morning_briefings(*, send: bool = False) -> int:
    from tinvest_signal_engine.config import load_secret
    from tinvest_signal_engine.services.market_pulse import build_redis_client

    msk_today = (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    if send and is_moex_holiday(msk_today):
        return 0
    rc = build_redis_client()
    if rc is None:
        return 0
    token = (os.getenv("TELEGRAM_BOT_TOKEN") or load_secret("TELEGRAM_BOT_TOKEN", service_name="delivery_worker") or "").strip()
    store = RedisTInvestBrokerStore(rc)
    sent = 0
    for uid in store.list_connected_user_ids():
        conn = store.load_connection(uid)
        if conn is None or not conn.chat_id:
            continue
        html_msg = render_personal_morning_briefing_for_user(rc, uid)
        if send and token and _send_dm_html(token, conn.chat_id, html_msg):
            sent += 1
    return sent


def send_all_weekly_broker_reviews(*, send: bool = False) -> int:
    from tinvest_signal_engine.config import load_secret
    from tinvest_signal_engine.services.market_pulse import build_redis_client

    rc = build_redis_client()
    if rc is None:
        return 0
    token = (os.getenv("TELEGRAM_BOT_TOKEN") or load_secret("TELEGRAM_BOT_TOKEN", service_name="delivery_worker") or "").strip()
    store = RedisTInvestBrokerStore(rc)
    sent = 0
    for uid in store.list_connected_user_ids():
        conn = store.load_connection(uid)
        if conn is None or not conn.chat_id:
            continue
        html_msg = render_broker_trade_audit_for_user(rc, uid, days=7)
        if send and token and _send_dm_html(token, conn.chat_id, html_msg):
            sent += 1
    return sent
