"""Autonomous Swing Pattern Lab orchestration: baseline seeding, forward eval, audit, lifecycle, CLI."""

from __future__ import annotations

import argparse
import json
import logging
import ssl
import sys
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from tinvest_signal_engine.adapters.clickhouse_swing_store import ClickHouseSwingStore
from tinvest_signal_engine.adapters.redis_swing_store import RedisSwingStore
from tinvest_signal_engine.adapters.swing_lab_store import (
    ClickHouseSwingLabStore,
    RedisSwingLabStore,
)
from tinvest_signal_engine.domain.indicators.swing_patterns import (
    DailyBar,
    collect_swing_backtest_trades,
    simulate_swing_trade,
)
from tinvest_signal_engine.domain.signal_horizon import SwingCandidate
from tinvest_signal_engine.domain.swing_shadow_lab import (
    SWING_LAB_CLASSES,
    SwingDetectorVerdict,
    SwingLivePerformance,
    SwingShadowObservation,
    build_swing_policy_state,
    evaluate_autonomous_swing_cycle,
    evaluate_swing_detector,
    format_swing_rotation_alert_html,
    parse_swing_lab_key,
    swing_lab_key,
)

logger = logging.getLogger(__name__)
KEY_SWING_WINRATE_STATS = "swing:stats:winrate:v1"
_SWING_WINRATE_TTL_SECONDS = 7 * 86_400

_CLOSED_SWING_STATUSES = frozenset(
    {"TP2_HIT", "TRAILING_EXIT", "BREAKEVEN_EXIT", "STOPPED_OUT", "EXPIRED", "REVERSED", "WORKED_OUT", "INVALIDATED"}
)


def baseline_live_keys_from_static() -> frozenset[str]:
    """Build ``{signal_type}@{class_code}`` set from ``DEFAULT_APPROVED_SWING_BY_CLASS``."""
    from tinvest_signal_engine.services.swing_scanner_service import (
        DEFAULT_APPROVED_SWING_BY_CLASS,
    )

    out: set[str] = set()
    for class_code, sig_types in DEFAULT_APPROVED_SWING_BY_CLASS.items():
        for st in sig_types:
            out.add(swing_lab_key(st, class_code))
    return frozenset(out)


def resolve_effective_swing_approval(rc: Any) -> dict[str, frozenset[str]] | None:
    """Resolve dynamic per-class LIVE allowlist from Redis, or None if not bootstrapped yet."""
    modes = RedisSwingLabStore(rc).load_effective_modes()
    if modes is None:
        return None
    by_class: dict[str, set[str]] = {cc: set() for cc in SWING_LAB_CLASSES}
    for key, mode in modes.items():
        if str(mode).upper() != "LIVE":
            continue
        sig, cc = parse_swing_lab_key(key)
        if sig and cc:
            by_class.setdefault(cc, set()).add(sig)
    return {cc: frozenset(sigs) for cc, sigs in by_class.items()}


def _send_swing_rotation_alert(text_html: str) -> bool:
    from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client
    from tinvest_signal_engine.services.swing_scanner_service import (
        _resolve_swing_telegram_target,
    )

    token, chat_id, thread_id = _resolve_swing_telegram_target()
    if not (token and chat_id and thread_id is not None and text_html.strip()):
        return False
    client = telegram_http_client()
    try:
        resp = client.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={
                "chat_id": chat_id,
                "message_thread_id": thread_id,
                "text": text_html,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
        )
        if resp.status_code != 200:
            logger.warning("Swing Lab rotation alert HTTP %s", resp.status_code)
            return False
        return True
    except Exception as exc:
        logger.warning("Swing Lab rotation alert failed: %s", exc)
        return False
    finally:
        client.close()


def evaluate_swing_shadow_forward_outcomes(
    *,
    rc: Any | None = None,
    ch_store: ClickHouseSwingLabStore | None = None,
    holding_days: int = 5,
    fee_bps: float = 12.0,
    daily_carry_bps: float = 5.5,
    now: datetime | None = None,
) -> int:
    """Evaluate matured ``swing:shadow:events:v1`` events on forward daily bars into ClickHouse."""
    from tinvest_signal_engine.services.market_pulse import build_redis_client
    from tinvest_signal_engine.services.swing_scanner_service import (
        fetch_clickhouse_daily_bars,
        fetch_moex_iss_daily_bars,
        fetch_okx_daily_bars,
    )

    redis_client = rc if rc is not None else build_redis_client()
    if redis_client is None:
        return 0
    swing_store = RedisSwingStore(redis_client)
    lab_store = RedisSwingLabStore(redis_client)
    ch = ch_store if ch_store is not None else ClickHouseSwingLabStore()
    now_utc = (now or datetime.now(tz=UTC)).astimezone(UTC)
    # Approximate calendar maturity buffer: holding_days trading days ~= holding_days + 4 calendar days
    min_age = timedelta(days=max(holding_days + 2, 7))

    events = swing_store.list_shadow_events(limit=3000)
    observations: list[SwingShadowObservation] = []
    seen_to_mark: list[str] = []
    bars_cache: dict[str, tuple[DailyBar, ...]] = {}

    for ev in events:
        try:
            cand = SwingCandidate.from_dict(ev)
        except Exception:
            continue
        if not cand.ticker or not cand.signal_type or cand.entry_mid <= 0.0:
            continue
        if now_utc - cand.detected_at.astimezone(UTC) < min_age:
            continue
        entry_date = cand.detected_at.strftime("%Y-%m-%d")
        dedupe_key = f"{cand.ticker.upper()}|{cand.signal_type}|{entry_date}"
        if lab_store.is_forward_seen(dedupe_key):
            continue
        class_code = (
            cand.instrument_id.split("_", maxsplit=1)[1].upper()
            if "_" in cand.instrument_id
            else "TQBR"
        )
        cache_id = cand.instrument_id or f"{cand.ticker}_{class_code}"
        if cache_id not in bars_cache:
            cached = swing_store.load_cached_bars(cache_id)
            if cached and len(cached) >= 15:
                bars_cache[cache_id] = cached
            elif class_code in {"TQOB", "TQCB"}:
                from tinvest_signal_engine.services.bond_scanner_service import (
                    fetch_moex_iss_bond_daily_bars,
                )

                bond_bars = fetch_moex_iss_bond_daily_bars(cand.ticker, class_code, days=90)
                bars_cache[cache_id] = tuple(b.to_daily_bar() for b in bond_bars)
            elif class_code in {"TQBR", "SPBFUT"}:
                bars_cache[cache_id] = fetch_moex_iss_daily_bars(cand.ticker, class_code, days=90)
            else:
                ch_b = fetch_clickhouse_daily_bars(cache_id, days=90)
                bars_cache[cache_id] = ch_b if len(ch_b) >= 15 else fetch_okx_daily_bars(cand.ticker, limit=90)
        bars = bars_cache.get(cache_id) or ()
        future = [b for b in bars if b.ts.date() > cand.detected_at.date()][:holding_days]
        if len(future) < min(3, holding_days):
            continue
        is_bond = class_code in {"TQOB", "TQCB"}
        net_pct, tp1_hit, _mfe = simulate_swing_trade(
            cand,
            future,
            fee_bps=15.0 if is_bond else fee_bps,
            daily_carry_bps=0.0 if is_bond else daily_carry_bps,
        )
        observations.append(
            SwingShadowObservation(
                signal_type=cand.signal_type,
                class_code=class_code,
                ticker=cand.ticker.upper(),
                entry_date=entry_date,
                net_pct=net_pct,
                win=net_pct > 0.0,
                tp1_hit=tp1_hit,
                source="swing_live_shadow",
            )
        )
        seen_to_mark.append(dedupe_key)

    if not observations:
        return 0
    inserted = ch.insert_observations(observations)
    if inserted > 0:
        lab_store.mark_forward_seen(seen_to_mark)
    return inserted


def run_swing_shadow_promotion_audit(
    *,
    rc: Any | None = None,
    ch_store: ClickHouseSwingLabStore | None = None,
    days: int = 730,
) -> dict[str, Any]:
    """Load observations from ClickHouse, compute per-class verdicts, and save to Redis."""
    from tinvest_signal_engine.services.market_pulse import build_redis_client

    redis_client = rc if rc is not None else build_redis_client()
    ch = ch_store if ch_store is not None else ClickHouseSwingLabStore()
    obs = ch.load_observations(days=days)
    grouped: dict[str, list[SwingShadowObservation]] = defaultdict(list)
    for o in obs:
        if o.signal_type and o.class_code:
            grouped[swing_lab_key(o.signal_type, o.class_code)].append(o)

    verdicts: list[SwingDetectorVerdict] = [
        evaluate_swing_detector(key, items) for key, items in sorted(grouped.items())
    ]
    policy = build_swing_policy_state(verdicts)
    audited_at = datetime.now(tz=UTC).isoformat()
    payload: dict[str, Any] = {
        "audited_at": audited_at,
        "window_days": days,
        "observations_count": len(obs),
        "verdicts": [v.to_dict() for v in verdicts],
    }
    if redis_client is not None:
        lab_store = RedisSwingLabStore(redis_client)
        if obs or not (lab_store.load_audit().get("verdicts")):
            lab_store.save_audit(payload)
            lab_store.save_policy(policy)
        else:
            logger.warning(
                "Skipping overwrite of %s because ClickHouse returned 0 swing observations",
                "swing:lab:audit:latest",
            )
    return {**payload, "policy": policy}


def refresh_swing_winrate_stats(
    *,
    rc: Any | None = None,
    ch_store: ClickHouseSwingLabStore | None = None,
    outcome_store: ClickHouseSwingStore | None = None,
    days: int = 730,
) -> dict[str, Any]:
    """Compute per-class & overall SWING win rates from ClickHouse shadow + live closed outcomes."""
    from tinvest_signal_engine.adapters.clickhouse_global_venues import (
        clickhouse_http_config,
    )
    from tinvest_signal_engine.services.market_pulse import build_redis_client

    redis_client = rc if rc is not None else build_redis_client()
    win_days = max(1, min(3650, int(days)))
    counts: dict[tuple[str, str], list[int]] = {}

    if ch_store is None:
        try:
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            query = (
                "SELECT signal_type, class_code, count() AS n, sum(win) AS wins "
                f"FROM {ch_db}.swing_shadow_observations FINAL "
                f"WHERE entry_date >= today() - INTERVAL {win_days} DAY "
                "GROUP BY signal_type, class_code "
                "FORMAT JSONEachRow"
            )
            resp = httpx.post(
                ch_url.rstrip("/"),
                params={"database": ch_db},
                content=query.encode("utf-8"),
                auth=(ch_user, ch_pass),
                timeout=15.0,
                trust_env=False,
            )
            resp.raise_for_status()
            for line in resp.text.splitlines():
                text = line.strip()
                if not text:
                    continue
                obj = json.loads(text)
                st = str(obj.get("signal_type") or "").strip()
                cc = str(obj.get("class_code") or "").upper().strip()
                if not st or not cc:
                    continue
                counts[(st, cc)] = [int(obj.get("n") or 0), int(obj.get("wins") or 0)]
        except Exception as exc:
            logger.warning("Fast ClickHouse swing win-rate aggregation failed: %s", exc)
    else:
        try:
            for obs in ch_store.load_observations(days=win_days):
                if not obs.signal_type or not obs.class_code:
                    continue
                k = (obs.signal_type, obs.class_code.upper())
                slot = counts.setdefault(k, [0, 0])
                slot[0] += 1
                if obs.win:
                    slot[1] += 1
        except Exception as exc:
            logger.warning("Mock/fallback swing win-rate load failed: %s", exc)

    # Blend closed live outcomes so real trade performance keeps win rates current
    try:
        out_store = outcome_store if outcome_store is not None else ClickHouseSwingStore()
        for rec in out_store.load_recent_outcomes(days=180, limit=2000):
            if str(rec.status).upper() not in _CLOSED_SWING_STATUSES:
                continue
            cc = (
                rec.instrument_id.split("_", maxsplit=1)[1].upper()
                if "_" in rec.instrument_id
                else "TQBR"
            )
            st = str(rec.signal_type or "").strip()
            if not st:
                continue
            slot = counts.setdefault((st, cc), [0, 0])
            slot[0] += 1
            if float(rec.realized_return_pct) > 0.0:
                slot[1] += 1
    except Exception as exc:
        logger.debug("Swing live outcomes blend skipped: %s", exc)

    stats_map: dict[str, Any] = {}
    totals: dict[str, list[int]] = {}
    for (st, cc), (n, wins) in counts.items():
        if n <= 0:
            continue
        stats_map[swing_lab_key(st, cc)] = {
            "n": n,
            "win_rate_pct": round((wins / n) * 100.0, 1),
        }
        tot = totals.setdefault(st, [0, 0])
        tot[0] += n
        tot[1] += wins
    for st, (tot_n, tot_wins) in totals.items():
        if tot_n <= 0:
            continue
        stats_map[st] = {
            "n": tot_n,
            "win_rate_pct": round((tot_wins / tot_n) * 100.0, 1),
        }

    if stats_map:
        stats_map["_updated_at"] = time.time()
        if redis_client is not None:
            try:
                redis_client.set(
                    KEY_SWING_WINRATE_STATS,
                    json.dumps(stats_map, ensure_ascii=False),
                    ex=_SWING_WINRATE_TTL_SECONDS,
                )
            except Exception as exc:
                logger.warning("Failed persisting %s: %s", KEY_SWING_WINRATE_STATS, exc)
    logger.info("Refreshed swing win-rate stats: %s keys (%s strategies)", len(stats_map), len(totals))
    return stats_map


def load_swing_live_performance(
    *,
    outcome_store: ClickHouseSwingStore | None = None,
    days: int = 60,
) -> dict[str, SwingLivePerformance]:
    """Aggregate real closed SWING outcomes per ``signal_type@class_code`` key."""
    store = outcome_store if outcome_store is not None else ClickHouseSwingStore()
    records = store.load_recent_outcomes(days=days, limit=2000)
    buckets: dict[str, list[float]] = defaultdict(list)
    for rec in records:
        if str(rec.status).upper() not in _CLOSED_SWING_STATUSES:
            continue
        class_code = (
            rec.instrument_id.split("_", maxsplit=1)[1].upper()
            if "_" in rec.instrument_id
            else "TQBR"
        )
        key = swing_lab_key(rec.signal_type, class_code)
        buckets[key].append(float(rec.realized_return_pct))
    out: dict[str, SwingLivePerformance] = {}
    for key, rets in buckets.items():
        n = len(rets)
        wr = (sum(1 for r in rets if r > 0.0) / n) * 100.0 if n else 0.0
        avg = sum(rets) / n if n else 0.0
        out[key] = SwingLivePerformance(key=key, n=n, win_rate_pct=wr, avg_net_pct=avg)
    return out


def run_autonomous_swing_lifecycle_cycle(
    *,
    rc: Any | None = None,
    ch_store: ClickHouseSwingLabStore | None = None,
    outcome_store: ClickHouseSwingStore | None = None,
    send_notifications: bool = True,
    notify_fn: Any = None,
    days: int = 730,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Run forward eval -> shadow audit -> live drift guard -> Redis/CH update -> Telegram alert."""
    from tinvest_signal_engine.services.market_pulse import build_redis_client

    redis_client = rc if rc is not None else build_redis_client()
    if redis_client is None:
        return {"status": "redis_unavailable"}
    ch = ch_store if ch_store is not None else ClickHouseSwingLabStore()
    lab_store = RedisSwingLabStore(redis_client)

    forward_inserted = evaluate_swing_shadow_forward_outcomes(rc=redis_client, ch_store=ch, now=now)
    audit = run_swing_shadow_promotion_audit(rc=redis_client, ch_store=ch, days=days)
    verdicts = [SwingDetectorVerdict.from_dict(v) for v in (audit.get("verdicts") or [])]

    prev_modes = lab_store.load_effective_modes()
    manual_overrides = lab_store.load_manual_overrides()
    recalibrations = lab_store.load_recalibrations()
    live_perf = load_swing_live_performance(outcome_store=outcome_store, days=60)
    baseline = baseline_live_keys_from_static()

    decision = evaluate_autonomous_swing_cycle(
        prev_effective_modes=prev_modes,
        verdicts=verdicts,
        baseline_live_keys=sorted(baseline),
        manual_overrides=manual_overrides,
        live_perf_by_key=live_perf,
        recalibrations=recalibrations,
        now=now,
    )

    lab_store.save_effective_modes(decision.effective_modes)
    for cleared_key in decision.manual_overrides_to_clear:
        lab_store.delete_manual_override(cleared_key)
    if decision.transitions:
        lab_store.append_transitions(decision.transitions)
        ch.insert_transitions(decision.transitions)

    try:
        refresh_swing_winrate_stats(
            rc=redis_client,
            ch_store=ch,
            outcome_store=outcome_store,
            days=days,
        )
    except Exception as exc:
        logger.warning("Swing win-rate refresh inside lifecycle failed: %s", exc)

    alert_sent = False
    if not decision.is_bootstrap and send_notifications and decision.transitions:
        alert_html = format_swing_rotation_alert_html(decision.transitions)
        if alert_html:
            sender = notify_fn if notify_fn is not None else _send_swing_rotation_alert
            alert_sent = bool(sender(alert_html))

    counts = {"LIVE": 0, "SHADOW": 0, "OFF": 0}
    for m in decision.effective_modes.values():
        if m in counts:
            counts[m] += 1

    return {
        "status": "ok",
        "baseline_seeded": decision.is_bootstrap,
        "forward_inserted": forward_inserted,
        "observations_count": audit.get("observations_count", 0),
        "verdicts_count": len(verdicts),
        "mode_counts": counts,
        "transitions_count": len(decision.transitions),
        "demoted_manual_live": list(decision.manual_overrides_to_clear),
        "notification_sent": alert_sent,
    }


def seed_swing_lab_baseline(
    *,
    days: int = 730,
    fee_bps: float = 12.0,
    daily_carry_bps: float = 5.5,
    holding_days: int = 5,
    max_workers: int = 6,
) -> dict[str, Any]:
    """Backtest current swing strategies across 2y daily bars and seed ClickHouse observations."""
    from tinvest_signal_engine.services.market_pulse import build_redis_client
    from tinvest_signal_engine.services.shadow_evaluator import _load_json_dict
    from tinvest_signal_engine.services.swing_scanner_service import (
        KEY_MOEX_PRICES,
        SWING_PAIR_BENCHMARKS,
        fetch_clickhouse_daily_bars,
        fetch_moex_iss_daily_bars,
        fetch_okx_daily_bars,
        select_swing_universe,
    )

    rc = build_redis_client()
    if rc is None:
        return {"error": "redis_unavailable"}
    prices = _load_json_dict(rc, KEY_MOEX_PRICES)
    universe = select_swing_universe(prices)

    def _fetch(item: tuple[str, str, str]) -> tuple[str, str, tuple[DailyBar, ...]]:
        tkr, iid, cls = item
        if cls in {"TQBR", "SPBFUT"}:
            with httpx.Client(
                timeout=10.0,
                trust_env=False,
                verify=ssl.create_default_context(),
            ) as http:
                bars = fetch_moex_iss_daily_bars(tkr, cls, days=days, client=http)
            return tkr, cls, bars
        ch_bars = fetch_clickhouse_daily_bars(iid, days=days)
        if len(ch_bars) >= 35:
            return tkr, cls, ch_bars
        okx_bars = fetch_okx_daily_bars(tkr, limit=300)
        return tkr, cls, (okx_bars if len(okx_bars) > len(ch_bars) else ch_bars)

    bars_by_class: dict[str, dict[str, tuple[DailyBar, ...]]] = {
        cc: {} for cc in SWING_LAB_CLASSES
    }
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for tkr, cls, bars in pool.map(_fetch, universe):
            if len(bars) >= 30:
                bars_by_class.setdefault(cls, {})[tkr] = bars

    with httpx.Client(
        timeout=10.0,
        trust_env=False,
        verify=ssl.create_default_context(),
    ) as http:
        imoex_bars = fetch_moex_iss_daily_bars("IMOEX", "SNDX", days=days, client=http)

    observations: list[SwingShadowObservation] = []
    for cls, sub in bars_by_class.items():
        if not sub:
            continue
        bench = imoex_bars if cls == "TQBR" else ()
        pairs = (
            tuple(p for p in SWING_PAIR_BENCHMARKS if p[0] in sub and p[1] in sub)
            if cls == "TQBR"
            else ()
        )
        trades = collect_swing_backtest_trades(
            sub,
            pair_benchmarks=pairs,
            benchmark_bars=bench,
            fee_bps=fee_bps,
            daily_carry_bps=daily_carry_bps,
            holding_days=holding_days,
        )
        for tr in trades:
            observations.append(
                SwingShadowObservation(
                    signal_type=tr.signal_type,
                    class_code=cls,
                    ticker=tr.ticker.upper(),
                    entry_date=tr.entry_ts.strftime("%Y-%m-%d"),
                    net_pct=tr.net_pct,
                    win=tr.net_pct > 0.0,
                    tp1_hit=tr.tp1_hit,
                    source="swing_baseline_backtest",
                )
            )

    ch = ClickHouseSwingLabStore()
    inserted = ch.insert_observations(observations)
    return {
        "status": "ok",
        "universe_size": len(universe),
        "bars_by_class_count": {k: len(v) for k, v in bars_by_class.items()},
        "imoex_bars_count": len(imoex_bars),
        "observations_built": len(observations),
        "observations_inserted": inserted,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Swing Pattern Lab service CLI.")
    parser.add_argument("command", choices=("seed", "audit", "cycle", "status"))
    parser.add_argument("--no-notify", action="store_true")
    parser.add_argument("--days", type=int, default=730)
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO)
    if args.command == "seed":
        out = seed_swing_lab_baseline(days=args.days)
    elif args.command == "audit":
        out = run_swing_shadow_promotion_audit(days=args.days)
    elif args.command == "cycle":
        out = run_autonomous_swing_lifecycle_cycle(
            send_notifications=not args.no_notify,
            days=args.days,
        )
    else:
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        rc = build_redis_client()
        store = RedisSwingLabStore(rc)
        out = {
            "effective_modes": store.load_effective_modes(),
            "policy": store.load_policy(),
            "manual_overrides": store.load_manual_overrides(),
            "recent_transitions": [t.to_dict() for t in store.list_recent_transitions(limit=15)],
        }
    sys.stdout.write(json.dumps(out, ensure_ascii=False, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
