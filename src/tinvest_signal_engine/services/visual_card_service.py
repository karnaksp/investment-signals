"""Service helpers building mobile PNG cards from live Redis/ClickHouse state (0 LLM tokens)."""

from __future__ import annotations

import html
import json
import logging
import os
import threading
import time
from datetime import UTC, date, datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore
from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
from tinvest_signal_engine.adapters.redis_trader_profile import RedisTraderProfileStore
from tinvest_signal_engine.adapters.visual_cards import (
    _ru_plural,
    render_market_pulse_png,
    render_moex_heatmap_png,
    render_ticker_chart_png,
)
from tinvest_signal_engine.config import load_secret
from tinvest_signal_engine.domain.chart_models import (
    IntradayChartSeries,
    IntradayPoint,
    build_sector_heatmap,
    compute_market_pulse_data,
    format_pulse_basis,
    format_session_phase_ru,
    resolve_ticker_name_ru,
)
from tinvest_signal_engine.domain.telegram_callbacks import (
    build_chart_action_keyboard,
    build_heatmap_sector_keyboard,
)
from tinvest_signal_engine.services.market_pulse import (
    ClickHouseMoexStatsAdapter,
    build_redis_client,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)


def _load_dict(rc: Any, key: str) -> dict[str, Any]:
    raw = rc.get(key)
    if not raw:
        return {}
    try:
        text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
        data = json.loads(text)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _build_ch_adapter() -> ClickHouseMoexStatsAdapter | None:
    ch_url = (os.getenv("CLICKHOUSE_HTTP_URL") or "").strip()
    ch_user = (os.getenv("CLICKHOUSE_USERNAME") or os.getenv("CLICKHOUSE_USER") or "investment_signals").strip()
    ch_db = (os.getenv("CLICKHOUSE_DATABASE") or os.getenv("CLICKHOUSE_DB") or "signal_engine").strip()
    ch_pass = (
        os.getenv("CLICKHOUSE_PASSWORD")
        or load_secret("CLICKHOUSE_PASSWORD", service_name="delivery_worker")
        or ""
    ).strip()
    if not (ch_url and ch_pass):
        return None
    return ClickHouseMoexStatsAdapter(
        base_url=ch_url, database=ch_db, username=ch_user, password=ch_pass, timeout_seconds=5.0
    )


def _fetch_intraday_series_batch(
    adapter: object,
    tickers: Sequence[str],
    *,
    hours: int,
    bucket_minutes: int,
    limit: int,
) -> dict[str, tuple[str, list[dict[str, object]]]]:
    ordered = list(dict.fromkeys(tickers))
    if not ordered:
        return {}
    if len(ordered) == 1:
        t = ordered[0]
        return {t: adapter.fetch_intraday_series(t, hours=hours, bucket_minutes=bucket_minutes, limit=limit)}
    multi = getattr(adapter, "fetch_intraday_series_multi", None)
    if callable(multi):
        return multi(ordered, hours=hours, bucket_minutes=bucket_minutes, limit=limit)
    return {
        t: adapter.fetch_intraday_series(t, hours=hours, bucket_minutes=bucket_minutes, limit=limit)
        for t in ordered
    }


_TIMEFRAME_SPECS: dict[str, tuple[int, int, int]] = {
    "4h": (6, 5, 72),
    "1d": (28, 15, 96),
    "3d": (84, 30, 120),
}
_TF_ALIASES: dict[str, str] = {"4ч": "4h", "1д": "1d", "3д": "3d", "4h": "4h", "1d": "1d", "3d": "3d"}


def normalize_chart_timeframe(raw: str | None) -> str:
    return _TF_ALIASES.get((raw or "").strip().lower(), "4h")


def _fmt_cap_pct(val: float) -> str:
    """Format 2-decimal percentage for Telegram captions without -0.00% / +0.00%."""
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def _fmt_cap_pct_1(val: float) -> str:
    return "0.0%" if abs(val) < 0.05 else f"{val:+.1f}%"


def _fmt_cap_pp(val: float) -> str:
    return "0.00 п.п." if abs(val) < 0.005 else f"{val:+.2f} п.п."


def _fmt_cap_num(val: float) -> str:
    return "0.00" if abs(val) < 0.005 else f"{val:+.2f}"


def _fmt_cap_bps_0(val: float) -> str:
    return "0 б.п." if abs(val) < 0.5 else f"{val:+.0f} б.п."


def _resolve_canonical_ticker_price(
    ticker: str,
    moex_prices: dict[str, Any],
) -> tuple[str, float] | None:
    """Resolve user alias/root to (canonical_ticker, last_price) via lookup_moex_record."""
    from tinvest_signal_engine.domain.futures_expiration import lookup_moex_record

    hit = lookup_moex_record(ticker, moex_prices)
    if hit is None:
        return None
    key, rec = hit
    px = float(rec.get("last") or 0.0) if isinstance(rec, dict) else 0.0
    if px <= 0:
        return None
    return key.split("_")[0].upper(), px


def build_ticker_chart_card(
    ticker: str,
    *,
    timeframe: str = "4h",
) -> tuple[bytes, str, dict[str, object] | None] | None:
    clean = (ticker or "").upper().split("_")[0].strip()
    if not clean:
        return None
    tf = normalize_chart_timeframe(timeframe)
    hours, bucket_minutes, limit = _TIMEFRAME_SPECS[tf]
    rc = build_redis_client()
    if rc is None:
        return None
    from tinvest_signal_engine.domain.futures_expiration import (
        resolve_front_month_instrument,
        tickers_refer_to_same_instrument,
    )

    prices = _load_dict(rc, "market:moex:prices")
    levels = _load_dict(rc, "market:moex:levels")
    regime = RedisMarketRegimeStore(rc).load_regime()
    profile = RedisTraderProfileStore(rc).load()

    resolved_inst = resolve_front_month_instrument(clean, available_keys=prices)
    query_ticker = resolved_inst.split("_")[0] if resolved_inst else clean

    inst_id = ""
    rows: list[dict[str, Any]] = []
    adapter = _build_ch_adapter()
    if adapter is not None:
        try:
            inst_id, rows = adapter.fetch_intraday_series(
                query_ticker, hours=hours, bucket_minutes=bucket_minutes, limit=limit
            )
        finally:
            adapter.close()

    # Resolve Redis metadata
    matched_key = inst_id if inst_id in prices else (resolved_inst if resolved_inst in prices else "")
    p_rec = prices.get(matched_key, {})
    l_rec = levels.get(matched_key, {})

    points: list[IntradayPoint] = []
    bucket_dates: list[str] = []
    cum_px = 0.0
    spreads: list[float] = []
    for idx, r in enumerate(rows, start=1):
        px = float(r.get("close_px") or 0.0)
        if px <= 0:
            continue
        cum_px += float(r.get("avg_px") or px)
        ts_raw = str(r.get("bucket_utc") or "")
        label = ts_raw[11:16]
        d_str = ""
        try:
            dt = datetime.fromisoformat(ts_raw)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            dt_msk = dt + timedelta(hours=3)
            label = dt_msk.strftime("%H:%M")
            d_str = dt_msk.strftime("%d.%m")
        except Exception as exc:
            logger.debug("Chart bucket timestamp parse fallback: %s", exc)
        bucket_dates.append(d_str)
        points.append(
            IntradayPoint(
                label=label,
                price=px,
                vwap=cum_px / idx,
                high=float(r.get("high_px") or px),
                low=float(r.get("low_px") or px),
            )
        )
        sp = r.get("spread_bps")
        if sp is not None and float(sp) > 0:
            spreads.append(float(sp))

    last_px = float(points[-1].price) if points else float(p_rec.get("last") or 0.0)
    if last_px <= 0:
        return None
    prev_close_val = float(l_rec["prev_close"]) if l_rec.get("prev_close") else None
    if prev_close_val and prev_close_val > 0:
        chg_pct = ((last_px - prev_close_val) / prev_close_val) * 100.0
    elif len(points) >= 2 and points[0].price > 0:
        chg_pct = ((points[-1].price - points[0].price) / points[0].price) * 100.0
    else:
        chg_pct = float(p_rec.get("change_pct") or 0.0)

    if abs(chg_pct) < 0.005:
        chg_pct = 0.0

    period_label = ""
    if points:
        d_first = bucket_dates[0] if bucket_dates else ""
        d_last = bucket_dates[-1] if bucket_dates else ""
        if d_first and d_last and d_first != d_last:
            period_label = f"{d_first} {points[0].label}–{d_last} {points[-1].label} МСК"
        elif d_last:
            period_label = f"{d_last}, {points[0].label}–{points[-1].label} МСК"
        else:
            period_label = f"{points[0].label}–{points[-1].label} МСК"

    resolved_ticker = matched_key.split("_")[0] if matched_key else clean
    pos = next(
        (
            p for p in profile.positions
            if p.ticker in {resolved_ticker, clean}
            or tickers_refer_to_same_instrument(p.ticker, resolved_ticker)
        ),
        None,
    )
    pos_pnl = None
    if pos is not None and pos.entry_price > 0:
        pos_pnl = ((last_px - pos.entry_price) / pos.entry_price) * 100.0 * (1.0 if pos.side == "long" else -1.0)

    from tinvest_signal_engine.adapters.redis_price_alerts import RedisPriceAlertStore

    alert_prices = tuple(
        float(a.target_price)
        for a in RedisPriceAlertStore(rc).load()
        if a.target_price is not None
        and (
            a.ticker in {resolved_ticker, clean}
            or tickers_refer_to_same_instrument(a.ticker, resolved_ticker)
        )
    )

    series = IntradayChartSeries(
        ticker=resolved_ticker,
        instrument_id=matched_key or clean,
        points=tuple(points),
        last_price=last_px,
        change_pct=chg_pct,
        pdh=float(l_rec["pdh"]) if l_rec.get("pdh") else None,
        pdl=float(l_rec["pdl"]) if l_rec.get("pdl") else None,
        prev_close=prev_close_val,
        spread_bps=(sum(spreads) / len(spreads)) if spreads else None,
        session_label=format_session_phase_ru(regime.session_phase.value) if regime else "MOEX",
        period_label=period_label,
        display_name=resolve_ticker_name_ru(resolved_ticker),
        position_side=pos.side if pos else None,
        position_entry=pos.entry_price if pos else None,
        position_pnl_pct=pos_pnl,
        alert_prices=alert_prices,
    )
    png = render_ticker_chart_png(series)
    caption = f"<b>{html.escape(series.ticker)}</b>"
    if series.display_name:
        caption += f" ({html.escape(series.display_name)})"
    caption += f" · <code>{last_px:g}</code> ({_fmt_cap_pct(chg_pct)})"
    if period_label:
        caption += f"\n{html.escape(period_label)}"
    if pos_pnl is not None and pos is not None:
        side_ru = "ЛОНГ" if pos.side == "long" else "ШОРТ"
        caption += f" · Позиция {side_ru} {_fmt_cap_pct(pos_pnl)}"
    return png, caption, build_chart_action_keyboard(series.ticker, active_tf=tf)


def build_heatmap_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    if not prices:
        return None
    regime = RedisMarketRegimeStore(rc).load_regime()
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    hm = build_sector_heatmap(
        prices,
        session_label=regime.session_phase.value if regime else "MOEX",
        updated_label=now_msk,
    )
    png = render_moex_heatmap_png(hm)
    caption = f"<b>Карта MOEX</b> · ▲ {hm.advancing} / ▼ {hm.declining} ({hm.total_instruments} инстр.)"
    return png, caption, build_heatmap_sector_keyboard()


def build_market_pulse_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    rc = build_redis_client()
    if rc is None:
        return None
    rstore = RedisMarketRegimeStore(rc)
    regime = rstore.load_regime()
    quotes = rstore.load_global_quotes()
    by_sym = {q.symbol: q for q in quotes}
    from tinvest_signal_engine.domain.news_intelligence import clean_news_headline
    from tinvest_signal_engine.domain.telegram_commands import rank_diverse_news

    clusters = RedisNewsHubStore(rc).recent_clusters(limit=25, min_impact=50)
    sentiments = [c.sentiment for c in clusters]
    top_ranked = rank_diverse_news(clusters, limit=1, diversify=False) if clusters else []
    top_title = (
        clean_news_headline(str(getattr(top_ranked[0], "title", "")))
        if top_ranked
        else ""
    )
    now_msk_dt = datetime.now(tz=UTC) + timedelta(hours=3)
    now_msk = now_msk_dt.strftime("%H:%M МСК")
    is_weekend, basis_note = format_pulse_basis(now_msk_dt)
    pulse = compute_market_pulse_data(
        session_label=regime.session_phase.value if regime else "MOEX",
        imoex_change_pct=regime.imoex_change_pct if regime else None,
        rub_change_pct=regime.rub_change_pct if regime else None,
        breadth_ratio=regime.breadth_advancing_ratio if regime else None,
        brent_change_pct=by_sym["BZ=F"].change_pct if "BZ=F" in by_sym else None,
        gold_change_pct=by_sym["GC=F"].change_pct if "GC=F" in by_sym else None,
        news_sentiments=sentiments,
        top_headline=top_title,
        updated_label=now_msk,
        is_weekend=is_weekend,
        data_basis_note=basis_note,
    )
    png = render_market_pulse_png(pulse)
    caption = f"<b>Пульс MOEX: {pulse.score}/100 ({pulse.mood_label})</b>"
    if is_weekend:
        caption += f"\n<i>{html.escape(basis_note)}</i>"
    else:
        caption += f" · {pulse.persona_title}"
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )
    kb = build_visual_cross_nav_keyboard([
        ("🧭 Ширина", "nav:breadth"),
        ("🗺 Карта", "nav:heatmap"),
        ("🔥 Лидеры", "nav:leaders"),
    ])
    return png, caption, kb


def build_journal_equity_card(days: int = 30) -> tuple[bytes, str, dict[str, object] | None] | None:
    from tinvest_signal_engine.adapters.redis_trade_journal import (
        RedisTradeJournalStore,
    )
    from tinvest_signal_engine.adapters.visual_cards import render_equity_curve_png
    from tinvest_signal_engine.domain.chart_models import EquityCurveData
    from tinvest_signal_engine.domain.trade_journal import compute_journal_stats

    rc = build_redis_client()
    if rc is None:
        return None
    trades = RedisTradeJournalStore(rc).load()
    stats = compute_journal_stats(trades, days=days)
    filtered = stats.get("trades") or []
    if len(filtered) < 2:  # type: ignore[arg-type]
        return None
    vals = [100.0]
    labels = ["Старт"]
    for i, t in enumerate(filtered, start=1):  # type: ignore[var-annotated]
        vals.append(round(vals[-1] * (1.0 + t.pnl_pct / 100.0), 2))
        labels.append(f"#{i}")
    eq = EquityCurveData(
        title=f"Дневник сделок ({days} дн.)",
        subtitle=f"{len(filtered)} закрытых сделок · нормализовано к 100",
        labels=tuple(labels),
        values=tuple(vals),
        unit="%",
        summary_stats=(
            ("Сделок", str(stats["count"])),
            ("Точность", f"{float(stats['win_rate']):.0f}%"),  # type: ignore[arg-type]
            ("Итог", _fmt_cap_pct(float(stats["total_pct"]))),  # type: ignore[arg-type]
            ("PF", f"{float(stats['profit_factor']):.2f}"),  # type: ignore[arg-type]
        ),
    )
    return render_equity_curve_png(eq), f"<b>Дневник сделок ({days} дн.)</b>", None


def build_whatif_card(
    *,
    amount_rub: float = 300_000.0,
    days: int = 14,
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build real-data 'What If I Traded All Signals?' PNG equity curve from Postgres."""
    from tinvest_signal_engine.adapters.visual_cards import render_equity_curve_png
    from tinvest_signal_engine.domain.whatif_simulator import (
        SignalTradeOutcome,
        simulate_whatif_equity,
    )

    win_days = max(1, min(90, int(days)))
    rows: list[SignalTradeOutcome] = []
    obs = _load_channel_perf_observations(days=win_days)
    if obs:
        rows = [
            SignalTradeOutcome(
                ticker=o.ticker,
                signal_type=o.signal_type,
                return_pct=o.best_return_pct,
            )
            for o in obs
        ]
    if not rows:
        try:
            from psycopg import connect

            from tinvest_signal_engine.config import RuntimeSettings

            settings = RuntimeSettings.from_env(service_name="delivery_worker")
            conn = connect(
                host=settings.postgres_host,
                port=settings.postgres_port,
                dbname=settings.postgres_database,
                user=settings.postgres_username,
                password=settings.postgres_password,
                connect_timeout=4,
            )
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT ms.ticker, ms.signal_type, max(so.metric_value) AS best_bps
                        FROM market_signals ms
                        JOIN signal_outcomes so ON so.signal_id = ms.signal_id
                        JOIN delivery_outbox d ON d.signal_id = ms.signal_id AND d.status = 'delivered'
                        WHERE ms.detected_at >= now() - (%s * INTERVAL '1 day')
                          AND so.status = 'ready'
                          AND so.expectation_family = 'directional'
                          AND so.metric_name = 'cost_adjusted_signed_return'
                          AND so.metric_value IS NOT NULL
                        GROUP BY ms.signal_id, ms.ticker, ms.signal_type, ms.detected_at
                        ORDER BY ms.detected_at ASC
                        LIMIT 200
                        """,
                        (win_days,),
                    )
                    for ticker, sig_type, best_bps in cur.fetchall():
                        if best_bps is None:
                            continue
                        rows.append(
                            SignalTradeOutcome(
                                ticker=str(ticker),
                                signal_type=str(sig_type),
                                return_pct=float(best_bps) / 100.0,
                            )
                        )
            finally:
                conn.close()
        except Exception as exc:
            logger.debug("Postgres candle history query fallback: %s", exc)

    if len(rows) < 2:
        return None
    eq = simulate_whatif_equity(rows, initial_capital_rub=amount_rub, days=win_days)
    png = render_equity_curve_png(eq)
    end_val = eq.values[-1]
    ret = ((end_val - amount_rub) / amount_rub) * 100.0 if amount_rub > 0 else 0.0
    start_fmt = f"{amount_rub:,.0f}".replace(",", " ")
    end_fmt = f"{end_val:,.0f}".replace(",", " ")
    caption = (
        f"<b>What-If ({days} дн.)</b>: <code>{start_fmt} ₽</code> → "
        f"<b>{end_fmt} ₽</b> ({_fmt_cap_pct_1(ret)}, {len(rows)} {_ru_plural(len(rows), 'сигнал', 'сигнала', 'сигналов')}, комиссия 0.08% круг)"
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )
    kb = build_visual_cross_nav_keyboard([
        ("🎯 Типы", "nav:types"),
        ("⏰ Часы", "nav:hours"),
        ("📆 Дни", "nav:weekdays"),
    ])
    return png, caption, kb


def build_weekly_scorecard_card(
    *,
    user_id: str,
    user_name: str,
) -> tuple[bytes, str, dict[str, object] | None] | None:
    from tinvest_signal_engine.adapters.redis_market_games import RedisMarketGamesStore
    from tinvest_signal_engine.adapters.redis_paper_trading import (
        RedisPaperTradingStore,
    )
    from tinvest_signal_engine.adapters.redis_price_alerts import RedisPriceAlertStore
    from tinvest_signal_engine.adapters.redis_trade_journal import (
        RedisTradeJournalStore,
    )
    from tinvest_signal_engine.adapters.visual_cards import render_weekly_scorecard_png
    from tinvest_signal_engine.domain.paper_trading import STARTING_CASH_RUB
    from tinvest_signal_engine.domain.trade_journal import compute_journal_stats
    from tinvest_signal_engine.domain.weekly_scorecard import (
        WeeklyScorecardData,
        build_weekly_verdict,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    profile = RedisTraderProfileStore(rc).load()
    alerts = RedisPriceAlertStore(rc).load()
    j_stats = compute_journal_stats(RedisTradeJournalStore(rc).load(), days=7)
    j_cnt = int(j_stats["count"])  # type: ignore[arg-type]
    j_wr = float(j_stats.get("win_rate") or 0.0)
    j_tot = float(j_stats.get("total_pct") or 0.0)

    pstore = RedisPaperTradingStore(rc)
    all_accs = pstore.load_all()
    acc = all_accs.get(str(user_id))
    if acc is not None:
        eq = acc.equity_rub(prices)
        p_ret = ((eq - STARTING_CASH_RUB) / STARTING_CASH_RUB) * 100.0
        ranked = sorted(all_accs.values(), key=lambda a: a.equity_rub(prices), reverse=True)
        rank = next((i + 1 for i, a in enumerate(ranked) if a.user_id == str(user_id)), len(ranked))
        rank_lbl = f"место {rank}/{len(ranked)} в Paper"
    else:
        eq = STARTING_CASH_RUB
        p_ret = 0.0
        rank_lbl = "старт в Paper"

    sc = RedisMarketGamesStore(rc).load_scores().get(user_id) or {}
    q_ok = int(sc.get("quiz_ok") or 0)
    q_tot = int(sc.get("quiz_total") or 0)
    q_acc = (q_ok / q_tot) * 100.0 if q_tot > 0 else 0.0
    pts = int(sc.get("points") or 0)
    streak = int(sc.get("streak") or 0)

    now_msk = datetime.now(tz=UTC) + timedelta(hours=3)
    start_msk = now_msk - timedelta(days=7)
    period = f"{start_msk:%d.%m} – {now_msk:%d.%m.%Y}"
    verdict = build_weekly_verdict(
        journal_trades=j_cnt,
        journal_win_rate_pct=j_wr,
        journal_total_pct=j_tot,
        paper_return_pct=p_ret,
        game_points=pts,
    )
    card_data = WeeklyScorecardData(
        user_name=user_name,
        period_label=period,
        journal_trades=j_cnt,
        journal_win_rate_pct=j_wr,
        journal_total_pct=j_tot,
        paper_equity_rub=eq,
        paper_return_pct=p_ret,
        paper_rank_label=rank_lbl,
        game_points=pts,
        quiz_accuracy_pct=q_acc,
        bet_streak=streak,
        active_alerts=len(alerts),
        watchlist_count=len(profile.watchlist),
        verdict_line=verdict,
    )
    png = render_weekly_scorecard_png(card_data)
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )
    kb = build_visual_cross_nav_keyboard([
        ("📒 Дневник", "nav:journal"),
        ("💼 Портфель", "nav:portfolio"),
        ("🧪 Стресс", "nav:stress"),
    ])
    return png, f"<b>Ваша неделя ({period})</b> · {verdict}", kb


def build_compare_chart_card(
    ticker_a: str,
    ticker_b: str,
    *,
    timeframe: str = "1d",
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build normalized dual-ticker light fintech comparison PNG (/compare A B)."""
    from tinvest_signal_engine.adapters.visual_cards import render_compare_chart_png
    from tinvest_signal_engine.domain.chart_models import build_compare_chart_data
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_compare_action_keyboard,
    )

    ta = (ticker_a or "").upper().split("_")[0].strip()
    tb = (ticker_b or "").upper().split("_")[0].strip()
    if not ta or not tb:
        return None
    tf = normalize_chart_timeframe(timeframe)
    hours, bucket_minutes, limit = _TIMEFRAME_SPECS[tf]
    rc = build_redis_client()
    regime = RedisMarketRegimeStore(rc).load_regime() if rc is not None else None
    prices = _load_dict(rc, "market:moex:prices") if rc is not None else {}
    from tinvest_signal_engine.domain.futures_expiration import (
        resolve_front_month_instrument,
    )
    qa = resolve_front_month_instrument(ta, available_keys=prices).split("_")[0] or ta
    qb = resolve_front_month_instrument(tb, available_keys=prices).split("_")[0] or tb
    adapter = _build_ch_adapter()
    if adapter is None:
        return None
    try:
        fetched = _fetch_intraday_series_batch(
            adapter, (qa, qb), hours=hours, bucket_minutes=bucket_minutes, limit=limit
        )
        inst_a, rows_a = fetched.get(qa, (qa, []))
        inst_b, rows_b = fetched.get(qb, (qb, []))
    finally:
        adapter.close()

    def _to_pts(rows: list[dict[str, Any]]) -> tuple[list[tuple[str, float]], list[str]]:
        pts: list[tuple[str, float]] = []
        dates: list[str] = []
        for r in rows:
            px = float(r.get("close_px") or 0.0)
            if px <= 0:
                continue
            ts_raw = str(r.get("bucket_utc") or "")
            label = ts_raw[11:16]
            d_str = ""
            try:
                dt = datetime.fromisoformat(ts_raw)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=UTC)
                dt_msk = dt + timedelta(hours=3)
                label = dt_msk.strftime("%H:%M")
                d_str = dt_msk.strftime("%d.%m")
            except Exception as exc:
                logger.debug("Compare series timestamp parse fallback: %s", exc)
            pts.append((label, px))
            dates.append(d_str)
        return pts, dates

    pts_a, dates_a = _to_pts(rows_a)
    pts_b, dates_b = _to_pts(rows_b)
    all_dates = [d for d in (*dates_a, *dates_b) if d]
    multi_day = len(set(all_dates)) > 1
    if multi_day:
        pts_a = [(f"{d} {lbl}" if d else lbl, px) for (lbl, px), d in zip(pts_a, dates_a, strict=True)]
        pts_b = [(f"{d} {lbl}" if d else lbl, px) for (lbl, px), d in zip(pts_b, dates_b, strict=True)]
    period_label = ""
    if pts_a:
        d_last = dates_a[-1]
        if multi_day:
            period_label = f"{pts_a[0][0]}–{pts_a[-1][0]} МСК"
        elif d_last:
            period_label = f"{d_last}, {pts_a[0][0]}–{pts_a[-1][0]} МСК"
        else:
            period_label = f"{pts_a[0][0]}–{pts_a[-1][0]} МСК"

    resolved_a = inst_a.split("_")[0] if inst_a else ta
    resolved_b = inst_b.split("_")[0] if inst_b else tb
    data = build_compare_chart_data(
        resolved_a,
        pts_a,
        resolved_b,
        pts_b,
        session_label=format_session_phase_ru(regime.session_phase.value) if regime else "MOEX",
        period_label=period_label,
    )
    if data is None:
        return None
    png = render_compare_chart_png(data)
    corr_txt = f", корр. {_fmt_cap_num(data.correlation)}" if data.correlation is not None else ""
    esc_a = html.escape(data.ticker_a)
    esc_b = html.escape(data.ticker_b)
    caption = (
        f"<b>{esc_a} vs {esc_b}</b> · "
        f"{esc_a} {_fmt_cap_pct(data.change_a)} / {esc_b} {_fmt_cap_pct(data.change_b)} "
        f"(разница {_fmt_cap_pct(data.spread_pct)}{corr_txt})"
    )
    return png, caption, build_compare_action_keyboard(data.ticker_a, data.ticker_b, active_tf=tf)


def build_recap_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """On-demand /recap heatmap PNG + daily summary reusing evening_recap_worker (0 LLM tokens)."""
    from tinvest_signal_engine.adapters.redis_paper_trading import (
        RedisPaperTradingStore,
    )
    from tinvest_signal_engine.domain.paper_trading import STARTING_CASH_RUB
    from tinvest_signal_engine.services.evening_recap_worker import (
        _fetch_today_signal_count,
        build_evening_recap_payload,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    levels = _load_dict(rc, "market:moex:levels")
    from tinvest_signal_engine.domain.news_intelligence import clean_news_headline
    from tinvest_signal_engine.domain.telegram_commands import rank_diverse_news

    clusters = RedisNewsHubStore(rc).recent_clusters(limit=30, min_impact=55)
    diverse_clusters = rank_diverse_news(
        clusters,
        limit=2,
        max_per_lead=1,
        max_per_category=1,
    )
    news_titles = [clean_news_headline(str(getattr(c, "title", ""))) for c in diverse_clusters[:2]]
    paper_leader = ""
    try:
        accs = RedisPaperTradingStore(rc).load_all()
        if accs and prices:
            best = max(accs.values(), key=lambda a: a.equity_rub(prices))
            if best.trades_closed > 0 or best.positions:
                ret = ((best.equity_rub(prices) - STARTING_CASH_RUB) / STARTING_CASH_RUB) * 100.0
                paper_leader = f"{best.user_name} ({_fmt_cap_pct(ret)})"
    except Exception:
        paper_leader = ""
    png, caption = build_evening_recap_payload(
        prices=prices,
        levels=levels,
        news_titles=news_titles,
        delivered_today=_fetch_today_signal_count(),
        paper_leader=paper_leader,
    )
    if png is None:
        return None
    return png, caption, build_heatmap_sector_keyboard()


def fetch_recent_delivered_signals(*, limit: int = 5, ticker: str | None = None):
    """Fetch last N delivered trading signals from Postgres with best directional outcome (% from bps)."""
    from tinvest_signal_engine.domain.recent_signals_view import (
        INFORMATIONAL_SIGNAL_TYPES,
        RecentDeliveredSignal,
        infer_signal_direction,
    )

    cap = max(1, min(10, int(limit)))
    t_filter = (ticker or "").upper().split("_")[0].strip()
    try:
        from psycopg import connect

        from tinvest_signal_engine.config import RuntimeSettings

        settings = RuntimeSettings.from_env(service_name="delivery_worker")
        conn = connect(
            host=settings.postgres_host,
            port=settings.postgres_port,
            dbname=settings.postgres_database,
            user=settings.postgres_username,
            password=settings.postgres_password,
            connect_timeout=4,
        )
        try:
            with conn.cursor() as cur:
                where_sql = "WHERE o.status = 'delivered' AND NOT (ms.signal_type = ANY(%s))"
                params: list[Any] = [sorted(INFORMATIONAL_SIGNAL_TYPES)]
                if t_filter:
                    from tinvest_signal_engine.domain.futures_expiration import (
                        resolve_front_month_instrument,
                    )

                    rc_flt = build_redis_client()
                    prices_flt = _load_dict(rc_flt, "market:moex:prices") if rc_flt is not None else {}
                    resolved_flt = resolve_front_month_instrument(
                        t_filter, available_keys=prices_flt
                    ).split("_")[0].upper()
                    t_candidates = sorted({t_filter, resolved_flt} - {""})
                    where_sql += " AND upper(ms.ticker) = ANY(%s)"
                    params.append(t_candidates)
                params.append(cap)
                cur.execute(
                    f"""
                    SELECT
                        o.signal_id,
                        ms.ticker,
                        ms.signal_type,
                        COALESCE(ms.payload_json->>'direction', '') AS direction,
                        ms.payload_json->>'delta_obi' AS delta_obi,
                        COALESCE(ms.payload_json->>'summary_ru', ms.summary, '') AS summary_ru,
                        o.delivered_at
                    FROM delivery_outbox o
                    JOIN market_signals ms ON ms.signal_id = o.signal_id
                    {where_sql}
                    ORDER BY o.delivered_at DESC
                    LIMIT %s
                    """,
                    tuple(params),
                )
                rows = cur.fetchall()
                if not rows:
                    return []
                sig_ids = [r[0] for r in rows]
                outcomes_map: dict[str, float] = {}
                cur.execute(
                    """
                    SELECT signal_id, max(metric_value) AS best_bps
                    FROM signal_outcomes
                    WHERE signal_id = ANY(%s)
                      AND status = 'ready'
                      AND expectation_family = 'directional'
                      AND metric_name = 'cost_adjusted_signed_return'
                      AND metric_value IS NOT NULL
                    GROUP BY signal_id
                    """,
                    (sig_ids,),
                )
                for sid, best_bps in cur.fetchall():
                    if best_bps is not None:
                        outcomes_map[str(sid)] = float(best_bps) / 100.0
                try:
                    for obs in _load_channel_perf_observations(days=7):
                        if obs.signal_id:
                            outcomes_map[str(obs.signal_id)] = float(obs.best_return_pct)
                except Exception as exc:
                    logger.debug("Channel performance outcomes map fallback: %s", exc)
                out: list[RecentDeliveredSignal] = []
                for sid, tkr, sig_type, direction, delta_obi_raw, summary_ru, delivered_at in rows:
                    ts_lbl = ""
                    if delivered_at is not None:
                        dt = delivered_at
                        if dt.tzinfo is None:
                            dt = dt.replace(tzinfo=UTC)
                        dt_msk = dt.astimezone(timezone(timedelta(hours=3)))
                        ts_lbl = dt_msk.strftime("%d.%m %H:%M МСК")
                    d_obi: float | None = None
                    if delta_obi_raw is not None:
                        try:
                            d_obi = float(delta_obi_raw)
                        except (TypeError, ValueError):
                            d_obi = None
                    inferred_dir = infer_signal_direction(
                        str(sig_type or ""),
                        explicit_direction=str(direction or ""),
                        delta_obi=d_obi,
                        summary_ru=str(summary_ru or ""),
                    )
                    out.append(
                        RecentDeliveredSignal(
                            ticker=str(tkr or "").upper(),
                            signal_type=str(sig_type or ""),
                            direction=inferred_dir,
                            delivered_at_msk=ts_lbl,
                            best_return_pct=outcomes_map.get(str(sid)),
                            summary=str(summary_ru or "")[:120],
                        )
                    )
                return out
        finally:
            conn.close()
    except Exception:
        return []


def _format_date_span_ru(dates: Sequence[date]) -> str:
    """Format unique chronological date objects as 'DD.MM' or 'DD.MM–DD.MM' across year boundaries."""
    unique_dates = sorted(set(dates))
    if not unique_dates:
        return ""
    if len(unique_dates) == 1:
        return unique_dates[0].strftime("%d.%m")
    return f"{unique_dates[0].strftime('%d.%m')}–{unique_dates[-1].strftime('%d.%m')}"


def build_correlation_matrix_card(
    tickers: tuple[str, ...] | list[str] = (),
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build 1080x760 light fintech MOEX correlation matrix PNG (/corr [T1 T2 ...])."""
    from tinvest_signal_engine.adapters.visual_cards import (
        render_correlation_matrix_png,
    )
    from tinvest_signal_engine.domain.chart_models import build_correlation_matrix

    default_anchors = ("SBER", "GAZP", "LKOH", "GMKN", "PLZL", "YDEX")
    cleaned: list[str] = []
    for raw in tickers:
        t = (raw or "").upper().split("_")[0].strip()
        if t and t not in cleaned:
            cleaned.append(t)
        if len(cleaned) >= 6:
            break
    if len(cleaned) < 2:
        cleaned = list(default_anchors)

    rc = build_redis_client()
    regime = RedisMarketRegimeStore(rc).load_regime() if rc is not None else None
    prices = _load_dict(rc, "market:moex:prices") if rc is not None else {}
    from tinvest_signal_engine.domain.futures_expiration import (
        resolve_front_month_instrument,
    )
    resolved_list: list[str] = []
    for t in cleaned:
        qt = resolve_front_month_instrument(t, available_keys=prices).split("_")[0] or t
        if qt not in resolved_list:
            resolved_list.append(qt)
    adapter = _build_ch_adapter()
    if adapter is None:
        return None
    series_map: dict[str, list[tuple[str, float]]] = {}
    all_dates: list[date] = []
    try:
        fetched = _fetch_intraday_series_batch(
            adapter,
            resolved_list,
            hours=72,
            bucket_minutes=30,
            limit=120,
        )
        for qt in resolved_list:
            inst, rows = fetched[qt]
            pts: list[tuple[str, float]] = []
            for r in rows:
                px = float(r.get("close_px") or 0.0)
                if px <= 0:
                    continue
                ts_raw = str(r.get("bucket_utc") or "")
                key = ts_raw
                try:
                    dt = datetime.fromisoformat(ts_raw)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=UTC)
                    dt_msk = dt + timedelta(hours=3)
                    key = dt_msk.strftime("%d.%m %H:%M")
                    all_dates.append(dt_msk.date())
                except Exception as exc:
                    logger.debug("Parity series timestamp parse fallback: %s", exc)
                pts.append((key, px))
            if len(pts) >= 4:
                resolved = (inst.split("_")[0] if inst else qt).upper()
                series_map[resolved] = pts
    finally:
        adapter.close()

    if len(series_map) < 2:
        return None
    period_label = _format_date_span_ru(all_dates)
    data = build_correlation_matrix(
        series_map,
        period_label=period_label,
        session_label=format_session_phase_ru(regime.session_phase.value) if regime else "MOEX",
    )
    if data is None:
        return None
    png = render_correlation_matrix_png(data)
    parts = [f"<b>Корреляция MOEX</b> ({', '.join(data.tickers)})"]
    if data.strongest_pair is not None:
        sa, sb, sc = data.strongest_pair
        parts.append(f"Сильная связь: {sa}↔{sb} ({_fmt_cap_num(sc)})")
    if data.weakest_pair is not None:
        wa, wb, wc = data.weakest_pair
        parts.append(f"Хедж: {wa}↔{wb} ({_fmt_cap_num(wc)})")
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )
    kb = build_visual_cross_nav_keyboard([
        ("📐 Спреды", "nav:topspreads"),
        ("⚖️ Обычка/Преф", "nav:pairs"),
        ("📊 Секторы", "nav:sectors"),
    ])
    return png, " · ".join(parts), kb


def build_sector_bars_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build 1080x680 diverging sector performance bar chart PNG (/sectors)."""
    from tinvest_signal_engine.adapters.visual_cards import render_sector_bars_png
    from tinvest_signal_engine.domain.chart_models import build_sector_performance

    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    if not prices:
        return None
    regime = RedisMarketRegimeStore(rc).load_regime()
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    data = build_sector_performance(
        prices,
        session_label=regime.session_phase.value if regime else "MOEX",
        updated_label=now_msk,
    )
    if data is None:
        return None
    png = render_sector_bars_png(data)
    best = data.bars[0]
    worst = data.bars[-1]
    best_lbl = "Устойчивее" if best.avg_change_pct < 0 else "Лидер"
    caption = (
        f"<b>Секторы MOEX</b> · {best_lbl}: {best.name} ({_fmt_cap_pct(best.avg_change_pct)}) · "
        f"Слабее: {worst.name} ({_fmt_cap_pct(worst.avg_change_pct)})"
    )
    return png, caption, build_heatmap_sector_keyboard()


def _assemble_ticker_snapshot_data(ticker: str):
    """Assemble TickerSnapshotData from Redis/Postgres for /snap HTML & PNG renderers."""
    from tinvest_signal_engine.adapters.redis_price_alerts import RedisPriceAlertStore
    from tinvest_signal_engine.domain.chart_models import resolve_ticker_industry_ru
    from tinvest_signal_engine.domain.ticker_snapshot import (
        TickerSnapshotData,
        format_snap_usage_html,
    )

    clean = (ticker or "").upper().split("_")[0].strip()
    if not clean:
        return None, format_snap_usage_html()
    rc = build_redis_client()
    if rc is None:
        return None, "Redis временно недоступен."
    from tinvest_signal_engine.domain.futures_expiration import (
        resolve_front_month_instrument,
        tickers_refer_to_same_instrument,
    )

    prices = _load_dict(rc, "market:moex:prices")
    levels = _load_dict(rc, "market:moex:levels")
    cand = resolve_front_month_instrument(clean, available_keys=prices)
    matched = cand if cand in prices else ""
    if not matched:
        return None, f"Не найдена актуальная цена для <code>{html.escape(clean)}</code>."
    resolved = matched.split("_")[0]
    p_rec = prices.get(matched) or {}
    l_rec = levels.get(matched) or {}
    last_px = float(p_rec.get("last") or 0.0)
    if last_px <= 0:
        return None, f"Не найдена актуальная цена для <code>{html.escape(resolved)}</code>."

    regime = RedisMarketRegimeStore(rc).load_regime()
    profile = RedisTraderProfileStore(rc).load()
    alerts = RedisPriceAlertStore(rc).load()
    cls = matched.split("_")[1] if "_" in matched else ""
    sector = resolve_ticker_industry_ru(resolved, cls)

    pos = next(
        (
            p for p in profile.positions
            if p.ticker in {resolved, clean}
            or tickers_refer_to_same_instrument(p.ticker, resolved)
        ),
        None,
    )
    pos_pnl = None
    if pos is not None and pos.entry_price > 0:
        pos_pnl = ((last_px - pos.entry_price) / pos.entry_price) * 100.0 * (1.0 if pos.side == "long" else -1.0)

    a_sums = tuple(
        (f"≥{a.target_price:g}" if a.condition == "gt" and a.target_price is not None
         else f"≤{a.target_price:g}" if a.condition == "lt" and a.target_price is not None
         else a.condition.upper())
        for a in alerts
        if a.ticker in {resolved, clean} or tickers_refer_to_same_instrument(a.ticker, resolved)
    )

    from tinvest_signal_engine.domain.news_intelligence import (
        clean_news_headline,
        cluster_matches_ticker,
    )
    from tinvest_signal_engine.domain.telegram_commands import rank_diverse_news

    news_items: list[tuple[str, str]] = []
    try:
        matched_news = [
            c
            for c in RedisNewsHubStore(rc).recent_clusters(limit=100, min_impact=30)
            if cluster_matches_ticker(c.tickers or (), resolved)
            or cluster_matches_ticker(c.tickers or (), clean)
        ]
        top_matched = rank_diverse_news(
            matched_news,
            limit=2,
            max_per_lead=1,
            max_per_category=2,
        )
        news_items = [(c.sentiment, clean_news_headline(c.title)) for c in top_matched[:2]]  # type: ignore[attr-defined]
    except Exception as exc:
        logger.debug("Ticker snapshot news lookup fallback: %s", exc)

    recent_sigs = tuple(fetch_recent_delivered_signals(limit=2, ticker=resolved))
    snap = TickerSnapshotData(
        ticker=resolved,
        display_name=resolve_ticker_name_ru(resolved),
        sector=sector,
        last_price=last_px,
        change_pct=float(p_rec.get("change_pct") or 0.0),
        change_5m_pct=float(p_rec.get("change_5m_pct") or 0.0),
        pdh=float(l_rec["pdh"]) if l_rec.get("pdh") else None,
        pdl=float(l_rec["pdl"]) if l_rec.get("pdl") else None,
        prev_close=float(l_rec["prev_close"]) if l_rec.get("prev_close") else None,
        in_watchlist=any(
            w in (resolved, clean) or tickers_refer_to_same_instrument(w, resolved)
            for w in profile.watchlist
        ),
        position_side=pos.side if pos else None,
        position_entry=pos.entry_price if pos else None,
        position_pnl_pct=pos_pnl,
        alert_summaries=a_sums,
        recent_news=tuple(news_items),
        recent_signals=recent_sigs,
        session_label=format_session_phase_ru(regime.session_phase.value) if regime else "MOEX",
    )
    return snap, resolved


def build_ticker_snapshot_html(ticker: str) -> tuple[str, str | None]:
    """Assemble zero-token 1-screen dossier HTML + resolved ticker for /snap <TICKER>."""
    from tinvest_signal_engine.domain.ticker_snapshot import format_ticker_snapshot_html

    snap, err_or_resolved = _assemble_ticker_snapshot_data(ticker)
    if snap is None:
        return err_or_resolved, None
    return format_ticker_snapshot_html(snap), err_or_resolved


def build_ticker_snapshot_card(ticker: str) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech 1-screen executive ticker dossier PNG card for /snap <TICKER>."""
    from tinvest_signal_engine.adapters.visual_cards import render_ticker_snapshot_png
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_signal_action_keyboard,
    )

    snap, _ = _assemble_ticker_snapshot_data(ticker)
    if snap is None:
        return None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_ticker_snapshot_png(snap, updated_label=now_msk)
    disp = f" ({html.escape(snap.display_name)})" if snap.display_name else ""
    caption = (
        f"📌 <b>{html.escape(snap.ticker)}</b>{disp} · <code>{snap.last_price:g}</code> "
        f"(<b>{_fmt_cap_pct(snap.change_pct)}</b>, 5м {_fmt_cap_pct(snap.change_5m_pct)}) · {html.escape(snap.sector)}"
    )
    return png, caption, build_signal_action_keyboard(snap.ticker)


_OBS_FRESH_TTL_SECONDS = 600.0
_OBS_REDIS_TTL_SECONDS = 86_400
_OBS_SWR_LOCK = threading.Lock()
_OBS_SWR_IN_FLIGHT: set[int] = set()


def _fetch_and_cache_channel_perf_observations(
    *,
    win_days: int,
    rc: Any | None = None,
) -> list[Any]:
    cache_key = f"stats:channel_perf:obs:{win_days}d"
    try:
        from tinvest_signal_engine.adapters.channel_performance_sources import (
            ClickHouseForwardPriceSource,
            PostgresDeliveredSignalSource,
        )
        from tinvest_signal_engine.adapters.postgres_reliability import (
            connect_reliable_processing_store,
        )
        from tinvest_signal_engine.application.channel_performance import (
            GenerateChannelPerformanceReport,
        )
        from tinvest_signal_engine.config import RuntimeSettings

        settings = RuntimeSettings.from_env(service_name="delivery_worker")
        if settings.clickhouse_http_url:
            store = connect_reliable_processing_store(settings)
            price_source = ClickHouseForwardPriceSource(
                http_url=settings.clickhouse_http_url,
                database="signal_engine",
                username=settings.clickhouse_http_username,
                password=settings.clickhouse_http_password,
            )
            try:
                use_case = GenerateChannelPerformanceReport(
                    signal_source=PostgresDeliveredSignalSource(store.connection),
                    price_source=price_source,
                    publisher=None,
                )
                report = use_case.execute(
                    as_of=datetime.now(UTC),
                    lookback_days=win_days,
                    fallback_days=win_days,
                    send=False,
                    type_limit=50,
                )
                obs = list(report.observations)
                if obs:
                    try:
                        cache_rc = rc if rc is not None else build_redis_client()
                        if cache_rc is not None:
                            envelope = {
                                "ts": time.time(),
                                "obs": [
                                    {
                                        "signal_id": o.signal_id,
                                        "ticker": o.ticker,
                                        "instrument_id": o.instrument_id,
                                        "signal_type": o.signal_type,
                                        "direction": o.direction,
                                        "detected_at": o.detected_at.isoformat(),
                                        "entry_price": o.entry_price,
                                        "best_return_pct": o.best_return_pct,
                                        "best_horizon_seconds": o.best_horizon_seconds,
                                    }
                                    for o in obs
                                ],
                            }
                            cache_rc.setex(
                                cache_key,
                                _OBS_REDIS_TTL_SECONDS,
                                json.dumps(envelope, ensure_ascii=False),
                            )
                    except Exception as exc:
                        logger.debug("Channel performance Redis cache write fallback: %s", exc)
                    return obs
            finally:
                price_source.close()
                store.close()
    except Exception as exc:
        logger.debug("Channel performance observations load fallback: %s", exc)
    return []


def _schedule_obs_swr_refresh(win_days: int) -> None:
    with _OBS_SWR_LOCK:
        if win_days in _OBS_SWR_IN_FLIGHT:
            return
        _OBS_SWR_IN_FLIGHT.add(win_days)

    def _runner() -> None:
        try:
            _fetch_and_cache_channel_perf_observations(win_days=win_days)
        finally:
            with _OBS_SWR_LOCK:
                _OBS_SWR_IN_FLIGHT.discard(win_days)

    threading.Thread(
        target=_runner,
        name=f"obs-swr-{win_days}d",
        daemon=True,
    ).start()


def _decode_obs_envelope(
    cached_raw: Any,
    *,
    min_detected_at: datetime | None = None,
) -> tuple[list[Any], float | None]:
    """Decode Redis JSON observations envelope into SignalOutcomeObservation list."""
    from tinvest_signal_engine.domain.channel_performance import (
        SignalOutcomeObservation,
    )

    if not cached_raw:
        return [], None
    payload = json.loads(
        cached_raw.decode("utf-8") if isinstance(cached_raw, (bytes, bytearray)) else cached_raw
    )
    cached_ts: float | None = None
    raw_items: Any = None
    if isinstance(payload, dict) and isinstance(payload.get("obs"), list):
        raw_items = payload["obs"]
        try:
            cached_ts = float(payload.get("ts") or 0.0)
        except (TypeError, ValueError):
            cached_ts = 0.0
    elif isinstance(payload, list):
        raw_items = payload
        cached_ts = None

    if not isinstance(raw_items, list) or not raw_items:
        return [], cached_ts
    out: list[SignalOutcomeObservation] = []
    for item in raw_items:
        dt = datetime.fromisoformat(str(item["detected_at"]))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        if min_detected_at is not None and dt < min_detected_at:
            continue
        out.append(
            SignalOutcomeObservation(
                signal_id=str(item["signal_id"]),
                ticker=str(item["ticker"]),
                instrument_id=str(item["instrument_id"]),
                signal_type=str(item["signal_type"]),
                direction=str(item["direction"]),
                detected_at=dt,
                entry_price=float(item["entry_price"]),
                best_return_pct=float(item["best_return_pct"]),
                best_horizon_seconds=int(item.get("best_horizon_seconds") or 0),
            )
        )
    return out, cached_ts


def prewarm_channel_perf_caches(
    windows: tuple[int, ...] = (30, 14, 7),
) -> dict[int, int]:
    """Prewarm Redis SWR observation caches for key analytics windows."""
    rc = build_redis_client()
    counts: dict[int, int] = {}
    for w in windows:
        win = max(1, min(90, int(w)))
        obs = _fetch_and_cache_channel_perf_observations(win_days=win, rc=rc)
        counts[win] = len(obs)
    return counts


def _load_channel_perf_observations(*, days: int = 14) -> list[Any]:
    """Load evaluated delivered-signal observations via ChannelPerformance engine (SWR 10m fresh / 24h Redis)."""
    win_days = max(1, min(90, int(days)))
    cache_key = f"stats:channel_perf:obs:{win_days}d"
    rc = None

    try:
        rc = build_redis_client()
        if rc is not None:
            cached_raw = rc.get(cache_key)
            if cached_raw:
                out, cached_ts = _decode_obs_envelope(cached_raw)
                if out:
                    if cached_ts is None or (time.time() - cached_ts) >= _OBS_FRESH_TTL_SECONDS:
                        _schedule_obs_swr_refresh(win_days)
                    return out
            if win_days < 30:
                raw_30 = rc.get("stats:channel_perf:obs:30d")
                if raw_30:
                    cutoff = datetime.now(UTC) - timedelta(days=win_days)
                    sliced, _ = _decode_obs_envelope(raw_30, min_detected_at=cutoff)
                    if sliced:
                        _schedule_obs_swr_refresh(win_days)
                        return sliced
    except Exception:
        rc = None

    return _fetch_and_cache_channel_perf_observations(win_days=win_days, rc=rc)


def fetch_signal_type_stats(*, days: int = 7):
    """Aggregate evaluated delivered trading signals via shared ChannelPerformance observations."""
    from tinvest_signal_engine.domain.channel_performance import (
        aggregate_observations_by_type,
    )
    from tinvest_signal_engine.domain.recent_signals_view import (
        INFORMATIONAL_SIGNAL_TYPES,
    )
    from tinvest_signal_engine.domain.signal_stats_view import SignalTypeStatRow

    win_days = max(1, min(90, int(days)))
    obs = _load_channel_perf_observations(days=win_days)
    if obs:
        return [
            SignalTypeStatRow(
                signal_type=lbl,
                count=cnt,
                positive_count=pos_n,
                win_rate_pct=wr,
                avg_return_pct=avg_r,
                best_return_pct=best_r,
                best_ticker=best_t,
            )
            for lbl, cnt, pos_n, wr, avg_r, best_r, best_t in aggregate_observations_by_type(obs)
        ]

    try:
        from psycopg import connect

        from tinvest_signal_engine.config import RuntimeSettings

        settings = RuntimeSettings.from_env(service_name="delivery_worker")
        conn = connect(
            host=settings.postgres_host,
            port=settings.postgres_port,
            dbname=settings.postgres_database,
            user=settings.postgres_username,
            password=settings.postgres_password,
            connect_timeout=4,
        )
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT ms.signal_type, ms.ticker, max(so.metric_value) AS best_bps
                    FROM market_signals ms
                    JOIN signal_outcomes so ON so.signal_id = ms.signal_id
                    JOIN delivery_outbox d ON d.signal_id = ms.signal_id AND d.status = 'delivered'
                    WHERE ms.detected_at >= now() - (%s * INTERVAL '1 day')
                      AND NOT (ms.signal_type = ANY(%s))
                      AND so.status = 'ready'
                      AND so.expectation_family = 'directional'
                      AND so.metric_name = 'cost_adjusted_signed_return'
                      AND so.metric_value IS NOT NULL
                    GROUP BY ms.signal_id, ms.signal_type, ms.ticker
                    """,
                    (win_days, sorted(INFORMATIONAL_SIGNAL_TYPES)),
                )
                buckets: dict[str, list[tuple[str, float]]] = {}
                for sig_type, tkr, best_bps in cur.fetchall():
                    if best_bps is None:
                        continue
                    buckets.setdefault(str(sig_type), []).append((str(tkr or "").upper(), float(best_bps) / 100.0))
                rows: list[SignalTypeStatRow] = []
                for sig_type, items in buckets.items():
                    n = len(items)
                    pos_n = sum(1 for _, ret in items if ret > 0)
                    avg_ret = sum(ret for _, ret in items) / n if n > 0 else 0.0
                    best_t, best_r = max(items, key=lambda x: x[1])
                    rows.append(
                        SignalTypeStatRow(
                            signal_type=sig_type,
                            count=n,
                            positive_count=pos_n,
                            win_rate_pct=(pos_n / n) * 100.0 if n > 0 else 0.0,
                            avg_return_pct=avg_ret,
                            best_return_pct=best_r,
                            best_ticker=best_t,
                        )
                    )
                rows.sort(key=lambda r: (r.win_rate_pct, r.avg_return_pct, r.count), reverse=True)
                return rows
        finally:
            conn.close()
    except Exception:
        return []


def _evaluate_pretrade_checklist(
    ticker: str,
    side: str = "long",
) -> tuple[Any | None, str | None, str | None, float]:
    """Assemble live 6-gate automated pre-trade discipline checklist data."""
    from tinvest_signal_engine.adapters.redis_trade_journal import (
        RedisTradeJournalStore,
    )
    from tinvest_signal_engine.domain.chart_models import SECTOR_MAP
    from tinvest_signal_engine.domain.moex_schedule import compute_moex_session_clock
    from tinvest_signal_engine.domain.pretrade_checklist import (
        evaluate_pretrade_checklist,
        format_check_usage_html,
    )
    from tinvest_signal_engine.domain.trade_journal import detect_anti_tilt_warning

    clean = (ticker or "").upper().split("_")[0].strip()
    if not clean:
        return None, None, format_check_usage_html(), 0.0
    rc = build_redis_client()
    if rc is None:
        return None, None, "Redis временно недоступен.", 0.0
    from tinvest_signal_engine.domain.futures_expiration import (
        resolve_front_month_instrument,
    )

    prices = _load_dict(rc, "market:moex:prices")
    levels = _load_dict(rc, "market:moex:levels")
    cand = resolve_front_month_instrument(clean, available_keys=prices)
    matched = cand if cand in prices else ""
    if not matched:
        return None, None, f"Не найдена актуальная цена для <code>{html.escape(clean)}</code>.", 0.0
    resolved = matched.split("_")[0]
    p_rec = prices.get(matched) or {}
    l_rec = levels.get(matched) or {}
    last_px = float(p_rec.get("last") or 0.0)
    if last_px <= 0:
        return None, None, f"Не найдена актуальная цена для <code>{html.escape(resolved)}</code>.", 0.0

    cls = matched.split("_")[1] if "_" in matched else ""
    sector = "Фьючерсы" if cls == "SPBFUT" else SECTOR_MAP.get(resolved, "Энергетика и пром.")
    profile = RedisTraderProfileStore(rc).load()
    warn = detect_anti_tilt_warning(RedisTradeJournalStore(rc).load())
    from tinvest_signal_engine.domain.news_intelligence import cluster_matches_ticker

    news_items: list[tuple[str, str]] = []
    try:
        from tinvest_signal_engine.domain.news_intelligence import clean_news_headline
        from tinvest_signal_engine.domain.telegram_commands import rank_diverse_news

        matched_news = [
            c
            for c in RedisNewsHubStore(rc).recent_clusters(limit=100, min_impact=40)
            if cluster_matches_ticker(c.tickers or (), resolved)
            or cluster_matches_ticker(c.tickers or (), clean)
        ]
        top_matched = rank_diverse_news(
            matched_news,
            limit=5,
            max_per_lead=1,
            max_per_category=3,
        )
        news_items = [(c.sentiment, clean_news_headline(c.title)) for c in top_matched]  # type: ignore[attr-defined]
    except Exception as exc:
        logger.debug("Pre-trade checklist news lookup fallback: %s", exc)
    clock = compute_moex_session_clock(datetime.now(tz=UTC))
    res = evaluate_pretrade_checklist(
        ticker=resolved,
        side=side,
        last_price=last_px,
        pdh=float(l_rec["pdh"]) if l_rec.get("pdh") else None,
        pdl=float(l_rec["pdl"]) if l_rec.get("pdl") else None,
        clock=clock,
        risk_rub=profile.risk_rub,
        open_positions=profile.positions,
        sector=sector,
        anti_tilt_warning=warn,
        recent_news=tuple(news_items),
    )
    return res, resolved, None, last_px


def build_pretrade_checklist_html(ticker: str, side: str = "long") -> tuple[str, str | None]:
    """Assemble live 6-gate automated pre-trade discipline checklist HTML (/check <TICKER> [long|short])."""
    from tinvest_signal_engine.domain.pretrade_checklist import (
        format_pretrade_checklist_html,
    )

    res, resolved, err_html, _ = _evaluate_pretrade_checklist(ticker, side)
    if res is None:
        return err_html or "Данные недоступны.", None
    return format_pretrade_checklist_html(res), resolved


def build_pretrade_checklist_card(
    ticker: str,
    side: str = "long",
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech 6-gate pre-trade checklist PNG card (/check <TICKER> [long|short])."""
    from tinvest_signal_engine.adapters.visual_cards import (
        render_pretrade_checklist_png,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_signal_action_keyboard,
    )

    res, resolved, _err, last_px = _evaluate_pretrade_checklist(ticker, side)
    if res is None or not resolved:
        return None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_pretrade_checklist_png(res, last_price=last_px, updated_label=now_msk)
    side_ru = "ЛОНГ" if res.side == "long" else "ШОРТ"
    caption = (
        f"🛡 <b>Чек-лист · {res.ticker} ({side_ru})</b> · {res.score}/{res.max_score}\n"
        f"{res.verdict}"
    )
    kb = build_signal_action_keyboard(resolved, res.side)
    return png, caption, kb


def build_movers_chart_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build 1080x680 side-by-side top-5 gainers/losers PNG (/leaders)."""
    from tinvest_signal_engine.adapters.visual_cards import render_movers_chart_png
    from tinvest_signal_engine.domain.chart_models import build_movers_chart_data

    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    if not prices:
        return None
    regime = RedisMarketRegimeStore(rc).load_regime()
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    data = build_movers_chart_data(
        prices,
        top_n=5,
        session_label=regime.session_phase.value if regime else "MOEX",
        updated_label=now_msk,
    )
    if data is None:
        return None
    png = render_movers_chart_png(data)
    g0 = f"{data.gainers[0].ticker} {_fmt_cap_pct(data.gainers[0].change_pct)}" if data.gainers else "-"
    l0 = f"{data.losers[0].ticker} {_fmt_cap_pct(data.losers[0].change_pct)}" if data.losers else "-"
    caption = f"<b>Лидеры рынка MOEX</b> · ▲ {data.advancing} / ▼ {data.declining} · {g0} | {l0}"
    return png, caption, build_heatmap_sector_keyboard()


def _assemble_personal_digest_data() -> Any:
    """Assemble live PersonalDigestData from Redis state (0 LLM tokens)."""
    from tinvest_signal_engine.adapters.redis_price_alerts import RedisPriceAlertStore
    from tinvest_signal_engine.adapters.redis_trade_journal import (
        RedisTradeJournalStore,
    )
    from tinvest_signal_engine.domain.chart_models import build_breadth_summary_data
    from tinvest_signal_engine.domain.moex_schedule import compute_moex_session_clock
    from tinvest_signal_engine.domain.personal_digest import (
        PersonalDigestData,
        compute_nearest_alerts,
    )
    from tinvest_signal_engine.domain.trade_journal import detect_anti_tilt_warning

    rc = build_redis_client()
    clock = compute_moex_session_clock(datetime.now(tz=UTC))
    if rc is None:
        return PersonalDigestData(
            clock_str=clock.now_msk_str,
            session_phase_ru=clock.tqbr_status,
            next_event_line=f"{clock.next_event_title} · через {clock.countdown_str}",
            pulse_score=None,
            pulse_mood="",
        )
    rstore = RedisMarketRegimeStore(rc)
    regime = rstore.load_regime()
    quotes = rstore.load_global_quotes()
    by_sym = {q.symbol: q for q in quotes}
    prices = _load_dict(rc, "market:moex:prices")
    levels = _load_dict(rc, "market:moex:levels")
    profile = RedisTraderProfileStore(rc).load()
    alerts = RedisPriceAlertStore(rc).load()
    journal = RedisTradeJournalStore(rc).load()
    clusters = RedisNewsHubStore(rc).recent_clusters(limit=20, min_impact=50)
    pulse = compute_market_pulse_data(
        session_label=regime.session_phase.value if regime else "MOEX",
        imoex_change_pct=regime.imoex_change_pct if regime else None,
        rub_change_pct=regime.rub_change_pct if regime else None,
        breadth_ratio=regime.breadth_advancing_ratio if regime else None,
        brent_change_pct=by_sym["BZ=F"].change_pct if "BZ=F" in by_sym else None,
        gold_change_pct=by_sym["GC=F"].change_pct if "GC=F" in by_sym else None,
        news_sentiments=[c.sentiment for c in clusters],
    )
    from tinvest_signal_engine.domain.futures_expiration import lookup_moex_record

    pos_lines: list[str] = []
    for pos in profile.positions[:4]:
        hit = lookup_moex_record(pos.ticker, prices)
        last = float(hit[1].get("last") or 0.0) if hit else 0.0
        pnl_txt = ""
        if last > 0 and pos.entry_price > 0:
            pnl = ((last - pos.entry_price) / pos.entry_price) * 100.0 * (1.0 if pos.side == "long" else -1.0)
            pnl_txt = f" ({_fmt_cap_pct(pnl)})"
        side_ru = "ЛОНГ" if pos.side == "long" else "ШОРТ"
        pos_lines.append(f"<b>{html.escape(pos.ticker)}</b> {side_ru}{pnl_txt}")

    watch_items: list[tuple[float, str]] = []
    for wt in profile.watchlist:
        hit = lookup_moex_record(wt, prices)
        if hit and float(hit[1].get("last") or 0.0) > 0:
            chg = float(hit[1].get("change_pct") or 0.0)
            px = float(hit[1]["last"])
            px_str = f"{px:.2f}" if px >= 1.0 else f"{px:.4f}"
            watch_items.append((abs(chg), f"<b>{html.escape(wt)}</b> {px_str} ({_fmt_cap_pct(chg)})"))
    watch_items.sort(key=lambda x: x[0], reverse=True)

    from tinvest_signal_engine.domain.news_intelligence import clean_news_headline
    from tinvest_signal_engine.domain.telegram_commands import rank_diverse_news

    diverse_news = rank_diverse_news(
        clusters,
        limit=2,
        max_per_lead=1,
        max_per_category=1,
    )
    top_news = tuple((c.sentiment, clean_news_headline(c.title)) for c in diverse_news[:2])  # type: ignore[attr-defined]
    br = build_breadth_summary_data(prices, levels)
    br_line = (
        f"A/D {br.advancing}:{br.declining} · медиана {_fmt_cap_pct(br.median_change_pct)} · "
        f"{br.regime_label_ru} (PDH: {br.above_pdh} / PDL: {br.below_pdl})"
        if br is not None
        else ""
    )
    return PersonalDigestData(
        clock_str=clock.now_msk_str,
        session_phase_ru=clock.tqbr_status,
        next_event_line=f"{clock.next_event_title} · через {clock.countdown_str}",
        pulse_score=pulse.score,
        pulse_mood=pulse.mood_label,
        positions_summary=tuple(pos_lines),
        watch_movers=tuple(s for _, s in watch_items[:4]),
        nearest_alerts=compute_nearest_alerts(alerts, prices, levels, limit=3),
        top_news=top_news,
        anti_tilt_warning=detect_anti_tilt_warning(journal),
        breadth_line=br_line,
    )


def build_personal_digest_html() -> str:
    """Assemble zero-token personal executive briefing HTML (/digest)."""
    from tinvest_signal_engine.domain.personal_digest import format_personal_digest_html

    return format_personal_digest_html(_assemble_personal_digest_data())


def build_personal_digest_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech personal executive briefing PNG card (/digest)."""
    from tinvest_signal_engine.adapters.visual_cards import render_personal_digest_png
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    data = _assemble_personal_digest_data()
    png = render_personal_digest_png(data, updated_label=data.clock_str)
    caption = f"📋 <b>Личный брифинг</b> · {data.clock_str} · {data.session_phase_ru}"
    kb = build_visual_cross_nav_keyboard([
        ("🫀 Пульс", "nav:pulse"),
        ("🚀 Пробои", "nav:breakouts"),
        ("📰 Новости", "nav:news"),
    ])
    return png, caption, kb


def build_parity_chart_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build 1080x680 paired Global vs MOEX parity chart PNG (/parity)."""
    from tinvest_signal_engine.adapters.visual_cards import render_parity_chart_png
    from tinvest_signal_engine.domain.chart_models import build_parity_chart_data

    rc = build_redis_client()
    if rc is None:
        return None
    rstore = RedisMarketRegimeStore(rc)
    regime = rstore.load_regime()
    quotes = rstore.load_global_quotes()
    prices = _load_dict(rc, "market:moex:prices")
    if not quotes or not prices:
        return None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    data = build_parity_chart_data(
        quotes,
        prices,
        session_label=regime.session_phase.value if regime else "MOEX",
        updated_label=now_msk,
    )
    if data is None:
        return None
    png = render_parity_chart_png(data)
    top = data.items[0]
    caption = (
        f"<b>Паритет Global vs MOEX</b> · Макс. лаг: {top.label_ru} "
        f"({top.global_symbol} {_fmt_cap_pct(top.global_pct)} / {top.moex_ticker} {_fmt_cap_pct(top.moex_pct)}, Δ {_fmt_cap_pct(top.lag_pct)})"
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )
    kb = build_visual_cross_nav_keyboard([
        ("💵 FX РФ", "nav:fx"),
        ("📈 Кривые", "nav:curve"),
        ("⚖️ Базис", "nav:basis"),
    ])
    return png, caption, kb


def _compute_portfolio_stress_for_user(
    *,
    user_id: str,
    user_name: str,
) -> tuple[Any | None, str | None]:
    """Compute MOEX shock simulation report from /pos or /paper open positions."""
    from tinvest_signal_engine.adapters.redis_paper_trading import (
        RedisPaperTradingStore,
    )
    from tinvest_signal_engine.domain.futures_expiration import lookup_moex_record
    from tinvest_signal_engine.domain.portfolio_stress import (
        StressPositionInput,
        compute_portfolio_stress,
    )
    from tinvest_signal_engine.domain.pretrade_checklist import (
        _classify_position_sector,
    )

    rc = build_redis_client()
    if rc is None:
        return None, "Redis временно недоступен."
    prices = _load_dict(rc, "market:moex:prices")
    profile = RedisTraderProfileStore(rc).load()
    inputs: list[StressPositionInput] = []
    source_label = "Ручные позиции (/pos)"

    if profile.positions:
        slot_val = (profile.risk_rub * 20.0) if (profile.risk_rub and profile.risk_rub > 0) else 100_000.0
        for p in profile.positions:
            hit = lookup_moex_record(p.ticker, prices)
            sec = "Фьючерсы" if (hit is not None and hit[0].upper().endswith("_SPBFUT")) else _classify_position_sector(p.ticker)
            inputs.append(StressPositionInput(ticker=p.ticker, side=p.side, notional_rub=slot_val, sector=sec))
    else:
        acc = RedisPaperTradingStore(rc).get_or_create(user_id, user_name)
        if acc.positions:
            source_label = "Paper-портфель (/paper)"
            for p in acc.positions:
                hit = lookup_moex_record(p.ticker, prices)
                cur_px = float(hit[1].get("last") or 0.0) if hit is not None else 0.0
                val = p.notional_rub if cur_px <= 0 or p.entry_price <= 0 else p.notional_rub * (cur_px / p.entry_price)
                sec = "Фьючерсы" if (hit is not None and hit[0].upper().endswith("_SPBFUT")) else _classify_position_sector(p.ticker)
                inputs.append(StressPositionInput(ticker=p.ticker, side=p.side, notional_rub=val, sector=sec))

    return compute_portfolio_stress(inputs, source_label=source_label), None


def build_portfolio_stress_html(*, user_id: str, user_name: str) -> str:
    """Build /stress MOEX shock simulation HTML from /pos or /paper open positions."""
    from tinvest_signal_engine.domain.portfolio_stress import (
        format_portfolio_stress_html,
    )

    report, err = _compute_portfolio_stress_for_user(user_id=user_id, user_name=user_name)
    if err:
        return err
    return format_portfolio_stress_html(report)


def build_portfolio_stress_card(
    *,
    user_id: str,
    user_name: str,
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech MOEX portfolio stress-test PNG card (/stress)."""
    from tinvest_signal_engine.adapters.visual_cards import render_portfolio_stress_png
    from tinvest_signal_engine.domain.portfolio_stress import _fmt_rub
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    report, err = _compute_portfolio_stress_for_user(user_id=user_id, user_name=user_name)
    if err or report is None:
        return None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_portfolio_stress_png(report, updated_label=now_msk)
    caption = (
        f"🧪 <b>Стресс-тест · {report.source_label}</b> · "
        f"экспозиция: <b>{_fmt_rub(report.total_exposure_rub)} ₽</b> · "
        f"главный риск: <b>{html.escape(report.top_risk_ticker)}</b> ({report.top_risk_share_pct:.0f}%)"
    )
    kb = build_visual_cross_nav_keyboard([
        ("💼 Портфель", "nav:portfolio"),
        ("🫀 Пульс", "nav:pulse"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_calendar_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build 1080x680 14-day MOEX & macro calendar PNG (/events)."""
    from tinvest_signal_engine.adapters.visual_cards import render_calendar_card_png
    from tinvest_signal_engine.domain.chart_models import build_calendar_card_data

    rc = build_redis_client()
    if rc is None:
        return None
    regime = RedisMarketRegimeStore(rc).load_regime()
    events = regime.calendar_events if regime else ()
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    data = build_calendar_card_data(
        events,
        session_label=regime.session_phase.value if regime else "MOEX",
        updated_label=now_msk,
    )
    png = render_calendar_card_png(data)
    caption = f"<b>Календарь MOEX и макро РФ</b> · Событий на 14 дней: {len(data.rows)}"
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )
    kb = build_visual_cross_nav_keyboard([
        ("🕒 Сессия", "nav:session"),
        ("⏳ Экспир.", "nav:exp"),
        ("📋 Брифинг", "nav:digest"),
    ])
    return png, caption, kb


def build_spread_chart_card(
    ticker_a: str,
    ticker_b: str,
    *,
    timeframe: str = "3d",
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build 1080x670 pairs-trading ratio A/B and z-score chart PNG (/spread A B)."""
    from tinvest_signal_engine.adapters.visual_cards import render_spread_chart_png
    from tinvest_signal_engine.domain.chart_models import build_spread_chart_data
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_spread_action_keyboard,
    )

    ta = (ticker_a or "").upper().split("_")[0].strip()
    tb = (ticker_b or "").upper().split("_")[0].strip()
    if not ta or not tb:
        return None
    tf = "1d" if (timeframe or "").strip().lower() in {"1d", "1д"} else "3d"
    hours, bucket_minutes, limit = (28, 15, 112) if tf == "1d" else (84, 30, 140)
    rc = build_redis_client()
    regime = RedisMarketRegimeStore(rc).load_regime() if rc is not None else None
    prices = _load_dict(rc, "market:moex:prices") if rc is not None else {}
    from tinvest_signal_engine.domain.futures_expiration import (
        resolve_front_month_instrument,
    )
    qa = resolve_front_month_instrument(ta, available_keys=prices).split("_")[0] or ta
    qb = resolve_front_month_instrument(tb, available_keys=prices).split("_")[0] or tb
    adapter = _build_ch_adapter()
    if adapter is None:
        return None
    try:
        fetched = _fetch_intraday_series_batch(
            adapter, (qa, qb), hours=hours, bucket_minutes=bucket_minutes, limit=limit
        )
        inst_a, rows_a = fetched.get(qa, (qa, []))
        inst_b, rows_b = fetched.get(qb, (qb, []))
    finally:
        adapter.close()

    def _to_pts(rows: list[dict[str, Any]]) -> list[tuple[str, float]]:
        pts: list[tuple[str, float]] = []
        for r in rows:
            px = float(r.get("close_px") or 0.0)
            if px <= 0:
                continue
            ts_raw = str(r.get("bucket_utc") or "")
            key = ts_raw
            try:
                dt = datetime.fromisoformat(ts_raw)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=UTC)
                dt_msk = dt + timedelta(hours=3)
                key = dt_msk.strftime("%d.%m %H:%M")
            except Exception as exc:
                logger.debug("Spread series timestamp parse fallback: %s", exc)
            pts.append((key, px))
        return pts

    pts_a = _to_pts(rows_a)
    pts_b = _to_pts(rows_b)
    period_label = f"{pts_a[0][0]}–{pts_a[-1][0]} МСК" if pts_a else ""
    resolved_a = inst_a.split("_")[0] if inst_a else ta
    resolved_b = inst_b.split("_")[0] if inst_b else tb
    data = build_spread_chart_data(
        resolved_a,
        pts_a,
        resolved_b,
        pts_b,
        period_label=period_label,
        session_label=format_session_phase_ru(regime.session_phase.value) if regime else "MOEX",
    )
    if data is None:
        return None
    png = render_spread_chart_png(data)
    r_disp = f"{data.last_ratio:.4f}" if abs(data.last_ratio) < 10 else f"{data.last_ratio:.2f}"
    caption = (
        f"<b>Спред {data.ticker_a} / {data.ticker_b}</b> · "
        f"коэфф. <code>{r_disp}</code> · Z-Score <b>{_fmt_cap_num(data.z_score)}σ</b> ({html.escape(data.verdict_ru)})"
    )
    return png, caption, build_spread_action_keyboard(data.ticker_a, data.ticker_b, active_tf=tf)


def build_top_spreads_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build 1080x660 multi-pair 3-day Z-Score screener PNG (/topspreads), caching tickers once."""
    from tinvest_signal_engine.adapters.visual_cards import render_top_spreads_png
    from tinvest_signal_engine.domain.chart_models import build_top_spreads_data

    pairs = (
        ("SBER", "SBERP"),
        ("TATN", "TATNP"),
        ("SNGS", "SNGSP"),
        ("MTLR", "MTLRP"),
        ("RTKM", "RTKMP"),
        ("SBER", "VTBR"),
        ("GAZP", "LKOH"),
    )
    rc = build_redis_client()
    regime = RedisMarketRegimeStore(rc).load_regime() if rc is not None else None
    adapter = _build_ch_adapter()
    if adapter is None:
        return None
    cache: dict[str, list[tuple[str, float]]] = {}
    unique_tickers = list(dict.fromkeys(t for pair in pairs for t in pair))
    try:
        fetched = _fetch_intraday_series_batch(
            adapter,
            unique_tickers,
            hours=84,
            bucket_minutes=30,
            limit=140,
        )
        for t in unique_tickers:
            _, rows = fetched[t]
            pts: list[tuple[str, float]] = []
            for r in rows:
                px = float(r.get("close_px") or 0.0)
                if px <= 0:
                    continue
                ts_raw = str(r.get("bucket_utc") or "")
                key = ts_raw
                try:
                    dt = datetime.fromisoformat(ts_raw)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=UTC)
                    key = (dt + timedelta(hours=3)).strftime("%d.%m %H:%M")
                except Exception as exc:
                    logger.debug("Correlation matrix timestamp parse fallback: %s", exc)
                pts.append((key, px))
            cache[t] = pts
    finally:
        adapter.close()

    pairs_series = [(a, cache.get(a, ()), b, cache.get(b, ())) for a, b in pairs]
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    data = build_top_spreads_data(
        pairs_series,
        session_label=format_session_phase_ru(regime.session_phase.value) if regime else "MOEX",
        updated_label=now_msk,
    )
    if data is None:
        return None
    png = render_top_spreads_png(data)
    top = data.items[0]
    esc_ta = html.escape(top.ticker_a)
    esc_tb = html.escape(top.ticker_b)
    caption = (
        f"<b>Рейтинг спредов MOEX</b> · Макс. растяжение: "
        f"<b>{esc_ta}/{esc_tb}</b> (z={_fmt_cap_num(top.z_score)}σ) · "
        f"график: <code>/spread {esc_ta} {esc_tb}</code>"
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_pairs_spread_keyboard,
    )
    kb = build_pairs_spread_keyboard([(it.ticker_a, it.ticker_b) for it in data.items[:3]])
    return png, caption, kb


def build_hourly_stats_card(*, days: int = 14) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build 1080x680 live MOEX hourly signal performance PNG (/hours [14|30])."""
    from tinvest_signal_engine.adapters.visual_cards import render_hourly_stats_png
    from tinvest_signal_engine.domain.chart_models import (
        HourlyStatBucket,
        build_hourly_stats_data,
    )
    from tinvest_signal_engine.domain.recent_signals_view import (
        INFORMATIONAL_SIGNAL_TYPES,
    )

    win_days = max(1, min(90, int(days)))
    buckets: list[HourlyStatBucket] = []
    from tinvest_signal_engine.domain.channel_performance import (
        aggregate_observations_by_hour,
    )

    obs = _load_channel_perf_observations(days=win_days)
    if obs:
        buckets = [
            HourlyStatBucket(
                hour_msk=hr_msk,
                count=cnt,
                win_rate_pct=wr,
                avg_return_pct=avg_r,
            )
            for hr_msk, cnt, wr, avg_r in aggregate_observations_by_hour(obs)
        ]
    if not buckets:
        try:
            from psycopg import connect

            from tinvest_signal_engine.config import RuntimeSettings

            settings = RuntimeSettings.from_env(service_name="delivery_worker")
            conn = connect(
                host=settings.postgres_host,
                port=settings.postgres_port,
                dbname=settings.postgres_database,
                user=settings.postgres_username,
                password=settings.postgres_password,
                connect_timeout=4,
            )
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT
                          EXTRACT(HOUR FROM ms.detected_at AT TIME ZONE 'Europe/Moscow')::int AS hr_msk,
                          count(DISTINCT ms.signal_id) AS n_signals,
                          avg(CASE WHEN so_best.best_bps > 0 THEN 100.0 ELSE 0.0 END) AS win_pct,
                          avg(so_best.best_bps) / 100.0 AS avg_ret_pct
                        FROM market_signals ms
                        JOIN (
                          SELECT signal_id, max(metric_value) AS best_bps
                          FROM signal_outcomes
                          WHERE status = 'ready'
                            AND expectation_family = 'directional'
                            AND metric_name = 'cost_adjusted_signed_return'
                            AND metric_value IS NOT NULL
                          GROUP BY signal_id
                        ) so_best ON so_best.signal_id = ms.signal_id
                        WHERE ms.detected_at >= now() - (%s * INTERVAL '1 day')
                          AND NOT (ms.signal_type = ANY(%s))
                        GROUP BY 1
                        ORDER BY 1
                        """,
                        (win_days, sorted(INFORMATIONAL_SIGNAL_TYPES)),
                    )
                    for hr_msk, n_sig, win_pct, avg_ret in cur.fetchall():
                        buckets.append(
                            HourlyStatBucket(
                                hour_msk=int(hr_msk),
                                count=int(n_sig),
                                win_rate_pct=float(win_pct or 0.0),
                                avg_return_pct=float(avg_ret or 0.0),
                            )
                        )
            finally:
                conn.close()
        except Exception:
            return None

    rc = build_redis_client()
    regime = RedisMarketRegimeStore(rc).load_regime() if rc is not None else None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    data = build_hourly_stats_data(
        buckets,
        days=win_days,
        session_label=format_session_phase_ru(regime.session_phase.value) if regime else "MOEX",
        updated_label=now_msk,
    )
    if data is None:
        return None
    png = render_hourly_stats_png(data)
    parts = [f"<b>Лучшие часы MOEX ({win_days} дн.)</b>"]
    if data.best_hour is not None:
        parts.append(f"Лучший: {data.best_hour.hour_msk:02d}:00 ({data.best_hour.win_rate_pct:.0f}% в плюс)")
    if data.noisiest_hour is not None:
        parts.append(f"Шумный: {data.noisiest_hour.hour_msk:02d}:00 ({data.noisiest_hour.win_rate_pct:.0f}%)")
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_stats_window_keyboard,
    )
    return png, " · ".join(parts), build_stats_window_keyboard("hr", active_days=win_days)


def fetch_top_signal_tickers(
    *,
    days: int = 14,
    min_signals: int = 3,
) -> list[Any]:
    """Fetch top MOEX tickers by evaluated directional signal win rate from Postgres."""
    from tinvest_signal_engine.domain.recent_signals_view import (
        INFORMATIONAL_SIGNAL_TYPES,
    )
    from tinvest_signal_engine.domain.top_tickers_view import TickerSignalStatRow

    win_days = max(1, min(90, int(days)))
    from tinvest_signal_engine.domain.channel_performance import (
        aggregate_observations_by_ticker,
    )

    obs = _load_channel_perf_observations(days=win_days)
    if obs:
        unified = [
            TickerSignalStatRow(
                ticker=tkr,
                count=cnt,
                win_rate_pct=wr,
                avg_return_pct=avg_r,
                best_return_pct=best_r,
            )
            for tkr, cnt, wr, avg_r, best_r in aggregate_observations_by_ticker(
                obs, min_signals=min_signals, limit=20
            )
        ]
        if unified:
            return unified
    rows: list[TickerSignalStatRow] = []
    try:
        from psycopg import connect

        from tinvest_signal_engine.config import RuntimeSettings

        settings = RuntimeSettings.from_env(service_name="delivery_worker")
        conn = connect(
            host=settings.postgres_host,
            port=settings.postgres_port,
            dbname=settings.postgres_database,
            user=settings.postgres_username,
            password=settings.postgres_password,
            connect_timeout=4,
        )
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                      ms.ticker,
                      count(DISTINCT ms.signal_id) AS n_signals,
                      avg(CASE WHEN so_best.best_bps > 0 THEN 100.0 ELSE 0.0 END) AS win_pct,
                      avg(so_best.best_bps) / 100.0 AS avg_ret_pct,
                      max(so_best.best_bps) / 100.0 AS best_ret_pct
                    FROM market_signals ms
                    JOIN (
                      SELECT signal_id, max(metric_value) AS best_bps
                      FROM signal_outcomes
                      WHERE status = 'ready'
                        AND expectation_family = 'directional'
                        AND metric_name = 'cost_adjusted_signed_return'
                        AND metric_value IS NOT NULL
                      GROUP BY signal_id
                    ) so_best ON so_best.signal_id = ms.signal_id
                    WHERE ms.detected_at >= now() - (%s * INTERVAL '1 day')
                      AND NOT (ms.signal_type = ANY(%s))
                      AND ms.ticker IS NOT NULL AND ms.ticker <> ''
                    GROUP BY ms.ticker
                    HAVING count(DISTINCT ms.signal_id) >= %s
                    ORDER BY win_pct DESC, avg_ret_pct DESC, n_signals DESC
                    LIMIT 20
                    """,
                    (win_days, sorted(INFORMATIONAL_SIGNAL_TYPES), max(1, int(min_signals))),
                )
                for ticker, n_sig, win_pct, avg_ret, best_ret in cur.fetchall():
                    rows.append(
                        TickerSignalStatRow(
                            ticker=str(ticker),
                            count=int(n_sig),
                            win_rate_pct=float(win_pct or 0.0),
                            avg_return_pct=float(avg_ret or 0.0),
                            best_return_pct=float(best_ret or 0.0),
                        )
                    )
        finally:
            conn.close()
    except Exception:
        return []
    return rows


def build_weekday_stats_card(*, days: int = 14) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build 1080x680 live MOEX day-of-week signal performance PNG (/weekdays [14|30])."""
    from tinvest_signal_engine.adapters.visual_cards import render_weekday_stats_png
    from tinvest_signal_engine.domain.chart_models import (
        WEEKDAY_LABELS_RU,
        WeekdayStatBucket,
        build_weekday_stats_data,
    )
    from tinvest_signal_engine.domain.recent_signals_view import (
        INFORMATIONAL_SIGNAL_TYPES,
    )

    win_days = max(1, min(90, int(days)))
    buckets: list[WeekdayStatBucket] = []
    from tinvest_signal_engine.domain.channel_performance import (
        aggregate_observations_by_weekday,
    )

    obs = _load_channel_perf_observations(days=win_days)
    if obs:
        for dow, cnt, wr, avg_r in aggregate_observations_by_weekday(obs):
            short_ru, full_ru = WEEKDAY_LABELS_RU.get(dow, (str(dow), str(dow)))
            buckets.append(
                WeekdayStatBucket(
                    isodow=dow,
                    label_ru=short_ru,
                    full_name_ru=full_ru,
                    count=cnt,
                    win_rate_pct=wr,
                    avg_return_pct=avg_r,
                )
            )
    if not buckets:
        try:
            from psycopg import connect

            from tinvest_signal_engine.config import RuntimeSettings

            settings = RuntimeSettings.from_env(service_name="delivery_worker")
            conn = connect(
                host=settings.postgres_host,
                port=settings.postgres_port,
                dbname=settings.postgres_database,
                user=settings.postgres_username,
                password=settings.postgres_password,
                connect_timeout=4,
            )
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT
                          EXTRACT(ISODOW FROM ms.detected_at AT TIME ZONE 'Europe/Moscow')::int AS dow_msk,
                          count(DISTINCT ms.signal_id) AS n_signals,
                          avg(CASE WHEN so_best.best_bps > 0 THEN 100.0 ELSE 0.0 END) AS win_pct,
                          avg(so_best.best_bps) / 100.0 AS avg_ret_pct
                        FROM market_signals ms
                        JOIN (
                          SELECT signal_id, max(metric_value) AS best_bps
                          FROM signal_outcomes
                          WHERE status = 'ready'
                            AND expectation_family = 'directional'
                            AND metric_name = 'cost_adjusted_signed_return'
                            AND metric_value IS NOT NULL
                          GROUP BY signal_id
                        ) so_best ON so_best.signal_id = ms.signal_id
                        WHERE ms.detected_at >= now() - (%s * INTERVAL '1 day')
                          AND NOT (ms.signal_type = ANY(%s))
                        GROUP BY 1
                        ORDER BY 1
                        """,
                        (win_days, sorted(INFORMATIONAL_SIGNAL_TYPES)),
                    )
                    for dow_msk, n_sig, win_pct, avg_ret in cur.fetchall():
                        dow = int(dow_msk)
                        short_ru, full_ru = WEEKDAY_LABELS_RU.get(dow, (str(dow), str(dow)))
                        buckets.append(
                            WeekdayStatBucket(
                                isodow=dow,
                                label_ru=short_ru,
                                full_name_ru=full_ru,
                                count=int(n_sig),
                                win_rate_pct=float(win_pct or 0.0),
                                avg_return_pct=float(avg_ret or 0.0),
                            )
                        )
            finally:
                conn.close()
        except Exception:
            return None

    rc = build_redis_client()
    regime = RedisMarketRegimeStore(rc).load_regime() if rc is not None else None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    data = build_weekday_stats_data(
        buckets,
        days=win_days,
        session_label=format_session_phase_ru(regime.session_phase.value) if regime else "MOEX",
        updated_label=now_msk,
    )
    if data is None:
        return None
    png = render_weekday_stats_png(data)
    parts = [f"<b>Сигналы по дням недели ({win_days} дн.)</b>"]
    if data.best_day is not None:
        parts.append(f"Лучший: {data.best_day.full_name_ru} ({data.best_day.win_rate_pct:.0f}% в плюс)")
    if data.weakest_day is not None:
        parts.append(f"Слабый: {data.weakest_day.full_name_ru} ({data.weakest_day.win_rate_pct:.0f}%)")
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_stats_window_keyboard,
    )
    return png, " · ".join(parts), build_stats_window_keyboard("wd", active_days=win_days)


def build_signal_types_card(*, days: int = 14) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech PNG horizontal bar card for /types [14|30] from all evaluated signals."""
    from tinvest_signal_engine.adapters.visual_cards import render_signal_types_png
    from tinvest_signal_engine.domain.chart_models import (
        SignalTypeBarItem,
        build_signal_types_chart_data,
    )
    from tinvest_signal_engine.domain.recent_signals_view import (
        INFORMATIONAL_SIGNAL_TYPES,
        signal_type_label_ru,
    )

    win_days = max(1, min(90, int(days)))
    items: list[SignalTypeBarItem] = []
    from tinvest_signal_engine.domain.channel_performance import (
        aggregate_observations_by_type,
    )

    obs = _load_channel_perf_observations(days=win_days)
    if obs:
        items = [
            SignalTypeBarItem(
                signal_type=lbl,
                label_ru=lbl,
                count=cnt,
                win_rate_pct=wr,
                avg_return_pct=avg_r,
            )
            for lbl, cnt, _pos_n, wr, avg_r, _best_r, _best_t in aggregate_observations_by_type(obs)
        ]
    if not items:
        try:
            from psycopg import connect

            from tinvest_signal_engine.config import RuntimeSettings

            settings = RuntimeSettings.from_env(service_name="delivery_worker")
            conn = connect(
                host=settings.postgres_host,
                port=settings.postgres_port,
                dbname=settings.postgres_database,
                user=settings.postgres_username,
                password=settings.postgres_password,
                connect_timeout=4,
            )
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT
                          ms.signal_type,
                          count(DISTINCT ms.signal_id) AS n_signals,
                          avg(CASE WHEN so_best.best_bps > 0 THEN 100.0 ELSE 0.0 END) AS win_pct,
                          avg(so_best.best_bps) / 100.0 AS avg_ret_pct
                        FROM market_signals ms
                        JOIN (
                          SELECT signal_id, max(metric_value) AS best_bps
                          FROM signal_outcomes
                          WHERE status = 'ready'
                            AND expectation_family = 'directional'
                            AND metric_name = 'cost_adjusted_signed_return'
                            AND metric_value IS NOT NULL
                          GROUP BY signal_id
                        ) so_best ON so_best.signal_id = ms.signal_id
                        WHERE ms.detected_at >= now() - (%s * INTERVAL '1 day')
                          AND NOT (ms.signal_type = ANY(%s))
                        GROUP BY 1
                        ORDER BY n_signals DESC
                        LIMIT 12
                        """,
                        (win_days, sorted(INFORMATIONAL_SIGNAL_TYPES)),
                    )
                    for sig_type, n_sig, win_pct, avg_ret in cur.fetchall():
                        st = str(sig_type)
                        items.append(
                            SignalTypeBarItem(
                                signal_type=st,
                                label_ru=signal_type_label_ru(st),
                                count=int(n_sig),
                                win_rate_pct=float(win_pct or 0.0),
                                avg_return_pct=float(avg_ret or 0.0),
                            )
                        )
            finally:
                conn.close()
        except Exception:
            return None
    if not items:
        return None

    rc = build_redis_client()
    regime = RedisMarketRegimeStore(rc).load_regime() if rc is not None else None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    data = build_signal_types_chart_data(
        items,
        days=win_days,
        session_label=format_session_phase_ru(regime.session_phase.value) if regime else "MOEX",
        updated_label=now_msk,
    )
    if data is None:
        return None
    png = render_signal_types_png(data)
    parts = [f"<b>Типы сигналов MOEX ({win_days} дн.)</b>"]
    if data.best_item is not None:
        parts.append(f"Лучший: {data.best_item.label_ru} ({data.best_item.win_rate_pct:.0f}% в плюс)")
    parts.append(f"Всего: {data.total_signals} {_ru_plural(data.total_signals, 'оценка', 'оценки', 'оценок')}")
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_stats_window_keyboard,
    )
    return png, " · ".join(parts), build_stats_window_keyboard("tp", active_days=win_days)


def _find_moex_entry(mapping: dict[str, Any], ticker: str) -> tuple[str, dict[str, Any] | None]:
    if not ticker or not isinstance(mapping, dict):
        return "", None
    from tinvest_signal_engine.domain.futures_expiration import lookup_moex_record

    hit = lookup_moex_record(ticker, mapping)
    if hit is not None and isinstance(hit[1], dict):
        return hit[0].upper().split("_")[0], hit[1]
    return "", None


def build_breadth_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build 1080x680 live MOEX market breadth & PDH/PDL PNG card from Redis (0 DB load)."""
    from tinvest_signal_engine.adapters.visual_cards import render_breadth_card_png
    from tinvest_signal_engine.domain.chart_models import build_breadth_summary_data

    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    levels = _load_dict(rc, "market:moex:levels")
    regime = RedisMarketRegimeStore(rc).load_regime()
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    data = build_breadth_summary_data(
        prices,
        levels,
        session_label=format_session_phase_ru(regime.session_phase.value) if regime else "MOEX",
        updated_label=now_msk,
    )
    if data is None:
        return None
    png = render_breadth_card_png(data)
    caption = (
        f"<b>Ширина рынка MOEX</b> · {data.regime_label_ru} · "
        f"A/D: {data.advancing}:{data.declining} · "
        f"PDH: {data.above_pdh} / PDL: {data.below_pdl}"
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )
    kb = build_visual_cross_nav_keyboard([
        ("🔥 Лидеры", "nav:leaders"),
        ("🚀 Пробои", "nav:breakouts"),
        ("📊 Секторы", "nav:sectors"),
    ])
    return png, caption, kb


def build_atr_stop_plan_html(ticker: str, *, multiplier: float = 1.5) -> tuple[str, str]:
    """Compute volatility-based ATR stop plan HTML for a MOEX ticker."""
    from tinvest_signal_engine.domain.atr_stops import (
        compute_atr_stop_plan,
        format_atr_plan_html,
    )

    clean = (ticker or "").upper().split("_")[0].strip()
    if not clean:
        return "Укажите тикер MOEX. Пример: <code>/atr SBER 1.5</code>", ""
    rc = build_redis_client()
    if rc is None:
        return "Redis временно недоступен — повторите через минуту.", ""
    prices = _load_dict(rc, "market:moex:prices")
    levels = _load_dict(rc, "market:moex:levels")
    resolved_p, p_row = _find_moex_entry(prices, clean)
    resolved_l, l_row = _find_moex_entry(levels, clean)
    resolved = resolved_l or resolved_p or clean

    last_price = 0.0
    for src in (p_row, l_row):
        if src and src.get("last") is not None:
            try:
                val = float(src["last"])
                if val > 0:
                    last_price = val
                    break
            except (TypeError, ValueError):
                pass
    if last_price <= 0:
        return f"Не найдена актуальная цена для <code>{clean}</code>.", ""

    ranges: list[float] = []
    source_note = "по диапазону PDH–PDL пред. сессии"
    if l_row and l_row.get("pdh") is not None and l_row.get("pdl") is not None:
        try:
            r = float(l_row["pdh"]) - float(l_row["pdl"])
            if r > 0:
                ranges.append(r)
        except (TypeError, ValueError):
            pass

    if not ranges:
        return f"Нет данных о диапазоне (PDH/PDL) для <code>{resolved}</code>.", ""

    try:
        plan = compute_atr_stop_plan(
            resolved,
            last_price,
            ranges,
            multiplier=multiplier,
            source_note=source_note,
        )
    except ValueError as exc:
        return f"⚠️ {exc}", ""
    return format_atr_plan_html(plan), resolved


def build_pivot_levels_html(ticker: str) -> tuple[str, str]:
    """Compute classic floor Pivot levels HTML for a MOEX ticker from Redis."""
    from tinvest_signal_engine.domain.pivot_levels import (
        compute_pivot_levels,
        format_pivot_levels_html,
    )

    clean = (ticker or "").upper().split("_")[0].strip()
    if not clean:
        return "Укажите тикер MOEX. Пример: <code>/pivot SBER</code>", ""
    rc = build_redis_client()
    if rc is None:
        return "Redis временно недоступен — повторите через минуту.", ""
    prices = _load_dict(rc, "market:moex:prices")
    levels = _load_dict(rc, "market:moex:levels")
    resolved_p, p_row = _find_moex_entry(prices, clean)
    resolved_l, l_row = _find_moex_entry(levels, clean)
    if not l_row:
        return f"Нет уровней PDH/PDL для <code>{clean}</code>.", ""
    resolved = resolved_l or resolved_p or clean
    try:
        pdh = float(l_row["pdh"])
        pdl = float(l_row["pdl"])
        prev_close = float(l_row.get("prev_close") or l_row.get("last") or 0.0)
        last_price = float((p_row or {}).get("last") or l_row.get("last") or prev_close)
        res = compute_pivot_levels(
            resolved,
            pdh=pdh,
            pdl=pdl,
            prev_close=prev_close,
            last_price=last_price,
        )
    except Exception as exc:
        return f"⚠️ Не удалось рассчитать уровни для <code>{resolved}</code>: {exc}", ""
    return format_pivot_levels_html(res), resolved


def build_futures_curves_overview_with_kb() -> tuple[str, dict[str, object] | None]:
    """Build instant HTML overview plus root-switcher keyboard for /curve."""
    from tinvest_signal_engine.domain.futures_curve_view import (
        build_futures_curves,
        format_futures_curves_overview_html,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_curve_roots_keyboard,
    )

    rc = build_redis_client()
    if rc is None:
        return "Redis временно недоступен — повторите через минуту.", None
    prices = _load_dict(rc, "market:moex:prices")
    regime = RedisMarketRegimeStore(rc).load_regime()
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    curves = build_futures_curves(
        prices,
        session_label=format_session_phase_ru(regime.session_phase.value) if regime else "MOEX",
        updated_label=now_msk,
    )
    kb = build_curve_roots_keyboard([c.root for c in curves])
    return format_futures_curves_overview_html(curves), kb


def build_futures_curves_overview_html() -> str:
    """Build instant HTML overview of all live MOEX FORTS term-structure curves."""
    text, _ = build_futures_curves_overview_with_kb()
    return text


def build_futures_curves_overview_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech multi-asset FORTS curves overview PNG card (/curve)."""
    from tinvest_signal_engine.adapters.visual_cards import (
        render_futures_curves_overview_png,
    )
    from tinvest_signal_engine.domain.futures_curve_view import build_futures_curves
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_curve_roots_keyboard,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    regime = RedisMarketRegimeStore(rc).load_regime()
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    curves = build_futures_curves(
        prices,
        session_label=format_session_phase_ru(regime.session_phase.value) if regime else "MOEX",
        updated_label=now_msk,
    )
    if not curves:
        return None
    png = render_futures_curves_overview_png(curves, updated_label=now_msk)
    caption = f"📈 <b>Кривые фьючерсов FORTS</b> · {len(curves)} {_ru_plural(len(curves), 'инструмент', 'инструмента', 'инструментов')} · выберите актив ниже"
    kb = build_curve_roots_keyboard([c.root for c in curves])
    return png, caption, kb


def build_futures_curve_card(root: str) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build 1080x680 light fintech PNG curve card for /curve <ROOT>."""
    from tinvest_signal_engine.adapters.visual_cards import render_futures_curve_png
    from tinvest_signal_engine.domain.futures_curve_view import (
        build_futures_curves,
        format_carry_vs_cbr_ru,
        normalize_curve_root,
        resolve_futures_curve,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_curve_roots_keyboard,
    )

    target_root = normalize_curve_root(root)
    if not target_root:
        return None
    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    regime = RedisMarketRegimeStore(rc).load_regime()
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    curves = build_futures_curves(
        prices,
        session_label=format_session_phase_ru(regime.session_phase.value) if regime else "MOEX",
        updated_label=now_msk,
    )
    match = resolve_futures_curve(curves, root)
    if match is None:
        return None
    png = render_futures_curve_png(match)
    kb = build_curve_roots_keyboard([c.root for c in curves], active_root=match.root)
    caption = (
        f"<b>Кривая {match.title_ru}</b> · {match.structure_label_ru} · "
        f"{match.points[0].contract}→{match.points[-1].contract}: {_fmt_cap_pct(match.total_curve_pct)} · "
        f"кэри {_fmt_cap_pct_1(match.implied_annual_carry_pct)}/год ({format_carry_vs_cbr_ru(match.implied_annual_carry_pct)})"
    )
    return png, caption, kb


def build_fx_contour_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build 1080x680 light fintech PNG card for /fx closed Russian FX contour."""
    from tinvest_signal_engine.adapters.visual_cards import render_fx_contour_png
    from tinvest_signal_engine.domain.fx_contour import compute_fx_contour_snapshot

    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    rstore = RedisMarketRegimeStore(rc)
    quotes = rstore.load_global_quotes()
    regime = rstore.load_regime()
    snap = compute_fx_contour_snapshot(prices, quotes)
    if snap.si_usdrub is None and snap.cross_usdrub_via_cny is None and snap.gold_implied_usdrub is None:
        return None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    session_lbl = format_session_phase_ru(regime.session_phase.value) if regime else "MOEX"
    png = render_fx_contour_png(snap, session_label=session_lbl, updated_label=now_msk)
    parts = ["<b>Валютный паритет РФ (/fx)</b>"]
    if snap.si_usdrub is not None:
        parts.append(f"Si: {snap.si_usdrub:.2f} ₽")
    if snap.cross_usdrub_via_cny is not None:
        parts.append(f"CR×CNY: {snap.cross_usdrub_via_cny:.2f} ₽")
    if snap.gold_implied_usdrub is not None:
        parts.append(f"GL/Gold: {snap.gold_implied_usdrub:.2f} ₽")
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )
    kb = build_visual_cross_nav_keyboard([
        ("📈 Кривые", "nav:curve"),
        ("🥇 Паритет", "nav:parity"),
        ("⚖️ Базис", "nav:basis"),
    ])
    return png, " · ".join(parts), kb


def build_basis_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech diverging bar PNG card for /basis from Redis (0 DB load)."""
    from tinvest_signal_engine.adapters.visual_cards import render_basis_card_png
    from tinvest_signal_engine.domain.moex_analytics_views import compute_basis_rows

    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    rows = compute_basis_rows(prices)
    if not rows:
        return None
    regime = RedisMarketRegimeStore(rc).load_regime()
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    session_lbl = format_session_phase_ru(regime.session_phase.value) if regime else "MOEX"
    png = render_basis_card_png(rows, session_label=session_lbl, updated_label=now_msk)
    top = max(rows, key=lambda r: abs(float(r.basis_bps)))
    caption = (
        f"<b>Базис фьючерсов MOEX</b> · {len(rows)} {_ru_plural(len(rows), 'пара', 'пары', 'пар')} · "
        f"Макс. сдвиг: {top.front_ticker} ({_fmt_cap_pct(top.basis_bps / 100.0)})"
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )
    kb = build_visual_cross_nav_keyboard([
        ("📈 Кривые", "nav:curve"),
        ("💵 FX РФ", "nav:fx"),
        ("⚖️ Обычка/Преф", "nav:pairs"),
    ])
    return png, caption, kb


def build_pairs_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech diverging bar PNG card for /pairs from Redis (0 DB load)."""
    from tinvest_signal_engine.adapters.visual_cards import render_pairs_card_png
    from tinvest_signal_engine.domain.moex_analytics_views import (
        compute_dual_class_pairs,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_pairs_spread_keyboard,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    rows = compute_dual_class_pairs(prices)
    if not rows:
        return None
    ordered = sorted(rows, key=lambda r: abs(float(r.divergence_bps)), reverse=True)
    regime = RedisMarketRegimeStore(rc).load_regime()
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    session_lbl = format_session_phase_ru(regime.session_phase.value) if regime else "MOEX"
    png = render_pairs_card_png(ordered, session_label=session_lbl, updated_label=now_msk)
    top = ordered[0]
    caption = (
        f"<b>Спреды обычка / преф MOEX</b> · Макс.: "
        f"{top.common_ticker}/{top.pref_ticker} ({_fmt_cap_bps_0(top.divergence_bps)})"
    )
    kb = build_pairs_spread_keyboard([(r.common_ticker, r.pref_ticker) for r in ordered[:3]])
    return png, caption, kb


def build_volatility_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build 1080x680 light fintech volatility & tight-coil PNG card for /vol (0 DB load)."""
    from tinvest_signal_engine.adapters.visual_cards import render_volatility_card_png
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_signals_quick_keyboard,
    )
    from tinvest_signal_engine.domain.volatility_scanner import scan_moex_volatility

    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    levels = _load_dict(rc, "market:moex:levels")
    snap = scan_moex_volatility(prices, levels, top_n=5)
    if snap.total_scanned == 0:
        return None
    regime = RedisMarketRegimeStore(rc).load_regime()
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    session_lbl = format_session_phase_ru(regime.session_phase.value) if regime else "MOEX"
    png = render_volatility_card_png(snap, session_label=session_lbl, updated_label=now_msk)
    top_tickers = list(dict.fromkeys([
        *(b.ticker for b in snap.breakouts_up),
        *(b.ticker for b in snap.breakouts_down),
        *(w.ticker for w in snap.widest_range),
    ]))[:3]
    total_up = snap.total_breakouts_up or len(snap.breakouts_up)
    total_dn = snap.total_breakouts_down or len(snap.breakouts_down)
    caption = (
        f"<b>Волатильность и сжатие MOEX</b> · "
        f"Пробои PDH: {total_up} / PDL: {total_dn}"
    )
    return png, caption, build_signals_quick_keyboard(top_tickers)


def build_shadow_lab_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech PNG dashboard for /shadow from Redis (0 DB load)."""
    from tinvest_signal_engine.adapters.visual_cards import render_shadow_lab_png
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    payload = _load_dict(rc, "shadow:audit:latest")
    dets = list(payload.get("detectors") or [])
    if not dets:
        return None
    regime = RedisMarketRegimeStore(rc).load_regime()
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    session_lbl = format_session_phase_ru(regime.session_phase.value) if regime else "MOEX"
    png = render_shadow_lab_png(payload, session_label=session_lbl, updated_label=now_msk)
    cand_cnt = sum(
        1 for r in dets
        if str(r.get("gate_status") or "").upper() in {"CANDIDATE", "READY_FOR_REVIEW", "PROMOTE"}
    )
    caption = f"<b>Shadow Lab · Детекторы РФ</b> · Кандидаты: {cand_cnt} из {len(dets)}"
    kb = build_visual_cross_nav_keyboard([
        ("🎯 Типы", "nav:types"),
        ("⏰ Часы", "nav:hours"),
        ("❤️ Статус", "nav:health"),
    ])
    return png, caption, kb


def build_system_health_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build 1080x680 light fintech system health & LLM budget PNG (/health, 0 DB load)."""
    from tinvest_signal_engine.adapters.news_hub import KEY_CLUSTERS_ZSET
    from tinvest_signal_engine.adapters.redis_llm_budget import RedisLlmBudgetStore
    from tinvest_signal_engine.adapters.redis_price_alerts import RedisPriceAlertStore
    from tinvest_signal_engine.adapters.redis_trader_notes import RedisTraderNotesStore
    from tinvest_signal_engine.adapters.visual_cards import render_system_health_png
    from tinvest_signal_engine.domain.futures_expiration import (
        filter_front_month_forts_prices,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    regime = RedisMarketRegimeStore(rc).load_regime()
    budget = RedisLlmBudgetStore(rc).snapshot()
    news_hub = RedisNewsHubStore(rc)
    feeds = news_hub.load_feed_health()
    try:
        news_cnt = int(rc.zcard(KEY_CLUSTERS_ZSET) or 0)
    except Exception:
        news_cnt = 0
    prices = _load_dict(rc, "market:moex:prices")
    levels = _load_dict(rc, "market:moex:levels")
    alerts = RedisPriceAlertStore(rc).load()
    notes = RedisTraderNotesStore(rc).load()
    profile = RedisTraderProfileStore(rc).load()
    shadow = _load_dict(rc, "shadow:audit:latest")
    watchdog = _load_dict(rc, "stack:watchdog:latest")
    try:
        stats_ttl = int(rc.ttl("stats:channel_perf:obs:30d"))
    except Exception:
        stats_ttl = -2
    active_prices_cnt = len(filter_front_month_forts_prices(prices))
    dets = list(shadow.get("detectors") or [])
    cand_cnt = sum(
        1 for r in dets
        if str(r.get("gate_status") or "").upper() in {"CANDIDATE", "READY_FOR_REVIEW", "PROMOTE"}
    )
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    data = {
        "session_phase": regime.session_phase.value if regime else "MOEX",
        "llm_used": budget.total_used,
        "llm_limit": budget.daily_limit,
        "feed_health": feeds,
        "news_count": news_cnt,
        "prices_count": len(prices),
        "active_prices_count": active_prices_cnt,
        "levels_count": len(levels),
        "alerts_count": len(alerts),
        "notes_count": len(notes),
        "positions_count": len(profile.positions),
        "shadow_candidates": cand_cnt,
        "shadow_detectors": len(dets),
        "stats_cache_30d_ttl": stats_ttl,
        "watchdog_checked_at": str(watchdog.get("checked_at") or ""),
    }
    png = render_system_health_png(data, updated_label=now_msk)
    feeds_ok = sum(1 for v in feeds.values() if str(v).startswith("ok"))
    cache_lbl = f"Кэш 30д: {stats_ttl / 3600:.1f}ч" if stats_ttl > 0 else "Кэш 30д: холод."
    caption = (
        f"<b>Состояние системы</b> · LLM: {budget.utilization_pct:.1f}% · "
        f"Ленты: {feeds_ok}/{len(feeds)} OK · Shadow: {cand_cnt} канд. · {cache_lbl}"
    )
    kb = build_visual_cross_nav_keyboard([
        ("🧪 Shadow", "nav:shadow"),
        ("📋 Брифинг", "nav:digest"),
        ("🧭 Ширина", "nav:breadth"),
    ])
    return png, caption, kb


def build_divergence_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech diverging-bar PNG card for /divergence (0 DB load)."""
    from tinvest_signal_engine.adapters.visual_cards import render_divergence_card_png
    from tinvest_signal_engine.domain.divergence_radar import scan_market_divergences
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    regime_store = RedisMarketRegimeStore(rc)
    regime = regime_store.load_regime()
    quotes = regime_store.load_global_quotes()
    moex_prices = _load_dict(rc, "market:moex:prices")
    if not moex_prices and not quotes:
        return None
    snap = scan_market_divergences(quotes, moex_prices)
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    session_lbl = format_session_phase_ru(regime.session_phase.value) if regime else "MOEX"
    png = render_divergence_card_png(snap, session_label=session_lbl, updated_label=now_msk)
    all_items = sorted(
        snap.global_moex + snap.fx_exporters + snap.ord_pref,
        key=lambda x: abs(x.gap_pct),
        reverse=True,
    )
    if all_items:
        top = all_items[0]
        caption = (
            f"🔀 <b>Радар расхождений MOEX</b> · найдено {len(all_items)} · "
            f"топ: <b>{html.escape(top.pair_label)}</b> (Δ {_fmt_cap_pct(top.gap_pct)})"
        )
    else:
        caption = "🔀 <b>Радар расхождений MOEX</b> · значимых расхождений сейчас нет"
    kb = build_visual_cross_nav_keyboard([
        ("💵 FX РФ", "nav:fx"),
        ("🥇 Паритет", "nav:parity"),
        ("⚖️ Пары", "nav:pairs"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_breakout_radar_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech dual-column PNG radar for /breakouts (PDH / PDL, 0 DB load)."""
    from tinvest_signal_engine.adapters.visual_cards import render_breakout_radar_png
    from tinvest_signal_engine.domain.breakout_radar import scan_pdh_pdl_breakouts
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_signals_quick_keyboard,
        build_visual_cross_nav_keyboard,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    moex_prices = _load_dict(rc, "market:moex:prices")
    moex_levels = _load_dict(rc, "market:moex:levels")
    if not moex_levels:
        return None
    regime = RedisMarketRegimeStore(rc).load_regime()
    scan = scan_pdh_pdl_breakouts(moex_prices, moex_levels)
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    session_lbl = format_session_phase_ru(regime.session_phase.value) if regime else "MOEX"
    png = render_breakout_radar_png(scan, session_label=session_lbl, updated_label=now_msk)
    total_above = scan.total_above_pdh or len(scan.above_pdh)
    total_below = scan.total_below_pdl or len(scan.below_pdl)
    total_near = scan.total_near_levels or len(scan.near_levels)
    caption = (
        f"🚀 <b>Пробои PDH / PDL MOEX</b> · вверх: {total_above} · "
        f"вниз: {total_below} · вплотную: {total_near}"
    )
    top_tickers = list(dict.fromkeys([
        it.ticker for it in (scan.above_pdh + scan.below_pdl + scan.near_levels)
    ]))[:3]
    rows: list[list[dict[str, str]]] = []
    q_kb = build_signals_quick_keyboard(top_tickers)
    if q_kb is not None:
        rows.extend(q_kb["inline_keyboard"])  # type: ignore[arg-type]
    nav_kb = build_visual_cross_nav_keyboard([
        ("🧭 Ширина", "nav:breadth"),
        ("⚡ Волат.", "nav:vol"),
        ("☰ Меню", "nav:menu"),
    ])
    if nav_kb is not None:
        rows.extend(nav_kb["inline_keyboard"])  # type: ignore[arg-type]
    kb: dict[str, object] | None = {"inline_keyboard": rows} if rows else None
    return png, caption, kb


def build_top_tickers_card(*, days: int = 14) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech PNG leaderboard for /toptickers with 7/14/30d switcher + chart buttons."""
    from tinvest_signal_engine.adapters.visual_cards import render_top_tickers_png
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_signals_quick_keyboard,
        build_stats_window_keyboard,
    )

    win_days = max(1, min(90, int(days)))
    rows = fetch_top_signal_tickers(days=win_days)
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_top_tickers_png(rows, days=win_days, updated_label=now_msk)
    ordered = sorted(rows, key=lambda r: (r.win_rate_pct, r.avg_return_pct, r.count), reverse=True)
    if ordered:
        top = ordered[0]
        caption = (
            f"🏆 <b>Лучшие тикеры по сигналам ({win_days} дн.)</b> · "
            f"лидер: <code>{html.escape(top.ticker)}</code> ({top.win_rate_pct:.0f}% в плюс, n={top.count})"
        )
    else:
        caption = f"🏆 <b>Лучшие тикеры по сигналам ({win_days} дн.)</b> · недостаточно данных"
    kb_rows: list[list[dict[str, str]]] = []
    win_kb = build_stats_window_keyboard("tt", active_days=win_days)
    if win_kb is not None:
        kb_rows.extend(win_kb["inline_keyboard"])  # type: ignore[arg-type]
    q_kb = build_signals_quick_keyboard([r.ticker for r in ordered[:3]])
    if q_kb is not None:
        kb_rows.extend(q_kb["inline_keyboard"])  # type: ignore[arg-type]
    kb: dict[str, object] | None = {"inline_keyboard": kb_rows} if kb_rows else None
    return png, caption, kb


def build_futures_expiration_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech quarterly expiration calendar PNG for /exp (0 DB load)."""
    from tinvest_signal_engine.adapters.visual_cards import (
        render_futures_expiration_png,
    )
    from tinvest_signal_engine.domain.futures_expiration import (
        upcoming_quarterly_expirations,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    now_msk_dt = datetime.now(tz=UTC) + timedelta(hours=3)
    items = upcoming_quarterly_expirations(now_msk_dt.date(), count=4)
    if not items:
        return None
    png = render_futures_expiration_png(items, updated_label=now_msk_dt.strftime("%H:%M МСК"))
    first = items[0]
    caption = (
        f"⏳ <b>Экспирация MOEX FORTS</b> · ближайшая: "
        f"<b>{html.escape(first.month_name_ru)} ({html.escape(first.quarter_code)})</b> — "
        f"<code>{first.expiration_date:%d.%m.%Y}</code> ({first.days_left} дн.)"
    )
    kb = build_visual_cross_nav_keyboard([
        ("📈 Кривые", "nav:curve"),
        ("⚖️ Базис", "nav:basis"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_moex_session_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech 1080x680 24h MOEX/FORTS session timeline PNG for /session."""
    from tinvest_signal_engine.adapters.visual_cards import render_moex_session_png
    from tinvest_signal_engine.domain.moex_schedule import compute_moex_session_clock
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    now_utc = datetime.now(tz=UTC)
    msk = now_utc.astimezone(timezone(timedelta(hours=3)))
    clock = compute_moex_session_clock(now_utc)
    png = render_moex_session_png(clock, current_minute_msk=msk.hour * 60 + msk.minute)
    caption = (
        f"🕒 <b>Сессия MOEX</b> · {clock.now_msk_str} · "
        f"далее: {html.escape(clock.next_event_title)} · через <b>{html.escape(clock.countdown_str)}</b>"
    )
    kb = build_visual_cross_nav_keyboard([
        ("🫀 Пульс", "nav:pulse"),
        ("🚀 Пробои", "nav:breakouts"),
        ("📅 События", "nav:events"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_signal_stats_card(*, days: int = 7) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech delivered-signal performance PNG for /stats with 7/14/30d switcher."""
    from tinvest_signal_engine.adapters.visual_cards import render_signal_stats_png
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_stats_window_keyboard,
        build_visual_cross_nav_keyboard,
    )

    win_days = max(1, min(90, int(days)))
    rows = fetch_signal_type_stats(days=win_days)
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_signal_stats_png(rows, days=win_days, updated_label=now_msk)
    total_n = sum(r.count for r in rows)
    total_pos = sum(r.positive_count for r in rows)
    overall_wr = (total_pos / total_n) * 100.0 if total_n > 0 else 0.0
    cum_pct = sum(r.avg_return_pct * r.count for r in rows)
    if total_n > 0:
        caption = (
            f"📊 <b>Статистика сигналов ({win_days} дн.)</b> · оценено: {total_n} · "
            f"в плюс: <b>{overall_wr:.0f}%</b> ({total_pos}/{total_n}) · сумма: <b>{_fmt_cap_pct(cum_pct)}</b>"
        )
    else:
        caption = f"📊 <b>Статистика сигналов ({win_days} дн.)</b> · оценённых доставок пока нет"
    kb_rows: list[list[dict[str, str]]] = []
    win_kb = build_stats_window_keyboard("st", active_days=win_days)
    if win_kb is not None:
        kb_rows.extend(win_kb["inline_keyboard"])  # type: ignore[arg-type]
    nav_kb = build_visual_cross_nav_keyboard([
        ("🎯 Все типы", "nav:types"),
        ("🏆 Тикеры", "nav:toptickers"),
        ("📡 Сигналы", "nav:signals"),
    ])
    if nav_kb is not None:
        kb_rows.extend(nav_kb["inline_keyboard"])  # type: ignore[arg-type]
    kb: dict[str, object] | None = {"inline_keyboard": kb_rows} if kb_rows else None
    return png, caption, kb


def build_cbr_benchmark_card(
    *,
    key_rate_pct: float | None = None,
    target_yield_pct: float | None = None,
) -> tuple[bytes, str, dict[str, object] | None]:
    """Build light fintech CBR key-rate & LQDT/TMON benchmark PNG (/cbr, 0 DB load)."""
    from tinvest_signal_engine.adapters.visual_cards import render_cbr_benchmark_png
    from tinvest_signal_engine.domain.cbr_benchmark import (
        DEFAULT_CBR_KEY_RATE_PCT,
        compute_cbr_benchmark,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    rate = DEFAULT_CBR_KEY_RATE_PCT if key_rate_pct is None else float(key_rate_pct)
    res = compute_cbr_benchmark(rate, target_yield_pct=target_yield_pct)
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_cbr_benchmark_png(res, updated_label=now_msk)
    alpha_part = (
        f" · альфа идеи: <b>{_fmt_cap_pp(res.alpha_vs_mmf_pct)}</b>"
        if res.alpha_vs_mmf_pct is not None
        else ""
    )
    caption = (
        f"🏦 <b>Ориентир КС ЦБ РФ {res.key_rate_pct:.2f}%</b> · "
        f"LQDT после 13%: <b>{res.mmf_net_annual_pct:.2f}%</b> · "
        f"порог акций: <b>{res.equity_hurdle_annual_pct:.2f}%</b>{alpha_part}"
    )
    kb = build_visual_cross_nav_keyboard([
        ("💵 FX РФ", "nav:fx"),
        ("🧭 Ширина", "nav:breadth"),
        ("⏳ Экспир.", "nav:exp"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_pivot_levels_card(ticker: str) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech Pivot Points ladder PNG card for /pivot and sig:pivot:*."""
    from tinvest_signal_engine.adapters.visual_cards import render_pivot_levels_png
    from tinvest_signal_engine.domain.pivot_levels import (
        _fmt_price,
        compute_pivot_levels,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_signal_action_keyboard,
    )

    clean = (ticker or "").upper().split("_")[0].strip()
    if not clean:
        return None
    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    levels = _load_dict(rc, "market:moex:levels")
    resolved_p, p_row = _find_moex_entry(prices, clean)
    resolved_l, l_row = _find_moex_entry(levels, clean)
    if not l_row:
        return None
    resolved = resolved_l or resolved_p or clean
    try:
        pdh = float(l_row["pdh"])
        pdl = float(l_row["pdl"])
        prev_close = float(l_row.get("prev_close") or l_row.get("last") or 0.0)
        last_price = float((p_row or {}).get("last") or l_row.get("last") or prev_close)
        res = compute_pivot_levels(
            resolved,
            pdh=pdh,
            pdl=pdl,
            prev_close=prev_close,
            last_price=last_price,
        )
    except Exception:
        return None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_pivot_levels_png(res, updated_label=now_msk)
    caption = (
        f"📐 <b>Уровни Пивот · {html.escape(res.ticker)}</b> · цена <code>{_fmt_price(res.last_price)}</code> · "
        f"Pivot <code>{_fmt_price(res.pivot)}</code> ({_fmt_cap_pct(res.dist_to_pivot_pct)}) · {html.escape(res.zone_label_ru)}"
    )
    return png, caption, build_signal_action_keyboard(res.ticker)


def build_atr_stop_plan_card(
    ticker: str,
    *,
    multiplier: float = 1.5,
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech dual-column ATR stop & 2R/3R target planner PNG (/atr, sig:atr:*)."""
    from tinvest_signal_engine.adapters.visual_cards import render_atr_plan_png
    from tinvest_signal_engine.domain.atr_stops import _fmt_price, compute_atr_stop_plan
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_signal_action_keyboard,
    )

    clean = (ticker or "").upper().split("_")[0].strip()
    if not clean:
        return None
    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    levels = _load_dict(rc, "market:moex:levels")
    resolved_p, p_row = _find_moex_entry(prices, clean)
    resolved_l, l_row = _find_moex_entry(levels, clean)
    resolved = resolved_l or resolved_p or clean

    last_price = 0.0
    for src in (p_row, l_row):
        if src and src.get("last") is not None:
            try:
                val = float(src["last"])
                if val > 0:
                    last_price = val
                    break
            except (TypeError, ValueError):
                pass
    if last_price <= 0:
        return None

    ranges: list[float] = []
    if l_row and l_row.get("pdh") is not None and l_row.get("pdl") is not None:
        try:
            r = float(l_row["pdh"]) - float(l_row["pdl"])
            if r > 0:
                ranges.append(r)
        except (TypeError, ValueError):
            pass
    if not ranges:
        return None

    try:
        plan = compute_atr_stop_plan(
            resolved,
            last_price,
            ranges,
            multiplier=multiplier,
            source_note="по диапазону PDH–PDL пред. сессии",
        )
    except ValueError:
        return None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_atr_plan_png(plan, updated_label=now_msk)
    caption = (
        f"🛡 <b>ATR-план стопа · {plan.ticker}</b> · ATR {plan.atr_pct:.2f}% · "
        f"стоп {plan.multiplier:g}× = <b>{plan.stop_distance_pct:.2f}%</b> · "
        f"Лонг стоп <code>{_fmt_price(plan.long_stop)}</code> / Шорт стоп <code>{_fmt_price(plan.short_stop)}</code>"
    )
    return png, caption, build_signal_action_keyboard(plan.ticker)


def build_rr_card(
    raw_entry: str,
    stop_val: float,
    target_val: float,
) -> tuple[bytes, str, dict[str, object] | None]:
    """Build light fintech Risk:Reward & EV ladder PNG card for /rr."""
    from tinvest_signal_engine.adapters.visual_cards import render_rr_card_png
    from tinvest_signal_engine.domain.rr_calculator import compute_risk_reward
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_signal_action_keyboard,
        build_visual_cross_nav_keyboard,
    )

    token = (raw_entry or "").strip()
    try:
        entry_val = float(token.replace(",", "."))
        lbl = ""
    except ValueError:
        tkr = token.upper().split("_")[0].strip()
        rc = build_redis_client()
        moex_prices = _load_dict(rc, "market:moex:prices") if rc is not None else {}
        hit = _resolve_canonical_ticker_price(tkr, moex_prices)
        if hit is None:
            raise ValueError(f"Не найдена актуальная цена для {tkr}.") from None
        lbl, entry_val = hit

    res = compute_risk_reward(entry_val, stop_val, target_val, label=lbl)
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_rr_card_png(res, updated_label=now_msk)
    dir_ru = "ЛОНГ" if res.direction == "long" else "ШОРТ"
    sfx = f" · {res.label}" if res.label else ""
    caption = (
        f"📐 <b>R:R{sfx}</b> ({dir_ru}) · <b>1 : {res.rr_ratio:.2f}</b> · "
        f"безубыток <b>{res.breakeven_win_rate_pct:.1f}%</b> · EV(50%) = <code>{_fmt_cap_num(res.ev_at_50_r)}R</code>"
    )
    kb = (
        build_signal_action_keyboard(res.label, res.direction)
        if res.label
        else build_visual_cross_nav_keyboard([
            ("🧭 Рынок", "nav:market"),
            ("🚀 Пробои", "nav:breakouts"),
            ("☰ Меню", "nav:menu"),
        ])
    )
    return png, caption, kb


def build_bond_yield_card(
    price_pct: float,
    annual_coupon_rub: float,
    years_to_maturity: float,
    *,
    coupons_per_year: int = 2,
) -> tuple[bytes, str, dict[str, object] | None]:
    """Build light fintech OFZ/bond YTM vs LQDT benchmark PNG card for /bond."""
    from tinvest_signal_engine.adapters.visual_cards import render_bond_yield_png
    from tinvest_signal_engine.domain.bond_calculator import compute_bond_yield
    from tinvest_signal_engine.domain.cbr_benchmark import compute_cbr_benchmark
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    res = compute_bond_yield(
        price_pct,
        annual_coupon_rub,
        years_to_maturity,
        coupons_per_year=coupons_per_year,
    )
    lqdt_net = compute_cbr_benchmark().mmf_net_annual_pct
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_bond_yield_png(res, lqdt_net_benchmark_pct=lqdt_net, updated_label=now_msk)
    caption = (
        f"🏛 <b>ОФЗ / Облигация</b> · цена <code>{res.price_pct:.2f}%</code> · "
        f"<b>YTM {res.ytm_gross_pct:.2f}%</b> · после 13%: <b>{res.ytm_net_pct:.2f}%</b> "
        f"(к LQDT: {_fmt_cap_pp(res.ytm_net_pct - lqdt_net)})"
    )
    kb = build_visual_cross_nav_keyboard([
        ("💵 FX РФ", "nav:fx"),
        ("🧭 Ширина", "nav:breadth"),
        ("⏳ Экспир.", "nav:exp"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_ru_tax_card(
    gross_profit_rub: float,
    *,
    loss_offset_rub: float = 0.0,
) -> tuple[bytes, str, dict[str, object] | None]:
    """Build light fintech Russian progressive NDFL (13%/15%) PNG card for /tax."""
    from tinvest_signal_engine.adapters.visual_cards import render_ru_tax_png
    from tinvest_signal_engine.domain.ru_tax_calculator import (
        _fmt_rub,
        compute_ru_investment_tax,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    res = compute_ru_investment_tax(gross_profit_rub, loss_offset_rub=loss_offset_rub)
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_ru_tax_png(res, updated_label=now_msk)
    caption = (
        f"🧾 <b>НДФЛ инвестора РФ</b> · налог <b>{_fmt_rub(res.total_tax_rub)}</b> "
        f"(эфф. {res.effective_rate_pct:.2f}%) · чистая прибыль <b>{_fmt_rub(res.net_profit_rub)}</b>"
    )
    kb = build_visual_cross_nav_keyboard([
        ("💵 FX РФ", "nav:fx"),
        ("💼 Портфель", "nav:portfolio"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_compound_growth_card(
    *,
    start_rub: float,
    monthly_pct: float,
    months: int,
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech compound growth curve PNG card for /compound."""
    from tinvest_signal_engine.adapters.visual_cards import render_compound_growth_png
    from tinvest_signal_engine.domain.compound_calculator import (
        _fmt_rub,
        compute_compound_growth,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    res = compute_compound_growth(start_rub=start_rub, monthly_pct=monthly_pct, months=months)
    if res is None:
        return None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_compound_growth_png(res, updated_label=now_msk)
    caption = (
        f"📈 <b>Сложный процент ({res.monthly_pct:g}%/мес. · {res.months} мес.)</b> · "
        f"<code>{_fmt_rub(res.start_rub)} ₽</code> → <b>{_fmt_rub(res.final_rub)} ₽</b> "
        f"(после 13%: <b>{_fmt_rub(res.net_after_ndfl_rub)} ₽</b>)"
    )
    kb = build_visual_cross_nav_keyboard([
        ("🗓 Неделя", "nav:week"),
        ("💼 Портфель", "nav:portfolio"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_dividend_card(
    raw_price: str,
    div_rub: float,
    *,
    qty: float | None = None,
) -> tuple[bytes, str, dict[str, object] | None]:
    """Build light fintech dividend yield & gap visualizer PNG card for /div."""
    from tinvest_signal_engine.adapters.visual_cards import render_dividend_card_png
    from tinvest_signal_engine.domain.cbr_benchmark import compute_cbr_benchmark
    from tinvest_signal_engine.domain.dividend_calculator import compute_dividend_math
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_signal_action_keyboard,
        build_visual_cross_nav_keyboard,
    )

    token = (raw_price or "").strip()
    is_ticker = False
    try:
        px_val = float(token.replace(",", "."))
        lbl = f"Цена {px_val:g}"
    except ValueError:
        tkr = token.upper().split("_")[0].strip()
        rc = build_redis_client()
        moex_prices = _load_dict(rc, "market:moex:prices") if rc is not None else {}
        hit = _resolve_canonical_ticker_price(tkr, moex_prices)
        if hit is None:
            raise ValueError(f"Не найдена актуальная цена для {tkr}.") from None
        lbl, px_val = hit
        is_ticker = True

    res = compute_dividend_math(label=lbl, price=px_val, div_rub=div_rub, qty=qty)
    if res is None:
        raise ValueError("Проверьте ввод: цена и дивиденд должны быть > 0, дивиденд < цены.")
    lqdt_net = compute_cbr_benchmark().mmf_net_annual_pct
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_dividend_card_png(res, lqdt_net_benchmark_pct=lqdt_net, updated_label=now_msk)
    caption = (
        f"💵 <b>Дивиденды · {res.label}</b> · "
        f"<b>{res.net_yield_pct:.2f}%</b> чистыми (до НДФЛ {res.gross_yield_pct:.2f}%) · "
        f"гэп: <code>{res.expected_gap_price:.2f}</code> (+{res.gap_recovery_pct:.2f}%)"
    )
    kb = (
        build_signal_action_keyboard(res.label)
        if is_ticker
        else build_visual_cross_nav_keyboard([
            ("💵 FX РФ", "nav:fx"),
            ("💼 Портфель", "nav:portfolio"),
            ("☰ Меню", "nav:menu"),
        ])
    )
    return png, caption, kb


def build_margin_carry_card(
    *,
    notional_rub: float,
    leverage: float,
    annual_rate_pct: float = 22.0,
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech margin-loan carry cost & margin-call PNG card for /margin."""
    from tinvest_signal_engine.adapters.visual_cards import render_margin_carry_png
    from tinvest_signal_engine.domain.margin_calculator import (
        _fmt_rub,
        compute_margin_carry,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    res = compute_margin_carry(
        notional_rub=notional_rub,
        leverage=leverage,
        annual_rate_pct=annual_rate_pct,
    )
    if res is None:
        return None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_margin_carry_png(res, updated_label=now_msk)
    caption = (
        f"🏦 <b>Стоимость плеча ({res.leverage:g}× · {res.annual_rate_pct:g}%)</b> · "
        f"перенос: <b>{_fmt_rub(res.monthly_cost_rub)} ₽/мес.</b> · "
        f"маржин-колл ~<b>-{res.approx_margin_call_drop_pct:.1f}%</b>"
    )
    kb = build_visual_cross_nav_keyboard([
        ("🧪 Стресс", "nav:stress"),
        ("💼 Портфель", "nav:portfolio"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_kelly_card(
    *,
    win_rate_pct: float | None = None,
    avg_win_pct: float | None = None,
    avg_loss_pct: float | None = None,
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech Kelly Criterion allocation PNG card for /kelly."""
    from tinvest_signal_engine.adapters.redis_trade_journal import (
        RedisTradeJournalStore,
    )
    from tinvest_signal_engine.adapters.visual_cards import render_kelly_card_png
    from tinvest_signal_engine.domain.kelly_calculator import compute_kelly
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    if win_rate_pct is not None and avg_win_pct is not None and avg_loss_pct is not None:
        res = compute_kelly(
            win_rate_pct=win_rate_pct,
            avg_win_pct=avg_win_pct,
            avg_loss_pct=abs(avg_loss_pct),
            source_label="Ручной ввод",
        )
    else:
        rc = build_redis_client()
        if rc is None:
            return None
        trades = RedisTradeJournalStore(rc).load()
        wins = [t.pnl_pct for t in trades if t.pnl_pct > 0]
        losses = [abs(t.pnl_pct) for t in trades if t.pnl_pct < 0]
        if len(trades) < 5 or not wins or not losses:
            return None
        res = compute_kelly(
            win_rate_pct=(len(wins) / len(trades)) * 100.0,
            avg_win_pct=sum(wins) / len(wins),
            avg_loss_pct=sum(losses) / len(losses),
            source_label=f"Дневник ({len(trades)} сд.)",
        )
    if res is None:
        return None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_kelly_card_png(res, updated_label=now_msk)
    caption = (
        f"🎯 <b>Формула Келли ({res.source_label})</b> · "
        f"EV: <b>{_fmt_cap_pct(res.expectancy_pct)}</b> · "
        f"1/2 Келли: <b>{res.half_kelly_pct:.1f}%</b> · 1/4: <code>{res.quarter_kelly_pct:.1f}%</code>"
    )
    kb = build_visual_cross_nav_keyboard([
        ("📒 Дневник", "nav:journal"),
        ("🧪 Стресс", "nav:stress"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_position_size_card(
    ticker: str,
    stop_token: str,
    *,
    risk_rub: float | None = None,
) -> tuple[bytes, str, dict[str, object] | None]:
    """Build light fintech position sizer & R-multiple map PNG card for /riskcalc."""
    from tinvest_signal_engine.adapters.visual_cards import render_position_size_png
    from tinvest_signal_engine.domain.risk_calculator import (
        _fmt_num,
        compute_position_size,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_signal_action_keyboard,
    )

    clean = (ticker or "").upper().split("_")[0].strip()
    rc = build_redis_client()
    moex_prices = _load_dict(rc, "market:moex:prices") if rc is not None else {}
    profile = RedisTraderProfileStore(rc).load() if rc is not None else None
    hit = _resolve_canonical_ticker_price(clean, moex_prices)
    if hit is None:
        raise ValueError(f"Не найдена актуальная цена для {clean}.")
    clean, entry_px = hit
    plan, err = compute_position_size(
        ticker=clean,
        entry_price=entry_px,
        stop_token=stop_token,
        risk_rub=risk_rub,
        profile_risk_rub=profile.risk_rub if profile is not None else None,
    )
    if plan is None:
        raise ValueError(err)
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_position_size_png(plan, updated_label=now_msk)
    side_ru = "ЛОНГ" if plan.side == "long" else "ШОРТ"
    pos_s = f"{plan.position_value_rub:,.0f}".replace(",", " ")
    risk_s = f"{plan.risk_rub:,.0f}".replace(",", " ")
    caption = (
        f"🛡 <b>Позиция · {html.escape(plan.ticker)} ({side_ru})</b> · объём <b>{pos_s} ₽</b> · "
        f"риск <code>{risk_s} ₽</code> · 2R: <code>{_fmt_num(plan.tp_2r)}</code> / 3R: <code>{_fmt_num(plan.tp_3r)}</code>"
    )
    return png, caption, build_signal_action_keyboard(plan.ticker, plan.side)


def build_fee_breakdown_card(
    raw_entry: str,
    qty: float,
    *,
    side: str = "long",
) -> tuple[bytes, str, dict[str, object] | None]:
    """Build light fintech MOEX commission & NDFL scenario ladder PNG card for /fee."""
    from tinvest_signal_engine.adapters.visual_cards import render_fee_breakdown_png
    from tinvest_signal_engine.domain.moex_fee_calculator import (
        _fmt_px,
        _fmt_rub,
        compute_moex_fee_breakdown,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_signal_action_keyboard,
        build_visual_cross_nav_keyboard,
    )

    token = (raw_entry or "").strip()
    is_ticker = False
    try:
        entry_val = float(token.replace(",", "."))
        lbl = f"Вход {entry_val:g}"
    except ValueError:
        tkr = token.upper().split("_")[0].strip()
        rc = build_redis_client()
        moex_prices = _load_dict(rc, "market:moex:prices") if rc is not None else {}
        hit = _resolve_canonical_ticker_price(tkr, moex_prices)
        if hit is None:
            raise ValueError(f"Не найдена актуальная цена для {tkr}.") from None
        lbl, entry_val = hit
        is_ticker = True

    fb = compute_moex_fee_breakdown(label=lbl, entry_price=entry_val, qty=qty, side=side)
    if fb is None:
        raise ValueError("Проверьте ввод: цена и количество должны быть больше нуля.")
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_fee_breakdown_png(fb, updated_label=now_msk)
    side_ru = "ЛОНГ" if fb.side == "long" else "ШОРТ"
    caption = (
        f"💰 <b>Комиссии и НДФЛ · {fb.label} ({side_ru})</b> · "
        f"круг: <b>{_fmt_rub(fb.roundtrip_fee_rub)} ₽</b> · безубыток: <code>{_fmt_px(fb.breakeven_price)}</code>"
    )
    kb = (
        build_signal_action_keyboard(fb.label, fb.side)
        if is_ticker
        else build_visual_cross_nav_keyboard([
            ("💼 Портфель", "nav:portfolio"),
            ("🧭 Рынок", "nav:market"),
            ("☰ Меню", "nav:menu"),
        ])
    )
    return png, caption, kb


def build_trade_pnl_card(
    entry_price: float,
    exit_price: float,
    qty: float,
    *,
    side: str = "long",
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech net trade P&L waterfall PNG card for /pnl."""
    from tinvest_signal_engine.adapters.visual_cards import render_trade_pnl_png
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )
    from tinvest_signal_engine.domain.trade_math import _fmt_rub, compute_trade_pnl

    res = compute_trade_pnl(entry_price=entry_price, exit_price=exit_price, qty=qty, side=side)
    if res is None:
        return None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_trade_pnl_png(res, updated_label=now_msk)
    side_ru = "ЛОНГ" if res.side == "long" else "ШОРТ"
    dot = "🟢" if res.net_rub >= 0 else "🔴"
    caption = (
        f"{dot} <b>Итог сделки ({side_ru})</b> · {_fmt_cap_pct(res.move_pct)} · "
        f"чистыми: <b>{_fmt_rub(res.net_rub)} ₽</b> (расходы: {_fmt_rub(res.commission_rub + res.tax_rub)} ₽)"
    )
    kb = build_visual_cross_nav_keyboard([
        ("📒 Дневник", "nav:journal"),
        ("💼 Портфель", "nav:portfolio"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_avg_entry_card(
    legs: Sequence[tuple[float, float]],
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech position averaging PNG card for /avg."""
    from tinvest_signal_engine.adapters.visual_cards import render_avg_entry_png
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )
    from tinvest_signal_engine.domain.trade_math import (
        _fmt_px,
        _fmt_rub,
        compute_average_entry,
    )

    res = compute_average_entry(legs)
    if res is None:
        return None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_avg_entry_png(res, updated_label=now_msk)
    caption = (
        f"⚖️ <b>Средняя входа:</b> <code>{_fmt_px(res.avg_price)}</code> ({_fmt_cap_pct(res.delta_vs_first_pct)} к 1-й) · "
        f"безубыток: <code>{_fmt_px(res.breakeven_long)}</code> · "
        f"объём: <b>{_fmt_rub(res.total_cost_rub)} ₽</b>"
    )
    kb = build_visual_cross_nav_keyboard([
        ("💼 Портфель", "nav:portfolio"),
        ("🧪 Стресс", "nav:stress"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_recent_signals_card(
    *,
    limit: int = 6,
    ticker: str | None = None,
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech live delivered signal tape PNG card (/signals)."""
    from tinvest_signal_engine.adapters.visual_cards import render_recent_signals_png
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_main_menu_keyboard,
        build_signals_quick_keyboard,
    )

    lim = max(1, min(8, int(limit)))
    items = fetch_recent_delivered_signals(limit=lim, ticker=ticker)
    if not items:
        return None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    t_flt = (ticker or "").upper().split("_")[0].strip()
    png = render_recent_signals_png(items, ticker_filter=t_flt, updated_label=now_msk)
    flt_note = f" по <b>{html.escape(t_flt)}</b>" if t_flt else ""
    caption = f"📡 <b>Лента сигналов</b>{flt_note} · последние {len(items)}"
    kb = build_signals_quick_keyboard([it.ticker for it in items]) or build_main_menu_keyboard()
    return png, caption, kb


def build_trade_journal_card(
    *,
    days: int = 30,
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech personal trade journal equity & stats PNG card (/journal)."""
    from tinvest_signal_engine.adapters.redis_trade_journal import (
        RedisTradeJournalStore,
    )
    from tinvest_signal_engine.adapters.visual_cards import render_trade_journal_png
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )
    from tinvest_signal_engine.domain.trade_journal import (
        compute_journal_stats,
        detect_anti_tilt_warning,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    d_lim = max(1, min(365, int(days)))
    trades = RedisTradeJournalStore(rc).load()
    stats = compute_journal_stats(trades, days=d_lim)
    cnt = int(stats.get("count") or 0)
    if cnt == 0:
        return None
    warn = detect_anti_tilt_warning(trades)
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_trade_journal_png(trades, days=d_lim, anti_tilt_warning=warn, updated_label=now_msk)
    wr = float(stats.get("win_rate") or 0.0)
    tot = float(stats.get("total_pct") or 0.0)
    caption = f"📒 <b>Дневник сделок ({d_lim} дн.)</b> · сделок: <code>{cnt}</code> · в плюс: <code>{wr:.0f}%</code> · итог: <b>{_fmt_cap_pct(tot)}</b>"
    kb = build_visual_cross_nav_keyboard([
        ("💼 Портфель", "nav:portfolio"),
        ("🧪 Стресс", "nav:stress"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_paper_portfolio_card(
    *,
    user_id: str,
    user_name: str,
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech Paper Trading portfolio PNG card (/paper)."""
    from tinvest_signal_engine.adapters.redis_paper_trading import (
        RedisPaperTradingStore,
    )
    from tinvest_signal_engine.adapters.visual_cards import render_paper_portfolio_png
    from tinvest_signal_engine.domain.paper_trading import STARTING_CASH_RUB
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    moex_prices = _load_dict(rc, "market:moex:prices")
    store = RedisPaperTradingStore(rc)
    all_accs = store.load_all()
    acc = store.get_or_create(user_id, user_name)
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_paper_portfolio_png(acc, moex_prices=moex_prices, all_accounts=all_accs, updated_label=now_msk)
    eq = acc.equity_rub(moex_prices)
    ret_pct = ((eq - STARTING_CASH_RUB) / STARTING_CASH_RUB) * 100.0
    caption = (
        f"🎮 <b>Paper Trading · {acc.user_name}</b> · "
        f"капитал: <b>{eq:,.0f} ₽</b> ({_fmt_cap_pct(ret_pct)}) · позиций: {len(acc.positions)}"
    ).replace(",", " ")
    kb = build_visual_cross_nav_keyboard([
        ("🧪 Стресс", "nav:stress"),
        ("🫀 Пульс", "nav:pulse"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_watchlist_board_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech live watchlist board PNG card (/watch)."""
    from tinvest_signal_engine.adapters.visual_cards import render_watchlist_board_png
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_signals_quick_keyboard,
        build_visual_cross_nav_keyboard,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    profile = RedisTraderProfileStore(rc).load()
    if not profile.watchlist:
        return None
    moex_prices = _load_dict(rc, "market:moex:prices")
    moex_levels = _load_dict(rc, "market:moex:levels")
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_watchlist_board_png(
        profile.watchlist,
        moex_prices=moex_prices,
        moex_levels=moex_levels,
        updated_label=now_msk,
    )
    n_watch = len(profile.watchlist)
    if n_watch % 10 == 1 and n_watch % 100 != 11:
        w_word = "бумага"
    elif 2 <= n_watch % 10 <= 4 and not (12 <= n_watch % 100 <= 14):
        w_word = "бумаги"
    else:
        w_word = "бумаг"
    caption = f"★ <b>Избранное</b> · {n_watch} {w_word} · изменить: <code>/watch SBER GD NG</code>"
    kb = build_signals_quick_keyboard(list(profile.watchlist)[:5]) or build_visual_cross_nav_keyboard([
        ("🫀 Пульс", "nav:pulse"),
        ("🚀 Пробои", "nav:breakouts"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_key_levels_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech PDH/PDL range-strip gauge PNG card (/levels)."""
    from tinvest_signal_engine.adapters.visual_cards import render_key_levels_png
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_compass_nav_keyboard,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    moex_levels = _load_dict(rc, "market:moex:levels")
    if not moex_levels:
        return None
    moex_prices = _load_dict(rc, "market:moex:prices")
    profile = RedisTraderProfileStore(rc).load()
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_key_levels_png(
        moex_levels,
        priority_tickers=profile.watchlist,
        prices_map=moex_prices,
        updated_label=now_msk,
    )
    caption = "📐 <b>Ключевые уровни дня · PDH / PDL</b> · MOEX и FORTS"
    return png, caption, build_compass_nav_keyboard("levels")


def build_metals_board_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech global commodities & Au/Ag PNG card (/metals)."""
    from tinvest_signal_engine.adapters.visual_cards import render_metals_board_png
    from tinvest_signal_engine.domain.fx_contour import compute_fx_contour_snapshot
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_compass_nav_keyboard,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    quotes = RedisMarketRegimeStore(rc).load_global_quotes()
    metal_symbols = {"GC=F", "SI=F", "PL=F", "PA=F", "HG=F", "BZ=F", "NG=F"}
    if not any(q.symbol in metal_symbols for q in quotes):
        return None
    brent_rub: float | None = None
    brent_q = next((q for q in quotes if q.symbol == "BZ=F" and q.price > 0), None)
    if brent_q is not None:
        si_px = compute_fx_contour_snapshot(_load_dict(rc, "market:moex:prices"), quotes).si_usdrub
        if si_px is not None and si_px > 0:
            brent_rub = brent_q.price * si_px
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_metals_board_png(quotes, brent_rub=brent_rub, updated_label=now_msk)
    caption = "🥇 <b>Глобальное сырьё и металлы</b> · ориентиры FORTS"
    return png, caption, build_compass_nav_keyboard("metals")


def build_portfolio_radar_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech unified /portfolio risk radar PNG card."""
    from tinvest_signal_engine.adapters.redis_price_alerts import RedisPriceAlertStore
    from tinvest_signal_engine.adapters.redis_trade_journal import (
        RedisTradeJournalStore,
    )
    from tinvest_signal_engine.adapters.visual_cards import render_portfolio_radar_png
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    profile = RedisTraderProfileStore(rc).load()
    alerts = RedisPriceAlertStore(rc).load()
    journal = RedisTradeJournalStore(rc).load()
    moex_prices = _load_dict(rc, "market:moex:prices")
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_portfolio_radar_png(
        profile=profile,
        alerts=alerts,
        journal=journal,
        moex_prices=moex_prices,
        updated_label=now_msk,
    )
    caption = (
        f"🧭 <b>Портфель и риск-радар</b> · позиций: {len(profile.positions)} · "
        f"алертов: {len(alerts)}"
    )
    kb = build_visual_cross_nav_keyboard([
        ("🧪 Стресс", "nav:stress"),
        ("📒 Дневник", "nav:journal"),
        ("★ Избранное", "nav:watch"),
    ])
    return png, caption, kb


def build_market_compass_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech MOEX market compass PNG card (/market)."""
    from tinvest_signal_engine.adapters.visual_cards import render_market_compass_png
    from tinvest_signal_engine.domain.market_regime import (
        _EQUITY_LABELS_RU,
        _PHASE_LABELS_RU,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_compass_nav_keyboard,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    rstore = RedisMarketRegimeStore(rc)
    regime = rstore.load_regime()
    if regime is None:
        return None
    quotes = rstore.load_global_quotes()
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_market_compass_png(regime, global_quotes=quotes, updated_label=now_msk)
    phase = _PHASE_LABELS_RU.get(regime.session_phase, regime.session_phase.value)
    eq = _EQUITY_LABELS_RU.get(regime.equity_regime, regime.equity_regime.value)
    caption = f"🧭 <b>Компас рынка · MOEX</b> · {phase} · {eq}"
    return png, caption, build_compass_nav_keyboard("market")


def build_rating_leaderboard_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech quiz & duels leaderboard PNG card (/rating)."""
    from tinvest_signal_engine.adapters.redis_market_games import RedisMarketGamesStore
    from tinvest_signal_engine.adapters.visual_cards import (
        render_rating_leaderboard_png,
    )
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_visual_cross_nav_keyboard,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    scores = RedisMarketGamesStore(rc).load_scores()
    if not scores:
        return None
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_rating_leaderboard_png(scores, updated_label=now_msk)
    caption = "🏆 <b>Рейтинг участников</b> · квиз и прогноз-дуэли"
    kb = build_visual_cross_nav_keyboard([
        ("🎮 Paper", "nav:portfolio"),
        ("🫀 Пульс", "nav:pulse"),
        ("☰ Меню", "nav:menu"),
    ])
    return png, caption, kb


def build_alerts_board_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech active price alerts proximity board PNG card (/alert)."""
    from tinvest_signal_engine.adapters.redis_price_alerts import RedisPriceAlertStore
    from tinvest_signal_engine.adapters.visual_cards import render_alerts_board_png
    from tinvest_signal_engine.domain.price_alerts import MAX_ALERTS
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_alert_list_keyboard,
        build_secondary_menu_keyboard,
    )

    rc = build_redis_client()
    if rc is None:
        return None
    alerts = RedisPriceAlertStore(rc).load()
    if not alerts:
        return None
    moex_prices = _load_dict(rc, "market:moex:prices")
    moex_levels = _load_dict(rc, "market:moex:levels")
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_alerts_board_png(
        alerts,
        moex_prices=moex_prices,
        moex_levels=moex_levels,
        updated_label=now_msk,
    )
    caption = f"🔔 <b>Активные алерты ({len(alerts)}/{MAX_ALERTS})</b> · удалить: <code>/alert del ID</code> или кнопкой ниже"
    kb = build_alert_list_keyboard(alerts) or build_secondary_menu_keyboard()
    return png, caption, kb


def build_notes_board_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech personal trade ideas scratchpad PNG card (/note)."""
    from tinvest_signal_engine.adapters.redis_trader_notes import RedisTraderNotesStore
    from tinvest_signal_engine.adapters.visual_cards import render_notes_board_png
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_notes_list_keyboard,
        build_secondary_menu_keyboard,
    )
    from tinvest_signal_engine.domain.trader_notes import MAX_NOTES

    rc = build_redis_client()
    if rc is None:
        return None
    notes = RedisTraderNotesStore(rc).load()
    if not notes:
        return None
    moex_prices = _load_dict(rc, "market:moex:prices")
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")
    png = render_notes_board_png(notes, moex_prices=moex_prices, updated_label=now_msk)
    caption = f"📝 <b>Торговые заметки ({len(notes)}/{MAX_NOTES})</b> · удалить: кнопкой ниже или <code>/note del ID</code>"
    kb = build_notes_list_keyboard(notes) or build_secondary_menu_keyboard()
    return png, caption, kb


def build_news_board_card(
    *,
    ticker_filter: str = "",
) -> tuple[bytes, str, dict[str, object] | None] | None:
    """Build light fintech Russian financial news radar PNG card (/news)."""
    import html as _html

    from tinvest_signal_engine.adapters.news_hub import (
        DEFAULT_NEWS_FEEDS,
        RedisNewsHubStore,
    )
    from tinvest_signal_engine.adapters.visual_cards import render_news_board_png
    from tinvest_signal_engine.domain.news_intelligence import clean_news_headline
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_main_menu_keyboard,
        build_news_tickers_keyboard,
    )
    from tinvest_signal_engine.domain.telegram_commands import rank_diverse_news

    rc = build_redis_client()
    if rc is None:
        return None
    all_clusters = RedisNewsHubStore(rc).recent_clusters(limit=100, min_impact=0)
    from tinvest_signal_engine.domain.news_intelligence import cluster_matches_ticker

    tf = (ticker_filter or "").strip().upper()
    if tf:
        relevant = [
            c
            for c in all_clusters
            if cluster_matches_ticker(getattr(c, "tickers", ()) or (), tf)
        ]
    else:
        relevant = list(all_clusters)
    relevant = rank_diverse_news(
        relevant,
        limit=6,
        max_per_lead=1,
        max_per_category=2,
        diversify=(not tf and len(relevant) > 6),
    )  # type: ignore[assignment]
    pos_c = sum(1 for c in relevant if str(getattr(c, "sentiment", "")).upper() == "POSITIVE")
    neg_c = sum(1 for c in relevant if str(getattr(c, "sentiment", "")).upper() == "NEGATIVE")
    neu_c = max(0, len(relevant) - pos_c - neg_c)
    now_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).strftime("%H:%M МСК")

    png = render_news_board_png(
        relevant,
        ticker_filter=tf,
        total_scanned=len(relevant),
        pos_count=pos_c,
        neu_count=neu_c,
        neg_count=neg_c,
        sources_count=len(DEFAULT_NEWS_FEEDS),
        updated_label=now_msk,
    )

    header = f"<b>📰 Новости · {_html.escape(tf)}</b>" if tf else "<b>📰 Новости рынка РФ</b>"
    lines = [header]
    for i, c in enumerate(relevant[:5], start=1):
        raw_t = clean_news_headline(str(getattr(c, "title", "") or ""))
        short_t = (raw_t[:82].rstrip() + "…") if len(raw_t) > 85 else raw_t
        safe_t = _html.escape(short_t)
        srcs = tuple(getattr(c, "sources", ()) or ())
        src_lbl = _html.escape(str(srcs[0])) if srcs else "RSS"
        url = str(getattr(c, "url", "") or "").strip()
        if url.startswith(("https://", "http://")):
            safe_u = _html.escape(url, quote=True)
            line = f'{i}. <a href="{safe_u}">{safe_t}</a> <i>({src_lbl})</i>'
        else:
            line = f"{i}. <b>{safe_t}</b> <i>({src_lbl})</i>"
        if sum(len(x) + 1 for x in lines) + len(line) <= 980:
            lines.append(line)
    if not relevant:
        lines.append(
            f"По тикеру <code>{_html.escape(tf)}</code> свежих новостей пока нет."
            if tf
            else "Свежих финансовых новостей в буфере пока нет."
        )
    caption = "\n".join(lines)
    kb = build_news_tickers_keyboard(all_clusters, active_ticker=tf) or build_main_menu_keyboard()
    return png, caption, kb
