"""Service helpers building mobile PNG cards from live Redis/ClickHouse state (0 LLM tokens)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from typing import Any

from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore
from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
from tinvest_signal_engine.adapters.redis_trader_profile import RedisTraderProfileStore
from tinvest_signal_engine.adapters.visual_cards import (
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
)
from tinvest_signal_engine.domain.telegram_callbacks import build_chart_action_keyboard
from tinvest_signal_engine.services.market_pulse import ClickHouseMoexStatsAdapter, build_redis_client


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


def build_ticker_chart_card(ticker: str) -> tuple[bytes, str, dict[str, object] | None] | None:
    clean = (ticker or "").upper().split("_")[0].strip()
    if not clean:
        return None
    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    levels = _load_dict(rc, "market:moex:levels")
    regime = RedisMarketRegimeStore(rc).load_regime()
    profile = RedisTraderProfileStore(rc).load()

    inst_id = ""
    rows: list[dict[str, Any]] = []
    adapter = _build_ch_adapter()
    if adapter is not None:
        try:
            inst_id, rows = adapter.fetch_intraday_series(clean, hours=8, bucket_minutes=5)
        finally:
            adapter.close()

    # Resolve Redis metadata
    matched_key = inst_id if inst_id in prices else next(
        (k for k in sorted(prices) if k.split("_")[0] == clean or (len(clean) == 2 and k.startswith(clean))),
        "",
    )
    p_rec = prices.get(matched_key, {})
    l_rec = levels.get(matched_key, {})

    points: list[IntradayPoint] = []
    cum_px = 0.0
    spreads: list[float] = []
    for idx, r in enumerate(rows, start=1):
        px = float(r.get("close_px") or 0.0)
        if px <= 0:
            continue
        cum_px += float(r.get("avg_px") or px)
        ts_raw = str(r.get("bucket_utc") or "")
        # Convert UTC bucket to MSK HH:MM
        label = ts_raw[11:16]
        try:
            dt = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            label = (dt + timedelta(hours=3)).strftime("%H:%M")
        except Exception:
            pass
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

    last_px = float(p_rec.get("last") or (points[-1].price if points else 0.0))
    if last_px <= 0:
        return None
    chg_pct = float(p_rec.get("change_pct") or 0.0)
    if chg_pct == 0.0 and len(points) >= 2 and points[0].price > 0:
        chg_pct = ((points[-1].price - points[0].price) / points[0].price) * 100.0

    pos = next((p for p in profile.positions if p.ticker == clean or matched_key.startswith(p.ticker)), None)
    pos_pnl = None
    if pos is not None and pos.entry_price > 0:
        pos_pnl = ((last_px - pos.entry_price) / pos.entry_price) * 100.0 * (1.0 if pos.side == "long" else -1.0)

    series = IntradayChartSeries(
        ticker=matched_key.split("_")[0] if matched_key else clean,
        instrument_id=matched_key or clean,
        points=tuple(points),
        last_price=last_px,
        change_pct=chg_pct,
        pdh=float(l_rec["pdh"]) if l_rec.get("pdh") else None,
        pdl=float(l_rec["pdl"]) if l_rec.get("pdl") else None,
        prev_close=float(l_rec["prev_close"]) if l_rec.get("prev_close") else None,
        spread_bps=(sum(spreads) / len(spreads)) if spreads else None,
        session_label=regime.session_phase.value if regime else "MOEX",
        position_side=pos.side if pos else None,
        position_entry=pos.entry_price if pos else None,
        position_pnl_pct=pos_pnl,
    )
    png = render_ticker_chart_png(series)
    caption = f"<b>{series.ticker}</b> · <code>{last_px:g}</code> ({chg_pct:+.2f}%)"
    if pos_pnl is not None and pos is not None:
        caption += f" · Позиция {pos.side.upper()} {pos_pnl:+.2f}%"
    return png, caption, build_chart_action_keyboard(series.ticker)


def build_heatmap_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    rc = build_redis_client()
    if rc is None:
        return None
    prices = _load_dict(rc, "market:moex:prices")
    if not prices:
        return None
    regime = RedisMarketRegimeStore(rc).load_regime()
    hm = build_sector_heatmap(prices, session_label=regime.session_phase.value if regime else "MOEX")
    png = render_moex_heatmap_png(hm)
    caption = f"<b>Карта MOEX</b> · ▲ {hm.advancing} / ▼ {hm.declining} ({hm.total_instruments} инстр.)"
    return png, caption, None


def build_market_pulse_card() -> tuple[bytes, str, dict[str, object] | None] | None:
    rc = build_redis_client()
    if rc is None:
        return None
    rstore = RedisMarketRegimeStore(rc)
    regime = rstore.load_regime()
    quotes = rstore.load_global_quotes()
    by_sym = {q.symbol: q for q in quotes}
    clusters = RedisNewsHubStore(rc).recent_clusters(limit=25, min_impact=50)
    sentiments = [c.sentiment for c in clusters]
    top_title = max(clusters, key=lambda c: c.impact_score).title if clusters else ""
    now_msk = (datetime.now(tz=timezone.utc) + timedelta(hours=3)).strftime("%H:%M МСК")
    is_weekend = bool(regime and "WEEKEND" in regime.session_phase.value)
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
    )
    png = render_market_pulse_png(pulse)
    caption = f"<b>Пульс MOEX: {pulse.score}/100 ({pulse.mood_label})</b> · {pulse.persona_title}"
    return png, caption, None
