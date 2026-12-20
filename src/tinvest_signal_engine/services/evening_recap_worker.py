"""Evening session recap worker (18:55 MSK, Mon-Fri): compact heatmap PNG + key stats & PDH/PDL."""

from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import html
import json
import logging
import os
from typing import Any

from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore
from tinvest_signal_engine.adapters.redis_paper_trading import RedisPaperTradingStore
from tinvest_signal_engine.adapters.telegram_command_replies import send_photo_bytes
from tinvest_signal_engine.adapters.visual_cards import render_moex_heatmap_png
from tinvest_signal_engine.config import load_secret
from tinvest_signal_engine.domain.chart_models import build_sector_heatmap
from tinvest_signal_engine.domain.futures_expiration import lookup_moex_record
from tinvest_signal_engine.domain.market_regime import is_moex_holiday
from tinvest_signal_engine.domain.paper_trading import STARTING_CASH_RUB
from tinvest_signal_engine.services.market_pulse import build_redis_client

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


def _fetch_today_signal_count() -> int:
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
                    SELECT count(*)
                    FROM delivery_outbox
                    WHERE status = 'delivered'
                      AND delivered_at >= date_trunc('day', now() AT TIME ZONE 'Europe/Moscow') AT TIME ZONE 'Europe/Moscow'
                    """
                )
                row = cur.fetchone()
                return int(row[0]) if row and row[0] is not None else 0
        finally:
            conn.close()
    except Exception:
        return 0


def _fmt_pct_1(val: float) -> str:
    """Format 1-decimal percentage without negative zero."""
    return "0.0%" if abs(val) < 0.05 else f"{val:+.1f}%"


def _fmt_pct_2(val: float) -> str:
    """Format 2-decimal percentage without negative zero."""
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def _join_html_lines_within_limit(lines: list[str], limit: int = 1024) -> str:
    """Join HTML lines cleanly within Telegram's caption limit without cutting inside tags."""
    out = list(lines)
    while out and len("\n".join(out)) > limit:
        out.pop()
    if out:
        return "\n".join(out)
    if not lines:
        return ""
    import re as _re

    plain = _re.sub(r"<[^>]+>", "", lines[0])
    return html.escape(plain[: max(0, limit - 1)])


def build_evening_recap_payload(
    *,
    prices: dict[str, Any],
    levels: dict[str, Any],
    news_titles: list[str],
    delivered_today: int,
    paper_leader: str = "",
    date_label: str = "",
    now: datetime | None = None,
) -> tuple[bytes | None, str]:
    """Pure assembly helper returning (heatmap_png_or_None, caption_html)."""
    base_utc = now if now is not None else datetime.now(tz=timezone.utc)
    if base_utc.tzinfo is None:
        base_utc = base_utc.replace(tzinfo=timezone.utc)
    msk_now = base_utc.astimezone(timezone.utc) + timedelta(hours=3)
    default_recap_day = (msk_now - timedelta(days=1)).date() if msk_now.hour < 10 else msk_now.date()
    if date_label:
        try:
            ref_day = datetime.strptime(date_label.strip(), "%d.%m.%Y").replace(tzinfo=timezone.utc).date()
        except ValueError:
            ref_day = default_recap_day
    else:
        ref_day = default_recap_day
    day = date_label or ref_day.strftime("%d.%m.%Y")
    is_weekend = ref_day.weekday() in (5, 6)
    hm_label = "Итоги выходной сессии MOEX" if is_weekend else "Итоги дня MOEX"
    hm = build_sector_heatmap(prices, session_label=hm_label) if prices else None
    png = render_moex_heatmap_png(hm) if hm is not None and hm.total_instruments > 0 else None

    header_title = "Итоги выходной сессии" if is_weekend else "Итоги основной сессии"
    lines = [f"<b>🌙 {header_title} · {html.escape(day)}</b>"]
    if hm is not None:
        gainers = ", ".join(f"{t.ticker} ({_fmt_pct_1(t.change_pct)})" for t in hm.top_gainers)
        losers = ", ".join(f"{t.ticker} ({_fmt_pct_1(t.change_pct)})" for t in hm.top_losers)
        lines.append(f"• Ширина: ▲ <code>{hm.advancing}</code> / ▼ <code>{hm.declining}</code> ({hm.total_instruments} инстр.)")
        if gainers:
            lines.append(f"• Лидеры: {html.escape(gainers)}")
        if losers:
            lines.append(f"• Аутсайдеры: {html.escape(losers)}")
    if delivered_today > 0:
        lines.append(f"• Сигналов за день: <code>{delivered_today}</code>")

    def _fmt_lvl(v: float) -> str:
        return f"{v:.1f}" if abs(v) >= 1000 else f"{v:.2f}"

    valid_levels = {
        k: v
        for k, v in levels.items()
        if isinstance(v, dict) and v.get("pdh") and v.get("pdl")
    }
    key_lvls = []
    for prefix in ("MX", "SI", "GD", "SBER"):
        hit = lookup_moex_record(prefix, valid_levels, today=ref_day)
        if hit is not None:
            matched_key, rec = hit
            t = matched_key.split("_")[0]
            pdl = float(rec["pdl"])
            pdh = float(rec["pdh"])
            key_lvls.append(f"{t} [{_fmt_lvl(pdl)}–{_fmt_lvl(pdh)}]")
    if key_lvls:
        lvl_label = "Уровни пред. сессии" if is_weekend else "Уровни на вечерку"
        lines.append(f"• {lvl_label}: " + " · ".join(key_lvls[:4]))

    if news_titles:
        lines.append("\n<b>Главное за день:</b>")
        for title in news_titles[:2]:
            lines.append(f"• {html.escape(title[:110])}")

    if paper_leader:
        lines.append(f"\n🎮 Лидер Paper: {html.escape(paper_leader)}")

    caption = _join_html_lines_within_limit(lines, limit=1024)
    return png, caption


def run_evening_recap(
    *,
    send: bool = True,
    today_msk: date | None = None,
    ignore_holiday: bool = False,
) -> str:
    if send and not ignore_holiday and is_moex_holiday(today_msk):
        logger.info("Evening recap skipped: official MOEX holiday")
        return ""
    rc = build_redis_client()
    prices = _load_dict(rc, "market:moex:prices") if rc is not None else {}
    levels = _load_dict(rc, "market:moex:levels") if rc is not None else {}
    news_titles: list[str] = []
    paper_leader = ""
    if rc is not None:
        from tinvest_signal_engine.domain.news_intelligence import (
            clean_news_headline,
            select_diverse_top_news,
        )
        from tinvest_signal_engine.domain.telegram_commands import _news_relevance_score

        clusters = RedisNewsHubStore(rc).recent_clusters(limit=30, min_impact=55)
        ranked_clusters = sorted(
            clusters,
            key=lambda c: (_news_relevance_score(c), c.published_at.timestamp()),
            reverse=True,
        )
        diverse_clusters = select_diverse_top_news(
            ranked_clusters,
            limit=2,
            max_per_lead=1,
            max_per_category=1,
        )
        news_titles = [clean_news_headline(c.title) for c in diverse_clusters[:2]]
        accs = RedisPaperTradingStore(rc).load_all()
        if accs and prices:
            best = max(accs.values(), key=lambda a: a.equity_rub(prices))
            if best.trades_closed > 0 or best.positions:
                eq = best.equity_rub(prices)
                pct = ((eq - STARTING_CASH_RUB) / STARTING_CASH_RUB) * 100.0
                paper_leader = f"{best.user_name} ({_fmt_pct_2(pct)})"

    delivered = _fetch_today_signal_count()
    png, caption = build_evening_recap_payload(
        prices=prices,
        levels=levels,
        news_titles=news_titles,
        delivered_today=delivered,
        paper_leader=paper_leader,
    )
    if not send:
        return caption

    token = os.getenv("TELEGRAM_BOT_TOKEN") or load_secret("TELEGRAM_BOT_TOKEN", service_name="delivery_worker")
    chat_id = os.getenv("TELEGRAM_CHAT_ID") or load_secret("TELEGRAM_CHAT_ID", service_name="delivery_worker")
    thread_raw = os.getenv("TELEGRAM_MESSAGE_THREAD_ID") or load_secret("TELEGRAM_MESSAGE_THREAD_ID", service_name="delivery_worker")
    thread_id = int(str(thread_raw).strip()) if thread_raw and str(thread_raw).strip() else None
    if not (token and chat_id):
        logger.warning("Evening recap skipped: missing Telegram credentials")
        return caption

    from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client

    client = telegram_http_client()
    try:
        if png is not None:
            send_photo_bytes(
                client,
                token,
                chat_id=chat_id,
                png_bytes=png,
                caption=caption,
                message_thread_id=thread_id,
            )
        else:
            payload: dict[str, Any] = {
                "chat_id": chat_id,
                "text": caption,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            }
            if thread_id is not None:
                payload["message_thread_id"] = thread_id
            client.post(f"https://api.telegram.org/bot{token}/sendMessage", json=payload)
    finally:
        client.close()
    return caption


def main() -> None:
    parser = argparse.ArgumentParser(description="MOEX Evening Session Recap")
    parser.add_argument("--preview", action="store_true", help="Dry-run without sending to Telegram")
    args = parser.parse_args()
    text = run_evening_recap(send=not args.preview)
    print(text)


if __name__ == "__main__":
    main()
