"""Evening session recap worker (18:55 MSK, Mon-Fri): compact heatmap PNG + key stats & PDH/PDL."""

from __future__ import annotations

import argparse
import html
import json
import logging
import os
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Sequence

from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore
from tinvest_signal_engine.adapters.telegram_command_replies import send_photo_bytes
from tinvest_signal_engine.adapters.visual_cards import render_moex_heatmap_png
from tinvest_signal_engine.config import load_secret
from tinvest_signal_engine.domain.chart_models import build_sector_heatmap
from tinvest_signal_engine.domain.futures_expiration import lookup_moex_record
from tinvest_signal_engine.domain.market_regime import is_moex_holiday
from tinvest_signal_engine.domain.text_utils import truncate_text_ellipsis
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
                    FROM delivery_outbox d
                    JOIN market_signals ms ON ms.signal_id = d.signal_id
                    WHERE d.status = 'delivered'
                      AND d.delivered_at >= date_trunc('day', now() AT TIME ZONE 'Europe/Moscow') AT TIME ZONE 'Europe/Moscow'
                      AND ms.signal_type NOT IN ('daily_futures_position_report', 'premarket_briefing', 'morning_plan')
                      AND ms.signal_type NOT LIKE 'market_session_%'
                      AND COALESCE(ms.class_code, '') <> 'SPBDMFUT'
                      AND UPPER(COALESCE(ms.ticker, '')) NOT LIKE '%PERPA'
                      AND UPPER(COALESCE(ms.ticker, '')) NOT IN ('SP500F', 'QQQF', 'BTCUSDF', 'ETHUSDF', 'SOLUSDF')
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


def _truncate_headline_words(text: str, max_len: int = 110) -> str:
    """Truncate a news headline cleanly on a word boundary with ellipsis."""
    return truncate_text_ellipsis(text, max_len)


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
    return html.escape(truncate_text_ellipsis(plain, limit))


def build_evening_recap_payload(
    *,
    prices: dict[str, Any],
    levels: dict[str, Any],
    news_titles: list[str],
    delivered_today: int,
    paper_leader: str = "",
    date_label: str = "",
    now: datetime | None = None,
    news_sources_html: Sequence[str] = (),
) -> tuple[bytes | None, str]:
    """Pure assembly helper returning (heatmap_png_or_None, caption_html)."""
    base_utc = now if now is not None else datetime.now(tz=UTC)
    if base_utc.tzinfo is None:
        base_utc = base_utc.replace(tzinfo=UTC)
    msk_now = base_utc.astimezone(UTC) + timedelta(hours=3)
    default_recap_day = (msk_now - timedelta(days=1)).date() if msk_now.hour < 10 else msk_now.date()
    if date_label:
        try:
            ref_day = datetime.strptime(date_label.strip(), "%d.%m.%Y").replace(tzinfo=UTC).date()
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
        for idx, title in enumerate(news_titles[:2]):
            src_html = news_sources_html[idx] if idx < len(news_sources_html) else ""
            src_suffix = f" <i>({src_html})</i>" if src_html else ""
            lines.append(f"• {html.escape(_truncate_headline_words(title, 110))}{src_suffix}")

    del paper_leader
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
    news_sources_html: list[str] = []
    if rc is not None:
        from tinvest_signal_engine.domain.news_intelligence import (
            NewsEventCategory,
            clean_news_headline,
            format_cluster_sources_html,
        )
        from tinvest_signal_engine.domain.telegram_commands import rank_diverse_news

        clusters = [
            c
            for c in RedisNewsHubStore(rc).recent_clusters(
                limit=30,
                min_impact=55,
                max_age_hours=18.0,
            )
            if c.category != NewsEventCategory.CRYPTO
        ]
        diverse_clusters = rank_diverse_news(
            clusters,
            limit=2,
            max_per_lead=1,
            max_per_category=1,
        )
        news_titles = [clean_news_headline(str(getattr(c, "title", ""))) for c in diverse_clusters[:2]]
        news_sources_html = [format_cluster_sources_html(c, max_sources=2) for c in diverse_clusters[:2]]

    delivered = _fetch_today_signal_count()
    png, caption = build_evening_recap_payload(
        prices=prices,
        levels=levels,
        news_titles=news_titles,
        news_sources_html=news_sources_html,
        delivered_today=delivered,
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
        sent_ok = True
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
            resp = client.post(f"https://api.telegram.org/bot{token}/sendMessage", json=payload)
            sent_ok = resp.status_code == 200
        if sent_ok:
            from tinvest_signal_engine.adapters.redis_audience_analytics import (
                track_published_topic_post,
            )

            track_published_topic_post(
                thread_id=thread_id,
                category="briefing",
                label="Итоги сессии MOEX",
            )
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
