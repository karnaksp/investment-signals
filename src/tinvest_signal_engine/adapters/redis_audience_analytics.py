"""Redis store and collector for Telegram audience presence, engagement, and post views."""

from __future__ import annotations

import json
import logging
import time
from typing import TYPE_CHECKING, Any

import httpx

from tinvest_signal_engine.domain.audience_analytics import (
    AudienceEvent,
    AudiencePresencePoint,
    ChannelPostView,
    parse_telegram_public_post_views,
    parse_telegram_public_presence,
    sanitize_telegram_username,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

KEY_AUDIENCE_META = "audience:meta:v1"
KEY_AUDIENCE_PRESENCE = "audience:presence:v1"
KEY_AUDIENCE_EVENTS = "audience:events:v1"
KEY_AUDIENCE_POST_VIEWS = "audience:post_views:v1"

MAX_PRESENCE_POINTS = 2880  # 30 days at 15-minute cadence
MAX_EVENTS = 5000
MAX_SCAN_KEYS = 500

_PUBLIC_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9,ru;q=0.8",
}


def _decode_str(raw: Any) -> str:
    if isinstance(raw, (bytes, bytearray)):
        return raw.decode("utf-8", errors="ignore")
    return str(raw)


def _load_json_dict(client: Any, key: str) -> dict[str, Any]:
    raw = client.get(key)
    if not raw:
        return {}
    try:
        parsed = json.loads(_decode_str(raw))
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _bounded_scan_count(client: Any, pattern: str, *, limit: int = MAX_SCAN_KEYS) -> int:
    if not hasattr(client, "scan_iter"):
        return 0
    count = 0
    try:
        for _ in client.scan_iter(match=pattern, count=100):
            count += 1
            if count >= limit:
                break
    except Exception as exc:
        logger.debug("Bounded scan failed for %s: %s", pattern, type(exc).__name__)
        return 0
    return count


def _count_connected_broker_users(client: Any) -> int:
    if hasattr(client, "scard"):
        try:
            count = int(client.scard("tinvest:broker:users:v1") or 0)
            if count > 0:
                return count
        except Exception as exc:
            logger.debug("Broker users scard failed: %s", type(exc).__name__)
    return _bounded_scan_count(client, "tinvest:broker:u:*")


class RedisAudienceAnalyticsStore:
    """Bounded Redis persistence for Telegram audience presence and events."""

    def __init__(self, client: Any) -> None:
        self._client = client

    def save_meta(self, meta: dict[str, Any]) -> None:
        existing = _load_json_dict(self._client, KEY_AUDIENCE_META)
        merged = {**existing, **meta}
        self._client.set(KEY_AUDIENCE_META, json.dumps(merged, ensure_ascii=False))

    def load_meta(self) -> dict[str, Any]:
        return _load_json_dict(self._client, KEY_AUDIENCE_META)

    def record_presence(self, point: AudiencePresencePoint) -> None:
        payload = json.dumps(point.to_dict(), ensure_ascii=False)
        pipe = self._client.pipeline()
        pipe.lpush(KEY_AUDIENCE_PRESENCE, payload)
        pipe.ltrim(KEY_AUDIENCE_PRESENCE, 0, MAX_PRESENCE_POINTS - 1)
        pipe.execute()

    def record_event(self, event: AudienceEvent) -> None:
        payload = json.dumps(event.to_dict(), ensure_ascii=False)
        pipe = self._client.pipeline()
        pipe.lpush(KEY_AUDIENCE_EVENTS, payload)
        pipe.ltrim(KEY_AUDIENCE_EVENTS, 0, MAX_EVENTS - 1)
        pipe.execute()

    def save_post_views(
        self,
        *,
        channel: str,
        posts: Sequence[ChannelPostView],
        updated_at: float | None = None,
    ) -> None:
        safe_channel = sanitize_telegram_username(channel)
        doc = {
            "channel": safe_channel,
            "updated_at": float(updated_at if updated_at is not None else time.time()),
            "posts": [p.to_dict() for p in posts[:50]],
        }
        self._client.set(KEY_AUDIENCE_POST_VIEWS, json.dumps(doc, ensure_ascii=False))

    def load_all(self) -> dict[str, Any]:
        meta = self.load_meta()

        presence_raw = self._client.lrange(KEY_AUDIENCE_PRESENCE, 0, MAX_PRESENCE_POINTS - 1) or []
        presence: list[AudiencePresencePoint] = []
        for item in presence_raw:
            try:
                parsed = json.loads(_decode_str(item))
            except (TypeError, ValueError):
                continue
            if isinstance(parsed, dict):
                pt = AudiencePresencePoint.from_dict(parsed)
                if pt is not None:
                    presence.append(pt)
        presence.sort(key=lambda p: p.ts)

        events_raw = self._client.lrange(KEY_AUDIENCE_EVENTS, 0, MAX_EVENTS - 1) or []
        events: list[AudienceEvent] = []
        for item in events_raw:
            try:
                parsed = json.loads(_decode_str(item))
            except (TypeError, ValueError):
                continue
            if isinstance(parsed, dict):
                ev = AudienceEvent.from_dict(parsed)
                if ev is not None:
                    events.append(ev)
        events.sort(key=lambda e: e.ts)

        pv_doc = _load_json_dict(self._client, KEY_AUDIENCE_POST_VIEWS)
        pv_posts: list[ChannelPostView] = []
        for item in pv_doc.get("posts") or []:
            if isinstance(item, dict):
                pv = ChannelPostView.from_dict(item)
                if pv is not None:
                    pv_posts.append(pv)
        pv_updated = pv_doc.get("updated_at")
        pv_updated_at = float(pv_updated) if isinstance(pv_updated, (int, float)) else None

        return {
            "meta": meta,
            "presence": presence,
            "events": events,
            "post_views_channel": str(pv_doc.get("channel") or meta.get("broadcast_channel") or ""),
            "post_views_updated_at": pv_updated_at,
            "post_views": pv_posts,
            "connected_broker_users": _count_connected_broker_users(self._client),
            "trader_profiles": _bounded_scan_count(self._client, "trader:profile:*"),
        }


def collect_telegram_audience_presence(
    *,
    bot_token: str,
    chat_id: int | str,
    broadcast_channel: str = "",
    client: httpx.Client | None = None,
    trust_env: bool = True,
    now_ts: float | None = None,
) -> dict[str, Any]:
    """Collect Bot API chat metadata, member count, public online count, and optional post views."""
    ts = float(now_ts if now_ts is not None else time.time())
    safe_broadcast = sanitize_telegram_username(broadcast_channel)
    result: dict[str, Any] = {
        "meta": {},
        "point": None,
        "post_views_channel": safe_broadcast,
        "post_views": (),
    }
    own_client = client is None
    http = client or httpx.Client(timeout=10.0, trust_env=trust_env, follow_redirects=True)
    try:
        chat_title = ""
        chat_type = ""
        chat_username = ""
        is_forum = False
        api_members: int | None = None

        if bot_token and chat_id is not None and str(chat_id).strip():
            base = f"https://api.telegram.org/bot{bot_token}"
            try:
                chat_resp = http.get(f"{base}/getChat", params={"chat_id": str(chat_id)})
                if chat_resp.status_code == 200:
                    payload = chat_resp.json().get("result") or {}
                    chat_title = str(payload.get("title") or "")
                    chat_type = str(payload.get("type") or "")
                    chat_username = sanitize_telegram_username(str(payload.get("username") or ""))
                    is_forum = bool(payload.get("is_forum"))
            except Exception as exc:
                logger.debug("Audience getChat failed: %s", type(exc).__name__)

            try:
                cnt_resp = http.get(f"{base}/getChatMemberCount", params={"chat_id": str(chat_id)})
                if cnt_resp.status_code == 200:
                    raw_cnt = cnt_resp.json().get("result")
                    if raw_cnt is not None:
                        api_members = max(0, int(raw_cnt))
            except Exception as exc:
                logger.debug("Audience getChatMemberCount failed: %s", type(exc).__name__)

        web_members: int | None = None
        web_online: int | None = None
        if chat_username:
            try:
                page_resp = http.get(
                    f"https://t.me/{chat_username}",
                    headers=_PUBLIC_HEADERS,
                    follow_redirects=True,
                )
                if page_resp.status_code == 200:
                    web_members, web_online = parse_telegram_public_presence(page_resp.text)
            except Exception as exc:
                logger.debug("Audience public presence scrape failed: %s", type(exc).__name__)

        effective_members = api_members if api_members is not None else web_members
        source_parts: list[str] = []
        if api_members is not None:
            source_parts.append("bot_api")
        if web_online is not None or (api_members is None and web_members is not None):
            source_parts.append("web")

        if effective_members is not None:
            result["point"] = AudiencePresencePoint(
                ts=ts,
                members=effective_members,
                online=web_online,
                source="+".join(source_parts) or "unknown",
            )

        target_channel = safe_broadcast or (chat_username if chat_type == "channel" else "")
        posts: tuple[ChannelPostView, ...] = ()
        if target_channel:
            try:
                ch_resp = http.get(
                    f"https://t.me/s/{target_channel}",
                    headers=_PUBLIC_HEADERS,
                    follow_redirects=True,
                )
                if ch_resp.status_code == 200:
                    posts = parse_telegram_public_post_views(ch_resp.text, channel=target_channel)
            except Exception as exc:
                logger.debug("Audience post views scrape failed: %s", type(exc).__name__)
        result["post_views_channel"] = target_channel
        result["post_views"] = posts
        result["meta"] = {
            "chat_id": str(chat_id),
            "chat_title": chat_title,
            "chat_username": chat_username,
            "chat_type": chat_type,
            "is_forum": is_forum,
            "broadcast_channel": target_channel,
            "updated_at": ts,
        }
        return result
    finally:
        if own_client:
            http.close()
