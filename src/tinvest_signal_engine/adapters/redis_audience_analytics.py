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
    TopicPostImpact,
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
KEY_AUDIENCE_POST_IMPACTS = "audience:post_impacts:v1"
KEY_AUDIENCE_IMPACT_LOCK_PREFIX = "audience:post_impact:last:"

MAX_PRESENCE_POINTS = 2880  # 30 days at 15-minute cadence
MAX_EVENTS = 5000
MAX_POST_IMPACTS = 500
MAX_SCAN_KEYS = 500
_BASELINE_MAX_AGE_SECONDS = 1500.0  # 25 minutes
_IMPACT_3M_MIN = 180.0
_IMPACT_3M_MAX = 540.0
_IMPACT_10M_MIN = 600.0
_IMPACT_10M_MAX = 1500.0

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

    def load_post_impacts(self) -> list[TopicPostImpact]:
        if not hasattr(self._client, "hgetall"):
            return []
        raw_map = self._client.hgetall(KEY_AUDIENCE_POST_IMPACTS) or {}
        items: list[TopicPostImpact] = []
        for raw_val in raw_map.values():
            try:
                parsed = json.loads(_decode_str(raw_val))
            except (TypeError, ValueError):
                continue
            if isinstance(parsed, dict):
                item = TopicPostImpact.from_dict(parsed)
                if item is not None:
                    items.append(item)
        items.sort(key=lambda x: x.ts)
        return items

    def record_post_published(
        self,
        *,
        thread_id: int | None,
        category: str,
        label: str = "",
        ticker: str = "",
        post_id: str = "",
        now_ts: float | None = None,
        cooldown_seconds: float = 120.0,
    ) -> TopicPostImpact | None:
        if not hasattr(self._client, "hset"):
            return None
        ts = float(now_ts if now_ts is not None else time.time())
        lock_key = f"{KEY_AUDIENCE_IMPACT_LOCK_PREFIX}{thread_id if thread_id is not None else 'main'}"
        if cooldown_seconds > 0:
            acquired = self._client.set(lock_key, "1", ex=max(1, int(cooldown_seconds)), nx=True)
            if not acquired:
                return None

        baseline_online: int | None = None
        latest_raw = self._client.lrange(KEY_AUDIENCE_PRESENCE, 0, 0) or []
        if latest_raw:
            try:
                latest_obj = json.loads(_decode_str(latest_raw[0]))
                if isinstance(latest_obj, dict):
                    pt = AudiencePresencePoint.from_dict(latest_obj)
                    if pt is not None and pt.online is not None and (ts - pt.ts) <= _BASELINE_MAX_AGE_SECONDS:
                        baseline_online = pt.online
            except (TypeError, ValueError):
                baseline_online = None

        pid = (post_id or f"{thread_id if thread_id is not None else 'main'}:{int(ts)}").strip()
        impact = TopicPostImpact(
            post_id=pid,
            ts=ts,
            thread_id=int(thread_id) if thread_id is not None else None,
            category=(category or "other").strip().lower(),
            label=str(label or "")[:80],
            ticker=str(ticker or "").upper()[:24],
            baseline_online=baseline_online,
        )
        self._client.hset(
            KEY_AUDIENCE_POST_IMPACTS,
            pid,
            json.dumps(impact.to_dict(), ensure_ascii=False),
        )
        if hasattr(self._client, "hlen") and hasattr(self._client, "hdel"):
            try:
                total = int(self._client.hlen(KEY_AUDIENCE_POST_IMPACTS) or 0)
                if total > MAX_POST_IMPACTS:
                    all_items = self.load_post_impacts()
                    overflow = all_items[: max(0, len(all_items) - MAX_POST_IMPACTS)]
                    if overflow:
                        self._client.hdel(KEY_AUDIENCE_POST_IMPACTS, *[x.post_id for x in overflow])
            except Exception as exc:
                logger.debug("Post impact prune failed: %s", type(exc).__name__)
        return impact

    def has_due_post_impacts(self, now_ts: float | None = None) -> bool:
        now = float(now_ts if now_ts is not None else time.time())
        for item in self.load_post_impacts():
            age = now - item.ts
            if item.online_3m is None and _IMPACT_3M_MIN <= age <= _IMPACT_3M_MAX:
                return True
            if item.online_10m is None and _IMPACT_10M_MIN <= age <= _IMPACT_10M_MAX:
                return True
        return False

    def update_due_post_impacts(
        self,
        *,
        current_online: int,
        now_ts: float | None = None,
    ) -> int:
        if not hasattr(self._client, "hset"):
            return 0
        now = float(now_ts if now_ts is not None else time.time())
        online_val = max(0, int(current_online))
        updated = 0
        for item in self.load_post_impacts():
            age = now - item.ts
            new_o3 = item.online_3m
            new_o10 = item.online_10m
            changed = False
            if new_o3 is None and _IMPACT_3M_MIN <= age <= _IMPACT_3M_MAX:
                new_o3 = online_val
                changed = True
            if new_o10 is None and _IMPACT_10M_MIN <= age <= _IMPACT_10M_MAX:
                new_o10 = online_val
                changed = True
            if not changed:
                continue
            d3 = (new_o3 - item.baseline_online) if (new_o3 is not None and item.baseline_online is not None) else None
            d10 = (new_o10 - item.baseline_online) if (new_o10 is not None and item.baseline_online is not None) else None
            deltas = [d for d in (d3, d10) if d is not None]
            peak = max(deltas) if deltas else None
            new_item = TopicPostImpact(
                post_id=item.post_id,
                ts=item.ts,
                thread_id=item.thread_id,
                category=item.category,
                label=item.label,
                ticker=item.ticker,
                baseline_online=item.baseline_online,
                online_3m=new_o3,
                online_10m=new_o10,
                delta_3m=d3,
                delta_10m=d10,
                peak_delta=peak,
            )
            self._client.hset(
                KEY_AUDIENCE_POST_IMPACTS,
                new_item.post_id,
                json.dumps(new_item.to_dict(), ensure_ascii=False),
            )
            updated += 1
        return updated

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
            "post_impacts": self.load_post_impacts(),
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


def scrape_public_online_count(
    username: str,
    *,
    client: httpx.Client | None = None,
    trust_env: bool = True,
) -> int | None:
    """Lightweight single-GET scrape of public t.me/<username> online counter."""
    safe_user = sanitize_telegram_username(username)
    if not safe_user:
        return None
    own_client = client is None
    http = client or httpx.Client(timeout=8.0, trust_env=trust_env, follow_redirects=True)
    try:
        resp = http.get(
            f"https://t.me/{safe_user}",
            headers=_PUBLIC_HEADERS,
            follow_redirects=True,
        )
        if resp.status_code != 200:
            return None
        _members, online = parse_telegram_public_presence(resp.text)
    except Exception as exc:
        logger.debug("Public online scrape failed: %s", type(exc).__name__)
        return None
    else:
        return online
    finally:
        if own_client:
            http.close()


def track_published_topic_post(
    *,
    thread_id: int | None,
    category: str,
    label: str = "",
    ticker: str = "",
    message_id: int | None = None,
) -> None:
    """Fail-open hook to schedule +3m/+10m online-spike tracking for an outbound topic post."""
    try:
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        rc = build_redis_client()
        if rc is None:
            return
        post_id = f"m:{thread_id if thread_id is not None else 'main'}:{message_id}" if message_id is not None else ""
        RedisAudienceAnalyticsStore(rc).record_post_published(
            thread_id=thread_id,
            category=category,
            label=label,
            ticker=ticker,
            post_id=post_id,
        )
    except Exception as exc:
        logger.debug("Topic post impact tracking skipped: %s", type(exc).__name__)
