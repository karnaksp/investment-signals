"""Unit tests for Telegram audience analytics domain, Redis adapter, and admin API."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

import httpx
from fastapi.testclient import TestClient

from tinvest_signal_engine.adapters.redis_audience_analytics import (
    KEY_AUDIENCE_EVENTS,
    KEY_AUDIENCE_POST_IMPACTS,
    KEY_AUDIENCE_POST_VIEWS,
    KEY_AUDIENCE_PRESENCE,
    RedisAudienceAnalyticsStore,
    collect_telegram_audience_presence,
)
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.domain.audience_analytics import (
    AudienceEvent,
    AudiencePresencePoint,
    ChannelPostView,
    TopicPostImpact,
    aggregate_audience_dashboard,
    hash_telegram_user_id,
    parse_compact_count,
    parse_telegram_public_post_views,
    parse_telegram_public_presence,
    sanitize_telegram_username,
)
from tinvest_signal_engine.services.api import create_app


class _FakePipeline:
    def __init__(self, redis_obj: _FakeRedis) -> None:
        self._r = redis_obj
        self._ops: list[Any] = []

    def lpush(self, key: str, val: str) -> _FakePipeline:
        self._ops.append(("lpush", key, val))
        return self

    def ltrim(self, key: str, start: int, end: int) -> _FakePipeline:
        self._ops.append(("ltrim", key, start, end))
        return self

    def execute(self) -> list[Any]:
        out: list[Any] = []
        for op in self._ops:
            if op[0] == "lpush":
                lst = self._r.lists.setdefault(op[1], [])
                lst.insert(0, op[2].encode("utf-8"))
                out.append(len(lst))
            elif op[0] == "ltrim":
                lst = self._r.lists.get(op[1], [])
                self._r.lists[op[1]] = lst[op[2] : op[3] + 1]
                out.append(True)
        self._ops.clear()
        return out


class _FakeRedis:
    def __init__(self) -> None:
        self.kv: dict[str, bytes] = {}
        self.lists: dict[str, list[bytes]] = {}
        self.sets: dict[str, set[str]] = {}
        self.hashes: dict[str, dict[str, bytes]] = {}
        self.scan_keys: list[str] = []

    def get(self, key: str) -> bytes | None:
        return self.kv.get(key)

    def set(self, key: str, value: str, *, ex: int | None = None, nx: bool = False) -> bool:  # noqa: ARG002
        if nx and key in self.kv:
            return False
        self.kv[key] = value.encode("utf-8")
        return True

    def hset(self, key: str, field: str, value: str) -> int:
        bucket = self.hashes.setdefault(key, {})
        is_new = field not in bucket
        bucket[field] = value.encode("utf-8")
        return 1 if is_new else 0

    def hgetall(self, key: str) -> dict[bytes, bytes]:
        return {k.encode("utf-8"): v for k, v in self.hashes.get(key, {}).items()}

    def hlen(self, key: str) -> int:
        return len(self.hashes.get(key, {}))

    def hdel(self, key: str, *fields: str) -> int:
        bucket = self.hashes.get(key, {})
        removed = 0
        for f in fields:
            if f in bucket:
                del bucket[f]
                removed += 1
        return removed

    def lrange(self, key: str, start: int, end: int) -> list[bytes]:
        lst = self.lists.get(key, [])
        if end < 0:
            return lst[start:]
        return lst[start : end + 1]

    def pipeline(self) -> _FakePipeline:
        return _FakePipeline(self)

    def scard(self, key: str) -> int:
        return len(self.sets.get(key, set()))

    def scan_iter(self, match: str = "*", count: int = 100):  # noqa: ARG002
        prefix = match.rstrip("*")
        for k in self.scan_keys:
            if k.startswith(prefix):
                yield k.encode("utf-8")


def test_parsers_and_sanitizers() -> None:
    assert sanitize_telegram_username("@margincot_gg") == "margincot_gg"
    assert sanitize_telegram_username("https://t.me/s/my_chan_1/") == "my_chan_1"
    assert sanitize_telegram_username("bad/path?x=1") == "bad"
    assert sanitize_telegram_username("!!") == ""
    assert sanitize_telegram_username("ab") == ""

    assert parse_compact_count("68") == 68
    assert parse_compact_count("1 234") == 1234
    assert parse_compact_count("1.2K") == 1200
    assert parse_compact_count("2,5M") == 2_500_000
    assert parse_compact_count("n/a") is None

    h1 = hash_telegram_user_id(123456)
    assert len(h1) == 12
    assert h1 == hash_telegram_user_id("123456")
    assert hash_telegram_user_id(None) == ""

    sg_html = '<div class="tgme_page_extra">68 members, 32 online</div>'
    assert parse_telegram_public_presence(sg_html) == (68, 32)

    ch_html = '<div class="tgme_page_extra">12.4K subscribers</div>'
    assert parse_telegram_public_presence(ch_html) == (12400, None)

    posts_html = (
        '<div class="tgme_widget_message_wrap">'
        '  <div class="tgme_widget_message" data-post="demo_ch/42">'
        '    <div class="tgme_widget_message_text">Первый пост <b>по рынку</b></div>'
        '    <span class="tgme_widget_message_views">1.5K</span>'
        '    <time datetime="2026-12-23T10:00:00+00:00"></time>'
        '  </div>'
        '</div>'
        '<div class="tgme_widget_message_wrap">'
        '  <div class="tgme_widget_message" data-post="demo_ch/41">'
        '    <div class="tgme_widget_message_text">Второй пост</div>'
        '    <span class="tgme_widget_message_views">820</span>'
        '    <time datetime="2026-12-22T18:00:00+00:00"></time>'
        '  </div>'
        '</div>'
    )
    posts = parse_telegram_public_post_views(posts_html, channel="demo_ch")
    assert len(posts) == 2
    assert posts[0].post_id == "demo_ch/42"
    assert posts[0].views == 1500
    assert posts[0].url == "https://t.me/demo_ch/42"
    assert posts[0].preview == "Первый пост по рынку"
    assert posts[1].views == 820


def test_aggregate_audience_dashboard_metrics() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC).timestamp()
    points = [
        AudiencePresencePoint(ts=now - 3600, members=70, online=25),
        AudiencePresencePoint(ts=now - 600, members=72, online=36),
        AudiencePresencePoint(ts=now - 3 * 86400, members=68, online=18),
    ]
    events = [
        AudienceEvent(ts=now - 1800, event_type="join", user_hash="u1"),
        AudienceEvent(ts=now - 1200, event_type="leave", user_hash="u2"),
        AudienceEvent(ts=now - 2 * 86400, event_type="join", user_hash="u3"),
        AudienceEvent(
            ts=now - 900,
            event_type="button",
            user_hash="u1",
            thread_id=3476,
            name="sig:chart",
            ticker="SBER",
        ),
        AudienceEvent(
            ts=now - 800,
            event_type="command",
            user_hash="u4",
            thread_id=5367,
            name="/swing",
            ticker="GDH7",
        ),
        AudienceEvent(
            ts=now - 4 * 86400,
            event_type="reaction",
            user_hash="u5",
            thread_id=3476,
            name="reaction",
            count=2,
        ),
        AudienceEvent(
            ts=now - 15 * 86400,
            event_type="message",
            user_hash="u6",
            chat_scope="private",
            name="text",
        ),
    ]
    summary = aggregate_audience_dashboard(
        presence_points=points,
        events=events,
        meta={
            "chat_title": "margincot",
            "chat_username": "margincot_gg",
            "chat_type": "supergroup",
            "is_forum": True,
            "updated_at": now - 60,
        },
        connected_broker_users=2,
        trader_profiles=5,
        now_ts=now,
    )
    assert summary.members == 72
    assert summary.online == 36
    assert summary.online_pct == 50.0
    assert summary.peak_online_24h == 36
    assert summary.avg_online_24h == 30.5
    assert summary.joined_24h == 1
    assert summary.left_24h == 1
    assert summary.net_24h == 0
    assert summary.joined_7d == 2
    assert summary.left_7d == 1
    assert summary.net_7d == 1
    assert summary.dau == 2
    assert summary.wau == 3
    assert summary.mau == 4
    assert summary.reactions_7d == 2
    assert summary.buttons_24h == 1
    assert summary.commands_24h == 1
    assert summary.views_supported is False
    assert "супергруппа-форум" in summary.views_note_ru
    assert summary.top_buttons == ({"name": "sig:chart", "count": 1},)
    assert summary.top_commands == ({"name": "/swing", "count": 1},)
    assert summary.by_topic[0]["label"] == "Интрадей"
    assert summary.by_topic[1]["label"] == "SWING"
    assert len(summary.hourly_online_msk) == 24
    assert summary.connected_broker_users == 2
    assert summary.trader_profiles == 5


def test_redis_store_and_collector() -> None:
    rc = _FakeRedis()
    rc.sets["tinvest:broker:users:v1"] = {"101", "202"}
    rc.scan_keys = [
        "trader:profile:1",
    ]
    store = RedisAudienceAnalyticsStore(rc)

    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        path = request.url.path
        if path.endswith("/getChat"):
            return httpx.Response(
                200,
                json={
                    "ok": True,
                    "result": {
                        "id": -100123,
                        "title": "margincot",
                        "username": "margincot_gg",
                        "type": "supergroup",
                        "is_forum": True,
                    },
                },
            )
        if path.endswith("/getChatMemberCount"):
            return httpx.Response(200, json={"ok": True, "result": 72})
        if url == "https://t.me/margincot_gg":
            return httpx.Response(200, text='<div class="tgme_page_extra">68 members, 32 online</div>')
        if url == "https://t.me/s/demo_broadcast":
            return httpx.Response(
                200,
                text=(
                    '<div class="tgme_widget_message_wrap">'
                    '<div class="tgme_widget_message" data-post="demo_broadcast/9">'
                    '<div class="tgme_widget_message_text">Обновление</div>'
                    '<span class="tgme_widget_message_views">105</span>'
                    '<time datetime="2026-12-23T09:00:00+00:00"></time>'
                    "</div></div>"
                ),
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(_handler)) as client:
        snap = collect_telegram_audience_presence(
            bot_token="fake-token",
            chat_id="-100123",
            broadcast_channel="@demo_broadcast",
            client=client,
            now_ts=1766490000.0,
        )

    assert snap["point"] is not None
    assert snap["point"].members == 72
    assert snap["point"].online == 32
    assert len(snap["post_views"]) == 1
    store.save_meta(snap["meta"])
    store.record_presence(snap["point"])
    store.record_event(AudienceEvent(ts=1766490000.0, event_type="button", user_hash="abc", name="nav:radar"))
    store.save_post_views(channel="demo_broadcast", posts=snap["post_views"], updated_at=1766490000.0)

    bundle = store.load_all()
    assert len(bundle["presence"]) == 1
    assert len(bundle["events"]) == 1
    assert len(bundle["post_views"]) == 1
    assert bundle["connected_broker_users"] == 2
    assert bundle["trader_profiles"] == 1
    assert KEY_AUDIENCE_PRESENCE in rc.lists
    assert KEY_AUDIENCE_EVENTS in rc.lists
    assert KEY_AUDIENCE_POST_VIEWS in rc.kv


def test_admin_audience_api_auth_and_refresh(monkeypatch) -> None:
    rc = _FakeRedis()
    now_ts = datetime.now(tz=UTC).timestamp()
    store = RedisAudienceAnalyticsStore(rc)
    store.save_meta({
        "chat_title": "margincot",
        "chat_username": "margincot_gg",
        "chat_type": "supergroup",
        "is_forum": True,
        "updated_at": now_ts,
    })
    store.record_presence(AudiencePresencePoint(ts=now_ts - 60, members=72, online=30))
    store.save_post_views(
        channel="demo_ch",
        posts=[ChannelPostView(post_id="demo_ch/1", url="https://t.me/demo_ch/1", published_at="2026-12-23T10:00:00+00:00", views=144)],
        updated_at=now_ts,
    )

    app = create_app()
    app.state.settings = replace(
        RuntimeSettings.from_env(service_name="api"),
        admin_api_token="test-secret-token",
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        lambda: rc,
    )
    client = TestClient(app)

    unauth = client.get("/admin/api/audience")
    assert unauth.status_code in {401, 403}

    ok = client.get("/admin/api/audience", headers={"X-Admin-Token": "test-secret-token"})
    assert ok.status_code == 200
    body = ok.json()
    assert body["status"] == "ok"
    assert body["members"] == 72
    assert body["online"] == 30
    assert body["chat_username"] == "margincot_gg"
    assert body["views_supported"] is True
    assert body["post_views_summary"]["avg_views"] == 144.0
    assert body["post_views_summary"]["err_pct"] == 200.0

    bad = client.post(
        "/admin/api/audience/refresh",
        headers={"X-Admin-Token": "test-secret-token"},
        json={"broadcast_channel": "!!!"},
    )
    assert bad.status_code == 400

    # Ensure Redis unavailability degrades gracefully
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        lambda: None,
    )
    degraded = client.get("/admin/api/audience", headers={"X-Admin-Token": "test-secret-token"})
    assert degraded.status_code == 200
    assert json.loads(degraded.text)["status"] == "redis_unavailable"


def test_topic_post_impact_tracking_and_rollups() -> None:
    rc = _FakeRedis()
    store = RedisAudienceAnalyticsStore(rc)
    t0 = datetime(2026, 12, 23, 10, 0, tzinfo=UTC).timestamp()

    # Baseline presence 2 minutes before publish
    store.record_presence(AudiencePresencePoint(ts=t0 - 120, members=71, online=28))

    first = store.record_post_published(
        thread_id=3476,
        category="intraday_signal",
        label="SBER · volume_spike",
        ticker="SBER",
        post_id="m:3476:100",
        now_ts=t0,
        cooldown_seconds=120.0,
    )
    assert first is not None
    assert first.baseline_online == 28
    assert KEY_AUDIENCE_POST_IMPACTS in rc.hashes

    # Duplicate burst in same topic inside cooldown is coalesced
    dup = store.record_post_published(
        thread_id=3476,
        category="intraday_signal",
        label="GAZP · volume_spike",
        ticker="GAZP",
        post_id="m:3476:101",
        now_ts=t0 + 30,
        cooldown_seconds=120.0,
    )
    assert dup is None

    # Another topic is tracked independently
    swing = store.record_post_published(
        thread_id=5367,
        category="swing_signal",
        label="GDH7 · range_break",
        ticker="GDH7",
        post_id="m:5367:200",
        now_ts=t0,
        cooldown_seconds=120.0,
    )
    assert swing is not None

    assert store.has_due_post_impacts(now_ts=t0 + 60) is False
    assert store.has_due_post_impacts(now_ts=t0 + 200) is True

    # +3m probe
    upd3 = store.update_due_post_impacts(current_online=34, now_ts=t0 + 200)
    assert upd3 == 2

    # +10m probe
    upd10 = store.update_due_post_impacts(current_online=31, now_ts=t0 + 650)
    assert upd10 == 2
    assert store.has_due_post_impacts(now_ts=t0 + 700) is False

    impacts = store.load_post_impacts()
    assert len(impacts) == 2
    assert impacts[0].delta_3m == 6
    assert impacts[0].delta_10m == 3
    assert impacts[0].peak_delta == 6
    assert TopicPostImpact.from_dict(impacts[0].to_dict()) == impacts[0]

    summary = aggregate_audience_dashboard(
        presence_points=[AudiencePresencePoint(ts=t0 + 650, members=71, online=31)],
        events=[],
        meta={"chat_title": "margincot", "chat_username": "margincot_gg", "chat_type": "supergroup", "is_forum": True},
        post_impacts=impacts,
        now_ts=t0 + 700,
    )
    assert len(summary.topic_impact_summary) == 2
    assert summary.topic_impact_summary[0]["posts_measured"] == 1
    assert summary.topic_impact_summary[0]["avg_delta_3m"] == 6.0
    assert summary.topic_impact_summary[0]["avg_delta_10m"] == 3.0
    assert summary.topic_impact_summary[0]["positive_spike_pct"] == 100.0
    assert len(summary.category_impact_summary) == 2
    assert len(summary.recent_post_impacts) == 2
    assert "всплески онлайна" in summary.views_note_ru
