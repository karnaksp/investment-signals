"""Pure-domain Telegram audience presence, engagement, and post-views analytics."""

from __future__ import annotations

import hashlib
import html
import math
import re
import statistics
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

MSK_TZ_OFFSET = timedelta(hours=3)
TOPIC_LABELS_RU: dict[int, str] = {
    3476: "Интрадей",
    5367: "SWING",
}
POST_CATEGORY_LABELS_RU: dict[str, str] = {
    "intraday_signal": "Интрадей-сигнал",
    "swing_signal": "Свинг-сигнал",
    "breaking_news": "Срочная новость",
    "briefing": "Брифинг / дайджест",
    "session_alert": "Сессия / старт",
    "other": "Прочее",
}
USERNAME_RE = re.compile(r"^[A-Za-z0-9_]{3,64}$")
_PAGE_EXTRA_RE = re.compile(
    r'class=["\'][^"\']*tgme_page_extra[^"\']*["\'][^>]*>(.*?)</div>',
    re.IGNORECASE | re.DOTALL,
)
_MEMBERS_RE = re.compile(
    r"([\d][\d\s.,\u00a0]*[KMBkmbКМкМ]?)\s*(?:members?|subscribers?|участник|подписчик)",
    re.IGNORECASE,
)
_ONLINE_RE = re.compile(
    r"([\d][\d\s.,\u00a0]*[KMBkmbКМкМ]?)\s*(?:online|в\s+сети)",
    re.IGNORECASE,
)
_MSG_SPLIT_RE = re.compile(r"tgme_widget_message_wrap\b", re.IGNORECASE)
_DATA_POST_RE = re.compile(r'data-post=["\']([^"\']+)["\']', re.IGNORECASE)
_VIEWS_RE = re.compile(
    r'class=["\'][^"\']*tgme_widget_message_views[^"\']*["\'][^>]*>\s*([^<]+?)\s*</span>',
    re.IGNORECASE | re.DOTALL,
)
_TIME_RE = re.compile(r'<time[^>]+datetime=["\']([^"\']+)["\']', re.IGNORECASE)
_TEXT_RE = re.compile(
    r'class=["\'][^"\']*tgme_widget_message_text[^"\']*["\'][^>]*>(.*?)</div>',
    re.IGNORECASE | re.DOTALL,
)
_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")
_ENGAGEMENT_TYPES = frozenset({"button", "command", "message", "reaction"})
SIGNAL_FEEDBACK_BUTTON_KEYS: tuple[tuple[str, str], ...] = (
    ("take", "sig:fb:take"),
    ("watch", "sig:fb:watch"),
    ("noise", "sig:fb:noise"),
)
_FEEDBACK_BUTTON_NAMES = frozenset(name for _, name in SIGNAL_FEEDBACK_BUTTON_KEYS)
_VALID_ANALYTICS_TICKER_RE = re.compile(r"^[A-Za-z][A-Za-z0-9._-]{0,15}$")
_NON_TICKER_TOKENS = frozenset(
    {"SESSIONS", "SESSION", "MARKET", "ALL", "DAILY", "REPORT", "TOP", "NONE", "NULL"}
)


def _is_valid_analytics_ticker(raw: str) -> bool:
    """Filter out timeframe tokens (1D/3D/7D/4H/15M), numbers, and system labels."""
    clean = str(raw or "").strip().split("_", 1)[0]
    if not clean or not _VALID_ANALYTICS_TICKER_RE.match(clean):
        return False
    return clean.upper() not in _NON_TICKER_TOKENS


def hash_telegram_user_id(user_id: int | str | None) -> str:
    """Return a non-reversible 12-char SHA-256 digest for a Telegram user ID."""
    if user_id is None:
        return ""
    raw = str(user_id).strip()
    if not raw:
        return ""
    return hashlib.sha256(f"tg-uid:{raw}".encode()).hexdigest()[:12]


def sanitize_telegram_username(raw: str | None) -> str:
    """Normalize and validate a public Telegram username or URL slug."""
    if not raw:
        return ""
    value = raw.strip()
    value = re.sub(r"^https?://(?:t\.me|telegram\.me)/(?:s/)?", "", value, flags=re.IGNORECASE)
    value = value.strip().lstrip("@").split("?", 1)[0].split("/", 1)[0].strip()
    return value if USERNAME_RE.match(value) else ""


def parse_compact_count(raw: str | None) -> int | None:
    """Parse Telegram counters like '68', '1 234', '1,234', '1.2K', '3,4M'."""
    if not raw:
        return None
    cleaned = raw.replace("\u00a0", "").replace(" ", "").strip()
    if not cleaned:
        return None
    multiplier = 1.0
    suffix = cleaned[-1].upper()
    if suffix in {"K", "К"}:
        multiplier = 1_000.0
        cleaned = cleaned[:-1]
    elif suffix in {"M", "М"}:
        multiplier = 1_000_000.0
        cleaned = cleaned[:-1]
    elif suffix == "B":
        multiplier = 1_000_000_000.0
        cleaned = cleaned[:-1]

    if multiplier == 1.0:
        digits_only = re.sub(r"[.,]", "", cleaned)
        if not digits_only.isdigit():
            return None
        return int(digits_only)

    normalized = cleaned.replace(",", ".")
    try:
        val = float(normalized) * multiplier
        if not math.isfinite(val):
            return None
        return round(val)
    except (ValueError, OverflowError):
        return None


def _strip_html_plain(fragment: str, *, max_len: int = 140) -> str:
    text = re.sub(r"<br\s*/?>", " ", fragment, flags=re.IGNORECASE)
    text = _TAG_RE.sub("", text)
    text = html.unescape(text)
    text = _WS_RE.sub(" ", text).strip()
    if len(text) <= max_len:
        return text
    return text[: max_len - 3].rstrip() + "..."


def parse_telegram_public_presence(html_text: str) -> tuple[int | None, int | None]:
    """Extract (members_or_subscribers, online) from public t.me/<username> HTML."""
    if not html_text:
        return None, None
    match = _PAGE_EXTRA_RE.search(html_text)
    snippet = _strip_html_plain(match.group(1), max_len=240) if match else ""
    if not snippet:
        return None, None
    members_match = _MEMBERS_RE.search(snippet)
    online_match = _ONLINE_RE.search(snippet)
    members = parse_compact_count(members_match.group(1)) if members_match else None
    online = parse_compact_count(online_match.group(1)) if online_match else None
    return members, online


def parse_telegram_public_post_views(
    html_text: str,
    *,
    channel: str = "",
) -> tuple[ChannelPostView, ...]:
    """Parse per-post view counters from public Telegram broadcast channel HTML (/s/<ch>)."""
    if not html_text:
        return ()
    safe_channel = sanitize_telegram_username(channel)
    chunks = _MSG_SPLIT_RE.split(html_text)
    if len(chunks) <= 1:
        return ()
    posts: list[ChannelPostView] = []
    seen: set[str] = set()
    for chunk in chunks[1:]:
        post_match = _DATA_POST_RE.search(chunk)
        views_match = _VIEWS_RE.search(chunk)
        if not post_match or not views_match:
            continue
        post_id = post_match.group(1).strip()
        if not post_id or post_id in seen:
            continue
        views = parse_compact_count(views_match.group(1))
        if views is None or views < 0:
            continue
        seen.add(post_id)
        time_match = _TIME_RE.search(chunk)
        published_at = time_match.group(1).strip() if time_match else ""
        text_match = _TEXT_RE.search(chunk)
        preview = _strip_html_plain(text_match.group(1), max_len=140) if text_match else ""
        slug = post_id if "/" in post_id else (f"{safe_channel}/{post_id}" if safe_channel else post_id)
        url = f"https://t.me/{slug}"
        posts.append(
            ChannelPostView(
                post_id=post_id,
                url=url,
                published_at=published_at,
                views=views,
                preview=preview,
            )
        )
    posts.sort(key=lambda item: item.published_at, reverse=True)
    return tuple(posts)


@dataclass(frozen=True)
class AudiencePresencePoint:
    """Single point-in-time snapshot of Telegram member and online counts."""

    ts: float
    members: int
    online: int | None = None
    source: str = "bot_api+web"

    def to_dict(self) -> dict[str, Any]:
        return {
            "ts": round(float(self.ts), 3),
            "at": datetime.fromtimestamp(float(self.ts), tz=UTC).isoformat(),
            "members": int(self.members),
            "online": int(self.online) if self.online is not None else None,
            "source": self.source,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> AudiencePresencePoint | None:
        try:
            ts = float(data["ts"])
            members = int(data["members"])
        except (KeyError, TypeError, ValueError):
            return None
        raw_online = data.get("online")
        online: int | None = None
        if raw_online is not None:
            try:
                online = int(raw_online)
            except (TypeError, ValueError):
                online = None
        return cls(
            ts=ts,
            members=max(0, members),
            online=max(0, online) if online is not None else None,
            source=str(data.get("source") or "bot_api+web"),
        )


@dataclass(frozen=True)
class AudienceEvent:
    """Anonymized user/chat interaction event stored for audience analytics."""

    ts: float
    event_type: str
    user_hash: str = ""
    chat_scope: str = "group"
    thread_id: int | None = None
    name: str = ""
    ticker: str = ""
    count: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "ts": round(float(self.ts), 3),
            "at": datetime.fromtimestamp(float(self.ts), tz=UTC).isoformat(),
            "event_type": self.event_type,
            "user_hash": self.user_hash,
            "chat_scope": self.chat_scope,
            "thread_id": self.thread_id,
            "name": self.name,
            "ticker": self.ticker,
            "count": max(1, int(self.count)),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> AudienceEvent | None:
        try:
            ts = float(data["ts"])
            event_type = str(data["event_type"]).strip().lower()
        except (KeyError, TypeError, ValueError):
            return None
        if not event_type:
            return None
        raw_tid = data.get("thread_id")
        tid: int | None = None
        if raw_tid is not None and str(raw_tid).strip() != "":
            try:
                tid = int(raw_tid)
            except (TypeError, ValueError):
                tid = None
        try:
            count = max(1, int(data.get("count") or 1))
        except (TypeError, ValueError):
            count = 1
        return cls(
            ts=ts,
            event_type=event_type,
            user_hash=str(data.get("user_hash") or ""),
            chat_scope=str(data.get("chat_scope") or "group"),
            thread_id=tid,
            name=str(data.get("name") or "")[:80],
            ticker=str(data.get("ticker") or "").upper()[:24],
            count=count,
        )


@dataclass(frozen=True)
class ChannelPostView:
    """Per-post view count scraped from a public Telegram broadcast channel."""

    post_id: str
    url: str
    published_at: str
    views: int
    preview: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "post_id": self.post_id,
            "url": self.url,
            "published_at": self.published_at,
            "views": int(self.views),
            "preview": self.preview,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ChannelPostView | None:
        try:
            post_id = str(data["post_id"]).strip()
            views = int(data["views"])
        except (KeyError, TypeError, ValueError):
            return None
        if not post_id:
            return None
        return cls(
            post_id=post_id,
            url=str(data.get("url") or ""),
            published_at=str(data.get("published_at") or ""),
            views=max(0, views),
            preview=str(data.get("preview") or "")[:140],
        )


@dataclass(frozen=True)
class TopicPostImpact:
    """Silent-audience reaction (online delta at +3m / +10m) after a post in a topic."""

    post_id: str
    ts: float
    thread_id: int | None = None
    category: str = "other"
    label: str = ""
    ticker: str = ""
    baseline_online: int | None = None
    online_3m: int | None = None
    online_10m: int | None = None
    delta_3m: int | None = None
    delta_10m: int | None = None
    peak_delta: int | None = None

    def to_dict(self) -> dict[str, Any]:
        status = "measured" if (self.online_3m is not None or self.online_10m is not None) else "pending"
        return {
            "post_id": self.post_id,
            "ts": round(float(self.ts), 3),
            "at": datetime.fromtimestamp(float(self.ts), tz=UTC).isoformat(),
            "thread_id": self.thread_id,
            "topic_label": _topic_label(self.thread_id),
            "category": self.category,
            "category_label": POST_CATEGORY_LABELS_RU.get(self.category, self.category),
            "label": self.label[:80],
            "ticker": self.ticker[:24],
            "baseline_online": self.baseline_online,
            "online_3m": self.online_3m,
            "online_10m": self.online_10m,
            "delta_3m": self.delta_3m,
            "delta_10m": self.delta_10m,
            "peak_delta": self.peak_delta,
            "status": status,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TopicPostImpact | None:
        try:
            post_id = str(data["post_id"]).strip()
            ts = float(data["ts"])
        except (KeyError, TypeError, ValueError):
            return None
        if not post_id:
            return None

        def _opt_int(key: str) -> int | None:
            raw = data.get(key)
            if raw is None or str(raw).strip() == "":
                return None
            try:
                return int(raw)
            except (TypeError, ValueError):
                return None

        return cls(
            post_id=post_id,
            ts=ts,
            thread_id=_opt_int("thread_id"),
            category=str(data.get("category") or "other").strip().lower(),
            label=str(data.get("label") or "")[:80],
            ticker=str(data.get("ticker") or "").upper()[:24],
            baseline_online=_opt_int("baseline_online"),
            online_3m=_opt_int("online_3m"),
            online_10m=_opt_int("online_10m"),
            delta_3m=_opt_int("delta_3m"),
            delta_10m=_opt_int("delta_10m"),
            peak_delta=_opt_int("peak_delta"),
        )


@dataclass(frozen=True)
class AudienceDashboardSummary:
    """Complete JSON-serializable summary for Admin Cockpit #/audience."""

    status: str
    chat_title: str
    chat_username: str
    chat_type: str
    is_forum: bool
    updated_at: str
    members: int | None
    online: int | None
    online_pct: float | None
    peak_online_24h: int | None
    avg_online_24h: float | None
    joined_24h: int
    left_24h: int
    net_24h: int
    joined_7d: int
    left_7d: int
    net_7d: int
    dau: int
    wau: int
    mau: int
    reactions_24h: int
    reactions_7d: int
    buttons_24h: int
    commands_24h: int
    messages_24h: int
    connected_broker_users: int
    trader_profiles: int
    views_supported: bool
    views_note_ru: str
    presence_series: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    hourly_online_msk: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    top_buttons: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    feedback_buttons: dict[str, Any] = field(default_factory=dict)
    top_commands: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    top_tickers: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    by_topic: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    recent_membership_events: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    post_views_summary: dict[str, Any] = field(default_factory=dict)
    topic_impact_summary: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    category_impact_summary: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    recent_post_impacts: tuple[dict[str, Any], ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "chat_title": self.chat_title,
            "chat_username": self.chat_username,
            "chat_type": self.chat_type,
            "is_forum": self.is_forum,
            "updated_at": self.updated_at,
            "members": self.members,
            "online": self.online,
            "online_pct": self.online_pct,
            "peak_online_24h": self.peak_online_24h,
            "avg_online_24h": self.avg_online_24h,
            "joined_24h": self.joined_24h,
            "left_24h": self.left_24h,
            "net_24h": self.net_24h,
            "joined_7d": self.joined_7d,
            "left_7d": self.left_7d,
            "net_7d": self.net_7d,
            "dau": self.dau,
            "wau": self.wau,
            "mau": self.mau,
            "reactions_24h": self.reactions_24h,
            "reactions_7d": self.reactions_7d,
            "buttons_24h": self.buttons_24h,
            "commands_24h": self.commands_24h,
            "messages_24h": self.messages_24h,
            "connected_broker_users": self.connected_broker_users,
            "trader_profiles": self.trader_profiles,
            "views_supported": self.views_supported,
            "views_note_ru": self.views_note_ru,
            "presence_series": list(self.presence_series),
            "hourly_online_msk": list(self.hourly_online_msk),
            "top_buttons": list(self.top_buttons),
            "feedback_buttons": self.feedback_buttons,
            "top_commands": list(self.top_commands),
            "top_tickers": list(self.top_tickers),
            "by_topic": list(self.by_topic),
            "recent_membership_events": list(self.recent_membership_events),
            "post_views_summary": self.post_views_summary,
            "topic_impact_summary": list(self.topic_impact_summary),
            "category_impact_summary": list(self.category_impact_summary),
            "recent_post_impacts": list(self.recent_post_impacts),
        }


def _topic_label(thread_id: int | None) -> str:
    if thread_id is None:
        return "ЛС / Общий"
    return TOPIC_LABELS_RU.get(thread_id, f"Топик #{thread_id}")


def _top_counter_rows(counter: Counter[str], *, limit: int = 10) -> tuple[dict[str, Any], ...]:
    return tuple({"name": k, "count": v} for k, v in counter.most_common(limit))


def _build_post_views_summary(
    *,
    channel: str,
    posts: Sequence[ChannelPostView],
    members: int | None,
    updated_at: float | None,
) -> dict[str, Any]:
    if not posts:
        return {
            "channel": channel,
            "updated_at": datetime.fromtimestamp(updated_at, tz=UTC).isoformat() if updated_at else "",
            "posts_count": 0,
            "avg_views": None,
            "median_views": None,
            "max_views": None,
            "err_pct": None,
            "posts": [],
        }
    views_list = [p.views for p in posts]
    avg_views = round(sum(views_list) / len(views_list), 1)
    median_views = round(float(statistics.median(views_list)), 1)
    max_views = max(views_list)
    err_pct = round(avg_views / members * 100.0, 1) if (members and members > 0) else None
    return {
        "channel": channel,
        "updated_at": datetime.fromtimestamp(updated_at, tz=UTC).isoformat() if updated_at else "",
        "posts_count": len(posts),
        "avg_views": avg_views,
        "median_views": median_views,
        "max_views": max_views,
        "err_pct": err_pct,
        "posts": [p.to_dict() for p in posts[:30]],
    }


def _build_views_note(
    *,
    chat_type: str,
    is_forum: bool,
    broadcast_channel: str,
    has_posts: bool,
) -> tuple[bool, str]:
    if has_posts:
        return (
            True,
            f"Подключён публичный канал @{broadcast_channel}: доступны просмотры постов и ERR%.",
        )
    if chat_type == "channel":
        return (
            True,
            "Это broadcast-канал Telegram: просмотры постов считываются с публичной ленты t.me/s/.",
        )
    kind = "супергруппа-форум" if is_forum else "группа"
    return (
        False,
        (
            f"Текущий чат — {kind}: Telegram не считает просмотры отдельных сообщений в группах. "
            "Для «тихих» читателей отслеживаются живой онлайн с t.me, динамика участников "
            "и всплески онлайна после постов (+3м / +10м) по каждому топику. "
            "Чтобы видеть точные просмотры и ERR%, при желании привяжите ниже публичный broadcast-канал (@username)."
        ),
    )


def _build_impact_rollups(
    items: Sequence[TopicPostImpact],
    *,
    key_fn: Any,
    extra_fields_fn: Any,
) -> tuple[dict[str, Any], ...]:
    grouped: dict[Any, list[TopicPostImpact]] = {}
    for item in items:
        grouped.setdefault(key_fn(item), []).append(item)
    rows: list[dict[str, Any]] = []
    for key, group in grouped.items():
        d3 = [x.delta_3m for x in group if x.delta_3m is not None]
        d10 = [x.delta_10m for x in group if x.delta_10m is not None]
        peaks = [x.peak_delta for x in group if x.peak_delta is not None]
        measured = sum(1 for x in group if (x.online_3m is not None or x.online_10m is not None))
        pos_pct = round(sum(1 for v in peaks if v > 0) / len(peaks) * 100.0, 1) if peaks else None
        rows.append(
            {
                **extra_fields_fn(key),
                "posts_tracked": len(group),
                "posts_measured": measured,
                "avg_delta_3m": round(sum(d3) / len(d3), 1) if d3 else None,
                "avg_delta_10m": round(sum(d10) / len(d10), 1) if d10 else None,
                "avg_peak_delta": round(sum(peaks) / len(peaks), 1) if peaks else None,
                "positive_spike_pct": pos_pct,
                "max_spike": max(peaks) if peaks else None,
            }
        )
    rows.sort(key=lambda r: (r["posts_tracked"], r["posts_measured"]), reverse=True)
    return tuple(rows)


def aggregate_audience_dashboard(
    *,
    presence_points: Iterable[AudiencePresencePoint],
    events: Iterable[AudienceEvent],
    meta: dict[str, Any] | None = None,
    post_views: Sequence[ChannelPostView] = (),
    post_views_channel: str = "",
    post_views_updated_at: float | None = None,
    post_impacts: Sequence[TopicPostImpact] = (),
    connected_broker_users: int = 0,
    trader_profiles: int = 0,
    now_ts: float | None = None,
    window_hours: int = 168,
) -> AudienceDashboardSummary:
    """Aggregate presence snapshots, engagement events, and post views into a dashboard."""
    now = float(now_ts if now_ts is not None else datetime.now(tz=UTC).timestamp())
    cutoff_24h = now - 86_400.0
    cutoff_7d = now - 7 * 86_400.0
    cutoff_30d = now - 30 * 86_400.0
    cutoff_series = now - max(1, int(window_hours)) * 3_600.0

    meta_dict = meta or {}
    chat_title = str(meta_dict.get("chat_title") or "")
    chat_username = sanitize_telegram_username(str(meta_dict.get("chat_username") or ""))
    chat_type = str(meta_dict.get("chat_type") or "")
    is_forum = bool(meta_dict.get("is_forum"))
    broadcast_channel = sanitize_telegram_username(
        post_views_channel or str(meta_dict.get("broadcast_channel") or "")
    )

    sorted_presence = sorted(presence_points, key=lambda p: p.ts)
    latest = sorted_presence[-1] if sorted_presence else None
    members = latest.members if latest else None
    online = latest.online if latest else None
    online_pct = (
        round(online / members * 100.0, 1)
        if (online is not None and members is not None and members > 0)
        else None
    )

    online_24h = [p.online for p in sorted_presence if p.ts >= cutoff_24h and p.online is not None]
    peak_online_24h = max(online_24h) if online_24h else None
    avg_online_24h = round(sum(online_24h) / len(online_24h), 1) if online_24h else None

    series_slice = [p for p in sorted_presence if p.ts >= cutoff_series][-240:]
    presence_series = tuple(p.to_dict() for p in series_slice)

    # Hourly MSK online profile across last 30d
    hourly_buckets: list[list[int]] = [[] for _ in range(24)]
    for p in sorted_presence:
        if p.ts < cutoff_30d or p.online is None:
            continue
        msk_hour = (datetime.fromtimestamp(p.ts, tz=UTC) + MSK_TZ_OFFSET).hour
        hourly_buckets[msk_hour].append(p.online)
    hourly_online_msk = tuple(
        {
            "hour": h,
            "label": f"{h:02d}",
            "avg_online": round(sum(vals) / len(vals), 1) if vals else None,
            "samples": len(vals),
        }
        for h, vals in enumerate(hourly_buckets)
    )

    sorted_events = sorted(events, key=lambda e: e.ts)
    joined_24h = left_24h = joined_7d = left_7d = 0
    reactions_24h = reactions_7d = buttons_24h = commands_24h = messages_24h = 0
    dau_users: set[str] = set()
    wau_users: set[str] = set()
    mau_users: set[str] = set()
    btn_counts: Counter[str] = Counter()
    fb_counts_7d: Counter[str] = Counter()
    fb_counts_24h: Counter[str] = Counter()
    fb_users_7d: set[str] = set()
    cmd_counts: Counter[str] = Counter()
    ticker_counts: Counter[str] = Counter()
    topic_events: Counter[int | None] = Counter()
    topic_users: dict[int | None, set[str]] = {}
    membership_events: list[dict[str, Any]] = []

    for ev in sorted_events:
        if ev.event_type == "join":
            if ev.ts >= cutoff_7d:
                joined_7d += ev.count
            if ev.ts >= cutoff_24h:
                joined_24h += ev.count
            membership_events.append(ev.to_dict())
            continue
        if ev.event_type == "leave":
            if ev.ts >= cutoff_7d:
                left_7d += ev.count
            if ev.ts >= cutoff_24h:
                left_24h += ev.count
            membership_events.append(ev.to_dict())
            continue

        if ev.event_type in _ENGAGEMENT_TYPES and ev.user_hash:
            if ev.ts >= cutoff_30d:
                mau_users.add(ev.user_hash)
            if ev.ts >= cutoff_7d:
                wau_users.add(ev.user_hash)
            if ev.ts >= cutoff_24h:
                dau_users.add(ev.user_hash)

        if ev.ts >= cutoff_7d:
            if ev.event_type == "reaction":
                reactions_7d += ev.count
            elif ev.event_type == "button" and ev.name:
                btn_counts[ev.name] += ev.count
                if ev.name in _FEEDBACK_BUTTON_NAMES:
                    fb_counts_7d[ev.name] += ev.count
                    if ev.user_hash:
                        fb_users_7d.add(ev.user_hash)
            elif ev.event_type == "command" and ev.name:
                cmd_counts[ev.name] += ev.count
            if ev.ticker and _is_valid_analytics_ticker(ev.ticker):
                ticker_counts[ev.ticker] += ev.count
            if ev.event_type in _ENGAGEMENT_TYPES:
                topic_events[ev.thread_id] += ev.count
                if ev.user_hash:
                    topic_users.setdefault(ev.thread_id, set()).add(ev.user_hash)

        if ev.ts >= cutoff_24h:
            if ev.event_type == "reaction":
                reactions_24h += ev.count
            elif ev.event_type == "button":
                buttons_24h += ev.count
                if ev.name in _FEEDBACK_BUTTON_NAMES:
                    fb_counts_24h[ev.name] += ev.count
            elif ev.event_type == "command":
                commands_24h += ev.count
            elif ev.event_type == "message":
                messages_24h += ev.count

    feedback_buttons: dict[str, Any] = {
        "window_7d": {
            "take": fb_counts_7d["sig:fb:take"],
            "watch": fb_counts_7d["sig:fb:watch"],
            "noise": fb_counts_7d["sig:fb:noise"],
            "total": sum(fb_counts_7d.values()),
            "unique_users": len(fb_users_7d),
        },
        "window_24h": {
            "take": fb_counts_24h["sig:fb:take"],
            "watch": fb_counts_24h["sig:fb:watch"],
            "noise": fb_counts_24h["sig:fb:noise"],
            "total": sum(fb_counts_24h.values()),
        },
    }
    by_topic = tuple(
        {
            "thread_id": tid,
            "label": _topic_label(tid),
            "events": cnt,
            "unique_users": len(topic_users.get(tid, set())),
        }
        for tid, cnt in topic_events.most_common(12)
    )
    recent_membership = tuple(reversed(membership_events[-25:]))
    cutoff_14d = now - 14 * 86_400.0
    impacts_14d = [p for p in post_impacts if p.ts >= cutoff_14d]
    topic_impact_summary = _build_impact_rollups(
        impacts_14d,
        key_fn=lambda item: item.thread_id,
        extra_fields_fn=lambda tid: {"thread_id": tid, "label": _topic_label(tid)},
    )
    category_impact_summary = _build_impact_rollups(
        impacts_14d,
        key_fn=lambda item: item.category,
        extra_fields_fn=lambda cat: {
            "category": cat,
            "label": POST_CATEGORY_LABELS_RU.get(str(cat), str(cat)),
        },
    )
    recent_post_impacts = tuple(
        item.to_dict() for item in sorted(impacts_14d, key=lambda x: x.ts, reverse=True)[:25]
    )
    pv_summary = _build_post_views_summary(
        channel=broadcast_channel,
        posts=post_views,
        members=members,
        updated_at=post_views_updated_at,
    )
    views_supported, views_note_ru = _build_views_note(
        chat_type=chat_type,
        is_forum=is_forum,
        broadcast_channel=broadcast_channel,
        has_posts=bool(post_views),
    )
    updated_raw = meta_dict.get("updated_at")
    updated_at = (
        datetime.fromtimestamp(float(updated_raw), tz=UTC).isoformat()
        if isinstance(updated_raw, (int, float))
        else (latest.to_dict()["at"] if latest else "")
    )
    return AudienceDashboardSummary(
        status="ok",
        chat_title=chat_title,
        chat_username=chat_username,
        chat_type=chat_type,
        is_forum=is_forum,
        updated_at=updated_at,
        members=members,
        online=online,
        online_pct=online_pct,
        peak_online_24h=peak_online_24h,
        avg_online_24h=avg_online_24h,
        joined_24h=joined_24h,
        left_24h=left_24h,
        net_24h=joined_24h - left_24h,
        joined_7d=joined_7d,
        left_7d=left_7d,
        net_7d=joined_7d - left_7d,
        dau=len(dau_users),
        wau=len(wau_users),
        mau=len(mau_users),
        reactions_24h=reactions_24h,
        reactions_7d=reactions_7d,
        buttons_24h=buttons_24h,
        commands_24h=commands_24h,
        messages_24h=messages_24h,
        connected_broker_users=max(0, int(connected_broker_users)),
        trader_profiles=max(0, int(trader_profiles)),
        views_supported=views_supported,
        views_note_ru=views_note_ru,
        presence_series=presence_series,
        hourly_online_msk=hourly_online_msk,
        top_buttons=_top_counter_rows(btn_counts, limit=10),
        feedback_buttons=feedback_buttons,
        top_commands=_top_counter_rows(cmd_counts, limit=10),
        top_tickers=_top_counter_rows(ticker_counts, limit=10),
        by_topic=by_topic,
        recent_membership_events=recent_membership,
        post_views_summary=pv_summary,
        topic_impact_summary=topic_impact_summary,
        category_impact_summary=category_impact_summary,
        recent_post_impacts=recent_post_impacts,
    )
