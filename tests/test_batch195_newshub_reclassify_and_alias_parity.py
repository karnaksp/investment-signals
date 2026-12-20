"""Regression tests for Batch 195 (Stages 787–790) NewsHub reclassify_buffer & alias parity."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from typing import Any

from tinvest_signal_engine.adapters.news_hub import (
    KEY_CLUSTER_HASH,
    KEY_CLUSTERS_ZSET,
    RedisNewsHubStore,
)
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    classify_news_item,
)


class _FakePipeline:
    def __init__(self, store: _FakeRedis) -> None:
        self._store = store
        self._ops: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []

    def hset(self, *args: Any, **kwargs: Any) -> _FakePipeline:
        self._ops.append(("hset", args, kwargs))
        return self

    def hdel(self, *args: Any, **kwargs: Any) -> _FakePipeline:
        self._ops.append(("hdel", args, kwargs))
        return self

    def zadd(self, *args: Any, **kwargs: Any) -> _FakePipeline:
        self._ops.append(("zadd", args, kwargs))
        return self

    def zrem(self, *args: Any, **kwargs: Any) -> _FakePipeline:
        self._ops.append(("zrem", args, kwargs))
        return self

    def zremrangebyrank(self, *args: Any, **kwargs: Any) -> _FakePipeline:
        self._ops.append(("zremrangebyrank", args, kwargs))
        return self

    def expire(self, *args: Any, **kwargs: Any) -> _FakePipeline:
        self._ops.append(("expire", args, kwargs))
        return self

    def execute(self) -> list[Any]:
        results = [getattr(self._store, name)(*args, **kwargs) for name, args, kwargs in self._ops]
        self._ops.clear()
        return results


class _FakeRedis:
    def __init__(self) -> None:
        self.hashes: dict[str, dict[str, str]] = {}
        self.zsets: dict[str, dict[str, float]] = {}

    def pipeline(self) -> _FakePipeline:
        return _FakePipeline(self)

    def hset(self, key: str, field: str, value: str) -> int:
        self.hashes.setdefault(key, {})[field] = value
        return 1

    def hget(self, key: str, field: str) -> str | None:
        return self.hashes.get(key, {}).get(field)

    def hmget(self, key: str, fields: list[str]) -> list[str | None]:
        bucket = self.hashes.get(key, {})
        return [bucket.get(f) for f in fields]

    def hdel(self, key: str, *fields: str) -> int:
        bucket = self.hashes.get(key, {})
        removed = 0
        for f in fields:
            if f in bucket:
                del bucket[f]
                removed += 1
        return removed

    def zadd(self, key: str, mapping: dict[str, float]) -> int:
        zs = self.zsets.setdefault(key, {})
        for member, score in mapping.items():
            zs[member] = float(score)
        return len(mapping)

    def zrem(self, key: str, *members: str) -> int:
        zs = self.zsets.get(key, {})
        removed = 0
        for m in members:
            if m in zs:
                del zs[m]
                removed += 1
        return removed

    def zcard(self, key: str) -> int:
        return len(self.zsets.get(key, {}))

    def zrange(self, key: str, start: int, stop: int) -> list[str]:
        items = sorted(self.zsets.get(key, {}).items(), key=lambda kv: kv[1])
        members = [m for m, _ in items]
        end = None if stop == -1 else stop + 1
        return members[start:end]

    def zrevrange(self, key: str, start: int, stop: int) -> list[str]:
        items = sorted(self.zsets.get(key, {}).items(), key=lambda kv: kv[1], reverse=True)
        members = [m for m, _ in items]
        end = None if stop == -1 else stop + 1
        return members[start:end]

    def zrevrangebyscore(
        self,
        key: str,
        max_score: Any,
        min_score: float,
        *,
        start: int = 0,
        num: int = 10,
    ) -> list[str]:
        hi = float("inf") if max_score == "+inf" else float(max_score)
        items = [
            (m, s)
            for m, s in self.zsets.get(key, {}).items()
            if min_score <= s <= hi
        ]
        items.sort(key=lambda kv: kv[1], reverse=True)
        return [m for m, _ in items[start : start + num]]

    def zremrangebyrank(self, key: str, start: int, stop: int) -> int:
        items = sorted(self.zsets.get(key, {}).items(), key=lambda kv: kv[1])
        n = len(items)
        s = max(0, n + start if start < 0 else start)
        e = min(n - 1, n + stop if stop < 0 else stop)
        if s > e or n == 0:
            return 0
        for m, _ in items[s : e + 1]:
            del self.zsets[key][m]
        return e - s + 1

    def expire(self, key: str, seconds: int) -> bool:
        return True


def _seed_cluster(rc: _FakeRedis, cluster: NewsCluster) -> None:
    rc.hset(KEY_CLUSTER_HASH, cluster.cluster_id, json.dumps(cluster.to_dict(), ensure_ascii=False))
    ts = cluster.published_at.timestamp()
    rc.zadd(KEY_CLUSTERS_ZSET, {cluster.cluster_id: ts})
    for t in cluster.tickers:
        rc.zadd(f"news:ticker:{t}", {cluster.cluster_id: ts})


def test_get_recent_news_resolves_futures_and_pref_aliases() -> None:
    """Signal enrichment resolves GLH7 -> GD and SBERP -> SBER canonical feeds."""
    rc = _FakeRedis()
    now = datetime.now(tz=timezone.utc)
    gold = NewsCluster("g1", "Золото COMEX обновило максимум", "", now, NewsEventCategory.GLOBAL_METALS, "POSITIVE", 80, ("GD",), ("Prime",))
    sber = NewsCluster("s1", "Сбербанк отчитался по РСБУ", "", now, NewsEventCategory.EARNINGS_RSBU_IFRS, "POSITIVE", 82, ("SBER",), ("Interfax",))
    _seed_cluster(rc, gold)
    _seed_cluster(rc, sber)

    store = RedisNewsHubStore(rc)
    gl_news = store.get_recent_news("GLH7", max_age_hours=4, limit=5)
    assert [a.title for a in gl_news] == ["Золото COMEX обновило максимум"]
    sberp_news = store.get_recent_news("SBERP", max_age_hours=4, limit=5)
    assert [a.title for a in sberp_news] == ["Сбербанк отчитался по РСБУ"]


def test_reclassify_buffer_dry_run_reports_changes_without_mutating_redis() -> None:
    """dry_run=True reports exact delta counts and leaves Redis state untouched."""
    rc = _FakeRedis()
    ts = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    stale_vtbr = NewsCluster(
        "c_vtbr",
        "Костин назвал факторы, помогающие российской экономике выдерживать санкции",
        "",
        ts,
        NewsEventCategory.SANCTIONS_GEO,
        "POSITIVE",
        90,
        ("VTBR",),
        ("Kommersant",),
    )
    stale_noise = NewsCluster(
        "c_noise",
        "Пентагон назвал контакты с Россией зрелой дипломатией",
        "",
        ts,
        NewsEventCategory.GENERAL_MARKET,
        "NEUTRAL",
        38,
        (),
        ("Kommersant",),
    )
    lkoh = classify_news_item(
        title="Лицензия для продажи зарубежных активов Лукойла продлена до 23 января 2027 года — OFAC",
        source="SmartLab",
        published_at=ts,
    )
    _seed_cluster(rc, stale_vtbr)
    _seed_cluster(rc, stale_noise)
    _seed_cluster(rc, lkoh)

    store = RedisNewsHubStore(rc)
    stats = store.reclassify_buffer(dry_run=True)
    assert stats == {"scanned": 3, "updated": 1, "dropped_noise": 1, "unchanged": 1}
    assert "c_noise" in rc.zsets[KEY_CLUSTERS_ZSET]
    assert "c_vtbr" in rc.zsets["news:ticker:VTBR"]


def test_reclassify_buffer_updates_tickers_and_removes_noise_and_stale_indexes() -> None:
    """Live reclassify strips stale VTBR, drops noise, upgrades MTSS, and is idempotent."""
    rc = _FakeRedis()
    ts = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    stale_vtbr = NewsCluster(
        "c_vtbr",
        "Костин назвал факторы, помогающие российской экономике выдерживать санкции",
        "",
        ts,
        NewsEventCategory.SANCTIONS_GEO,
        "POSITIVE",
        90,
        ("VTBR",),
        ("Kommersant",),
    )
    stale_noise = NewsCluster(
        "c_noise",
        "Пентагон назвал контакты с Россией зрелой дипломатией",
        "",
        ts,
        NewsEventCategory.GENERAL_MARKET,
        "NEUTRAL",
        38,
        (),
        ("Kommersant",),
    )
    stale_mtss = NewsCluster(
        "c_mtss",
        "МТС проведёт заседание СД 23 декабря: в повестке — одобрение сделок, стоимость которых превышает 30 млрд рублей",
        "",
        ts,
        NewsEventCategory.GENERAL_MARKET,
        "POSITIVE",
        40,
        ("MTSS",),
        ("SmartLab",),
    )
    _seed_cluster(rc, stale_vtbr)
    _seed_cluster(rc, stale_noise)
    _seed_cluster(rc, stale_mtss)

    store = RedisNewsHubStore(rc)
    stats = store.reclassify_buffer(dry_run=False)
    assert stats == {"scanned": 3, "updated": 2, "dropped_noise": 1, "unchanged": 0}

    assert "c_noise" not in rc.zsets[KEY_CLUSTERS_ZSET]
    assert rc.hget(KEY_CLUSTER_HASH, "c_noise") is None
    assert "c_vtbr" not in rc.zsets.get("news:ticker:VTBR", {})
    updated_vtbr = NewsCluster.from_dict(json.loads(rc.hget(KEY_CLUSTER_HASH, "c_vtbr") or "{}"))
    assert "VTBR" not in updated_vtbr.tickers

    updated_mtss = NewsCluster.from_dict(json.loads(rc.hget(KEY_CLUSTER_HASH, "c_mtss") or "{}"))
    assert updated_mtss.category == NewsEventCategory.M_AND_A_SPO
    assert updated_mtss.impact_score > 40

    # Second run must be completely idempotent.
    second = store.reclassify_buffer(dry_run=False)
    assert second == {"scanned": 2, "updated": 0, "dropped_noise": 0, "unchanged": 2}


def test_reclassify_buffer_empty_store_is_safe() -> None:
    """Empty Redis NewsHub store returns zero counts cleanly."""
    store = RedisNewsHubStore(_FakeRedis())
    assert store.reclassify_buffer(dry_run=True) == {
        "scanned": 0,
        "updated": 0,
        "dropped_noise": 0,
        "unchanged": 0,
    }
    assert store.reclassify_buffer(dry_run=False) == {
        "scanned": 0,
        "updated": 0,
        "dropped_noise": 0,
        "unchanged": 0,
    }
